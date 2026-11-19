//! The Q1/Q13 spike: how many embedded openraft groups a control thread can hold, and at what cost
//!
//! [C13](../../docs/src/distributed/protocol.md) asks two questions before the data plane is
//! built on an embedded consensus library. Q1: which library and runtime, with evidence. Q13:
//! what a group costs, so that the number of tablet groups a node runs is a number rather than
//! a hope. This program answers both for the pair M1 chose - openraft `0.10.0-alpha.34` on
//! the glommio runtime in `shoal-core/src/server/control/runtime` - and answers them the way
//! the decision record wants: a table, printed, labelled by host and governor.
//!
//! One pinned executor holds N groups of three members each. Every member is a real `Raft`
//! with its own log and state machine; the network between them is a loopback that calls the
//! target's RPC handlers in the same thread and counts every call. The members of one group
//! elect a leader the ordinary way. Then:
//!
//! - the executor is left alone for a window, and the resident set, the process CPU time and
//!   the message count over that window are what an idle group costs
//! - with durable stores - the control store itself, under a temp dir - one group's appends
//!   are timed alone, and then every group's at once, which is what says whether fsyncs from
//!   many groups on one thread queue behind each other
//!
//! Nothing here is a capture. It runs once, on the machine named in its output, and its numbers
//! are pasted into `protocol.md` beside the date. `shoal-bench` measures what is compared
//! across commits; this measures what decides a design.
//!
//! raft-rs was not measured. Its `RawNode` is a state machine driven by the caller with no
//! runtime abstraction to adapt, so a comparison on this axis would be measuring the harness
//! written around it rather than the library; the decision record says so.
//!
//! `shoal-spike fanout` is the second question Q13 asks, answered at M3
//! ([F39](../../docs/src/features/membership.md)): what a topology push and the members' status
//! reports cost as the cluster grows. It builds the tablet map a cluster of N members and T
//! tables commits, encodes the frame every subscribed client is pushed, prices one version's
//! push to S subscribers, and sizes the report every member sends the leader at the detector's
//! interval. No executor, no network: the costs are the encoding's and the copy's, which is
//! what a budget needs before a cluster of that size exists to measure.
//!
//! `shoal-spike placement` is X2 (`docs/src/object-storage/spikes.md#x2-placement-simulation`),
//! the placement candidates of S5 simulated over generated pool maps, in [`placement`]. Since X2
//! `fanout` also prints the tablet frame with configured sets and moves in it, which F45 added
//! to the frame after F39 measured it, and the pool map's frame beside it.
//!
//! `shoal-spike device` is X6 (`docs/src/object-storage/spikes.md#x6-the-device-store-on-ssd`):
//! S6's device store measured on a filesystem as a slice's executor would drive it, in
//! [`device`].
//!
//! `shoal-spike store` retakes X6's figures from the store F85 built
//! (`docs/src/features/devices-and-pools.md#performance`): a small write staged and applied, whole
//! chunks from the pool written ahead, and a placement group listed, in [`store`].
//!
//! `shoal-spike stream` is X11 (`docs/src/object-storage/spikes.md#x11-streamed-bodies`): frames
//! of plain bytes between a glommio server and a tokio client, with and without kernel TLS,
//! beside small requests and across executors, in [`stream`].
//!
//! `shoal-spike driver` is X13 (`docs/src/object-storage/spikes.md#x13-the-benchmarks-shape`): the
//! bench driver alone, its seeded bytes made and checksummed on one core and on several, streamed
//! to X11's server where it discards them or answers from memory, and a folder of real files read
//! cold, in [`driver`].

use std::cell::RefCell;
use std::collections::{BTreeMap, Bound};
use std::fmt::Debug;
use std::future::Future;
use std::io::{self, Cursor};
use std::ops::RangeBounds;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{Stream, StreamExt as _};
use glommio::{LocalExecutorBuilder, Placement};
use openraft::entry::RaftEntry as _;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine,
};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{
    Config, EntryPayload, OptionalSend, Raft, RaftNetworkFactory, RaftNetworkV2, Snapshot,
    SnapshotMeta, StoredMembership,
};
use shoal::server::control::store::{self as durable, SnapshotData};
use shoal::server::control::types::{
    ControlCommand, ControlConfig, ControlResponse, ControlState, MemberRecord,
};
use shoal::server::TabletMap;
use shoal::shared::identity::{ClusterId, NodeId, ShardAddr, TableId};
use shoal::shared::protocol::admin::{ConfiguredSet, MoveSummary};
use shoal::shared::protocol::peer::StatusReport;

mod device;
mod driver;
mod figures;
mod hop;
mod order;
mod placement;
mod store;
mod stream;

/// The group counts the idle cost is measured at
const IDLE_COUNTS: &[usize] = &[1, 64, 1024, 4096];

/// How long each idle window is
const IDLE_WINDOW: Duration = Duration::from_secs(10);

/// The group count the concurrent durable append is measured at
const DURABLE_COUNT: usize = 64;

/// How many appends each durable timing takes
const APPENDS: usize = 200;

/// A raft in the spike
type SpikeRaft<SM> = Raft<ControlConfig, SM>;

/// One entry of a spike log
type Entry = EntryOf<ControlConfig>;

/// One log id
type LogId = LogIdOf<ControlConfig>;

/// One vote
type Vote = VoteOf<ControlConfig>;

/// A member record for a spike node, which advertises nothing
///
/// # Arguments
///
/// * `node` - The node
fn member(node: NodeId) -> MemberRecord {
    MemberRecord {
        node,
        ..MemberRecord::default()
    }
}

/// The counters the loopback keeps
#[derive(Default)]
struct Counters {
    /// Append entries calls, which is heartbeats and replication both
    appends: u64,
    /// Vote calls
    votes: u64,
}

/// Where the loopback finds a raft by node id
///
/// Generic over the state machine because the memory and durable spikes use different ones,
/// and a `Raft` is generic over its state machine.
struct Registry<SM: RaftStateMachine<ControlConfig>> {
    /// Every raft, by node
    rafts: RefCell<BTreeMap<NodeId, SpikeRaft<SM>>>,
    /// What has crossed the loopback
    counters: RefCell<Counters>,
}

/// A network that calls the target's handlers in the same thread
struct Loopback<SM: RaftStateMachine<ControlConfig>> {
    /// The registry
    registry: Rc<Registry<SM>>,
}

impl<SM: RaftStateMachine<ControlConfig>> Clone for Loopback<SM> {
    /// The same registry
    fn clone(&self) -> Self {
        Loopback {
            registry: self.registry.clone(),
        }
    }
}

impl<SM: RaftStateMachine<ControlConfig, SnapshotData = SnapshotData>>
    RaftNetworkFactory<ControlConfig> for Loopback<SM>
{
    type Network = LoopbackPeer<SM>;

    /// A client for a peer, which is a name to look up on each call
    async fn new_client(&mut self, target: NodeId, _node: &MemberRecord) -> Self::Network {
        LoopbackPeer {
            registry: self.registry.clone(),
            target,
        }
    }
}

/// One peer, reached through the registry
struct LoopbackPeer<SM: RaftStateMachine<ControlConfig>> {
    /// The registry
    registry: Rc<Registry<SM>>,
    /// Who
    target: NodeId,
}

/// Why a peer was not found
#[derive(Debug)]
struct NotRegistered(NodeId);

impl std::fmt::Display for NotRegistered {
    /// Say who
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} is not registered", self.0)
    }
}

impl std::error::Error for NotRegistered {}

impl<SM: RaftStateMachine<ControlConfig>> LoopbackPeer<SM> {
    /// The target's raft handle, cloned out of the registry so the borrow ends before the call
    fn target(&self) -> Result<SpikeRaft<SM>, RPCError<ControlConfig>> {
        self.registry
            .rafts
            .borrow()
            .get(&self.target)
            .cloned()
            .ok_or_else(|| RPCError::Unreachable(Unreachable::new(&NotRegistered(self.target))))
    }
}

impl<SM: RaftStateMachine<ControlConfig, SnapshotData = SnapshotData>> RaftNetworkV2<ControlConfig>
    for LoopbackPeer<SM>
{
    type SnapshotData = SnapshotData;

    /// Hand the request to the target's handler
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<ControlConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<ControlConfig>, RPCError<ControlConfig>> {
        self.registry.counters.borrow_mut().appends += 1;
        let target = self.target()?;
        target
            .append_entries(rpc)
            .await
            .map_err(|error| RPCError::Unreachable(Unreachable::new(&error)))
    }

    /// Hand the request to the target's handler
    async fn vote(
        &mut self,
        rpc: VoteRequest<ControlConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<ControlConfig>, RPCError<ControlConfig>> {
        self.registry.counters.borrow_mut().votes += 1;
        let target = self.target()?;
        target
            .vote(rpc)
            .await
            .map_err(|error| RPCError::Unreachable(Unreachable::new(&error)))
    }

    /// Hand the snapshot to the target's handler
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<ControlConfig>,
        snapshot: SnapshotOf<ControlConfig, Self::SnapshotData>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<ControlConfig>, StreamingError<ControlConfig>> {
        let target = self.target().map_err(|_| {
            StreamingError::Unreachable(Unreachable::new(&NotRegistered(self.target)))
        })?;
        target
            .install_full_snapshot(vote, snapshot)
            .await
            .map_err(|error| StreamingError::Unreachable(Unreachable::new(&error)))
    }
}

/// An in-memory log: the control store's shape with the files taken out
#[derive(Clone, Default)]
struct MemLog {
    /// The shared state
    inner: Rc<RefCell<MemLogInner>>,
}

/// The memory log's state
#[derive(Default)]
struct MemLogInner {
    /// Every entry, by index
    entries: BTreeMap<u64, Entry>,
    /// The last vote
    vote: Option<Vote>,
    /// The last committed log id
    committed: Option<LogId>,
    /// The last purged log id
    purged: Option<LogId>,
}

impl RaftLogReader<ControlConfig> for MemLog {
    /// The entries in a range
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, io::Error> {
        let inner = self.inner.borrow();
        let start = match range.start_bound() {
            Bound::Included(s) => Bound::Included(*s),
            Bound::Excluded(s) => Bound::Excluded(*s),
            Bound::Unbounded => Bound::Unbounded,
        };
        let end = match range.end_bound() {
            Bound::Included(e) => Bound::Included(*e),
            Bound::Excluded(e) => Bound::Excluded(*e),
            Bound::Unbounded => Bound::Unbounded,
        };
        Ok(inner
            .entries
            .range((start, end))
            .map(|(_, e)| e.clone())
            .collect())
    }

    /// The last vote
    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.inner.borrow().vote.clone())
    }
}

impl RaftLogStorage<ControlConfig> for MemLog {
    type LogReader = MemLog;

    /// Where the log begins and ends
    async fn get_log_state(&mut self) -> Result<LogState<ControlConfig>, io::Error> {
        let inner = self.inner.borrow();
        let last = inner
            .entries
            .values()
            .next_back()
            .map(|e| e.log_id())
            .or_else(|| inner.purged.clone());
        Ok(LogState {
            last_purged_log_id: inner.purged.clone(),
            last_log_id: last,
        })
    }

    /// A reader
    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    /// Record a vote
    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        self.inner.borrow_mut().vote = Some(vote.clone());
        Ok(())
    }

    /// Record the committed id
    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        self.inner.borrow_mut().committed = committed;
        Ok(())
    }

    /// The committed id
    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        Ok(self.inner.borrow().committed.clone())
    }

    /// Append, and complete the callback at once
    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<ControlConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        {
            let mut inner = self.inner.borrow_mut();
            for entry in entries {
                inner.entries.insert(entry.index(), entry);
            }
        }
        callback.io_completed(Ok(()));
        Ok(())
    }

    /// Drop everything after
    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        let keep = last_log_id.map(|id| id.index());
        self.inner
            .borrow_mut()
            .entries
            .retain(|index, _| keep.is_some_and(|k| *index <= k));
        Ok(())
    }

    /// Drop everything up to
    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        let mut inner = self.inner.borrow_mut();
        inner.entries.retain(|index, _| *index > log_id.index());
        inner.purged = Some(log_id);
        Ok(())
    }
}

/// An in-memory state machine over the control state
#[derive(Clone, Default)]
struct MemMachine {
    /// The shared state
    inner: Rc<RefCell<MemMachineInner>>,
}

/// The memory state machine's state
#[derive(Default)]
struct MemMachineInner {
    /// The last applied
    applied: Option<LogId>,
    /// The last membership
    membership: StoredMembershipOf<ControlConfig>,
    /// The application state
    state: ControlState,
    /// The last snapshot
    snapshot: Option<SnapshotOf<ControlConfig, SnapshotData>>,
}

impl RaftSnapshotBuilder<ControlConfig> for MemMachine {
    type SnapshotData = SnapshotData;

    /// A snapshot of the state
    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<ControlConfig, SnapshotData>, io::Error> {
        let mut inner = self.inner.borrow_mut();
        let meta = SnapshotMeta {
            last_log_id: inner.applied.clone(),
            last_membership: inner.membership.clone(),
        };
        let data = serde_json_bytes(&inner.state)?;
        let snapshot = Snapshot {
            meta,
            snapshot: Cursor::new(data),
        };
        inner.snapshot = Some(snapshot.clone());
        Ok(snapshot)
    }
}

/// Serialize a state, through the facade's serde_json
///
/// # Arguments
///
/// * `state` - The state
fn serde_json_bytes(state: &ControlState) -> io::Result<Vec<u8>> {
    shoal::serde_json::to_vec(state).map_err(io::Error::other)
}

impl RaftStateMachine<ControlConfig> for MemMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = MemMachine;

    /// What has been applied
    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId>, StoredMembershipOf<ControlConfig>), io::Error> {
        let inner = self.inner.borrow();
        Ok((inner.applied.clone(), inner.membership.clone()))
    }

    /// Apply a batch
    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm:
            Stream<Item = Result<EntryResponder<ControlConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            let log_id = entry.log_id();
            let mut inner = self.inner.borrow_mut();
            let response = match entry.payload {
                EntryPayload::Blank => ControlResponse::Applied {
                    topology_version: inner.state.topology_version,
                },
                EntryPayload::Normal(command) => inner.state.apply(&command),
                EntryPayload::Membership(membership) => {
                    inner.membership = StoredMembership::new(Some(log_id.clone()), membership);
                    ControlResponse::Applied {
                        topology_version: inner.state.topology_version,
                    }
                }
            };
            inner.applied = Some(log_id);
            drop(inner);
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    /// The builder
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    /// Install a snapshot
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<ControlConfig>,
        snapshot: SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        let state: ControlState = shoal::serde_json::from_slice(&data).map_err(io::Error::other)?;
        let mut inner = self.inner.borrow_mut();
        inner.state = state;
        inner.applied = meta.last_log_id.clone();
        inner.membership = meta.last_membership.clone();
        inner.snapshot = Some(Snapshot {
            meta: meta.clone(),
            snapshot: Cursor::new(data),
        });
        Ok(())
    }

    /// The last snapshot
    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<ControlConfig, SnapshotData>>, io::Error> {
        Ok(self.inner.borrow().snapshot.clone())
    }
}

/// The resident set of this process, in bytes
fn resident_bytes() -> u64 {
    // the second field of statm is resident pages
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let pages: u64 = statm
        .split_whitespace()
        .nth(1)
        .and_then(|p| p.parse().ok())
        .unwrap_or(0);
    // SAFETY: `sysconf` reads a constant
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    pages * page
}

/// The CPU time this process has used, user and system together
fn cpu_time() -> Duration {
    // SAFETY: a zeroed rusage is a valid out parameter, filled by the call
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    let user = Duration::new(
        usage.ru_utime.tv_sec as u64,
        (usage.ru_utime.tv_usec * 1000) as u32,
    );
    let system = Duration::new(
        usage.ru_stime.tv_sec as u64,
        (usage.ru_stime.tv_usec * 1000) as u32,
    );
    user + system
}

/// The CPU governor cpu 0 runs under, or what the file said instead
fn governor() -> String {
    std::fs::read_to_string("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor")
        .map(|g| g.trim().to_string())
        .unwrap_or_else(|_| "unknown".to_string())
}

/// This machine's name
fn hostname() -> String {
    std::fs::read_to_string("/etc/hostname")
        .map(|h| h.trim().to_string())
        .unwrap_or_else(|_| "unknown".to_string())
}

/// Which timers a group runs under
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Timers {
    /// openraft's defaults: 50 ms heartbeats, 150-300 ms elections
    OpenraftDefault,
    /// The timers [C1](../../docs/src/distributed/node-identity.md) proposes for the control
    /// plane: 500 ms heartbeats and elections at 1.5-3 s, which is `primary_failover_after`'s
    /// shape applied to a group whose members are on one machine
    C1Proposal,
}

impl Timers {
    /// The openraft config for these timers
    fn config(self) -> Arc<Config> {
        let (heartbeat, min, max) = match self {
            Timers::OpenraftDefault => {
                let d = Config::default();
                (
                    d.heartbeat_interval,
                    d.election_timeout_min,
                    d.election_timeout_max,
                )
            }
            Timers::C1Proposal => (500, 1500, 3000),
        };
        Arc::new(
            Config {
                cluster_name: "spike".to_string(),
                heartbeat_interval: heartbeat,
                election_timeout_min: min,
                election_timeout_max: max,
                ..Config::default()
            }
            .validate()
            .expect("the timers validate"),
        )
    }

    /// One line naming these timers
    fn label(self) -> String {
        let config = self.config();
        format!(
            "heartbeat {} ms, election {}-{} ms",
            config.heartbeat_interval, config.election_timeout_min, config.election_timeout_max
        )
    }
}

/// Start N groups of three, each with stores the builder makes, and wait for every leader
///
/// # Arguments
///
/// * `count` - How many groups
/// * `timers` - The timers every group runs under
/// * `registry` - Where the rafts go
/// * `stores` - Makes a log and a state machine for one member
async fn start_groups<SM, LS, F, Fut>(
    count: usize,
    timers: Timers,
    registry: &Rc<Registry<SM>>,
    mut stores: F,
) -> Vec<SpikeRaft<SM>>
where
    SM: RaftStateMachine<ControlConfig, SnapshotData = SnapshotData>,
    LS: RaftLogStorage<ControlConfig>,
    F: FnMut(NodeId) -> Fut,
    Fut: Future<Output = (LS, SM)>,
{
    let config = timers.config();
    let mut leaders = Vec::with_capacity(count);
    for group in 0..count {
        // three members, ids that never collide across groups
        let ids: Vec<NodeId> = (0..3)
            .map(|i| NodeId::from((group * 3 + i + 1) as u64))
            .collect();
        let mut first = None;
        for id in &ids {
            let (log, machine) = stores(*id).await;
            let raft = Raft::<ControlConfig, SM>::new(
                *id,
                config.clone(),
                Loopback {
                    registry: registry.clone(),
                },
                log,
                machine,
            )
            .await
            .expect("a raft starts");
            registry.rafts.borrow_mut().insert(*id, raft.clone());
            first.get_or_insert(raft);
        }
        let first = first.expect("three members");
        let members: BTreeMap<NodeId, MemberRecord> =
            ids.iter().map(|id| (*id, member(*id))).collect();
        first
            .initialize(members)
            .await
            .expect("a group initializes");
        leaders.push(first);
    }
    // every group has an established leader before anything is measured: one that has seen
    // its own first entry commit, which is what `state == Leader` says
    for raft in &mut leaders {
        let metrics = raft
            .wait(Some(Duration::from_secs(120)))
            .metrics(|m| m.current_leader.is_some(), "a leader")
            .await
            .expect("a group elects a leader");
        let leader = metrics.current_leader.expect("a leader");
        // measure through the leader, whoever it turned out to be
        let leader = registry
            .rafts
            .borrow()
            .get(&leader)
            .cloned()
            .expect("the leader is registered");
        leader
            .wait(Some(Duration::from_secs(120)))
            .state(openraft::ServerState::Leader, "the leader is established")
            .await
            .expect("a leader establishes itself");
        *raft = leader;
    }
    leaders
}

/// Shut every raft in a registry down, and empty it
///
/// # Arguments
///
/// * `registry` - The registry
async fn stop_all<SM: RaftStateMachine<ControlConfig>>(registry: &Rc<Registry<SM>>) {
    let rafts: Vec<SpikeRaft<SM>> = std::mem::take(&mut *registry.rafts.borrow_mut())
        .into_values()
        .collect();
    for raft in rafts {
        let _ = raft.shutdown().await;
    }
}

/// Take a percentile of sorted samples
///
/// # Arguments
///
/// * `sorted` - The samples, ascending
/// * `p` - The percentile, 0 to 100
fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let rank = ((p / 100.0) * (sorted.len() - 1) as f64).round() as usize;
    sorted[rank.min(sorted.len() - 1)]
}

/// Render a duration in microseconds
///
/// # Arguments
///
/// * `d` - The duration
fn us(d: Duration) -> String {
    format!("{:.1}", d.as_secs_f64() * 1e6)
}

/// Time `APPENDS` writes through one leader, one after another
///
/// A write refused with a forward to another leader follows it: a group whose leadership moved
/// mid-measurement is timed through whoever leads it now, and the sample includes the move.
///
/// # Arguments
///
/// * `leader` - The leader
/// * `registry` - Where a new leader is found
async fn time_appends<SM: RaftStateMachine<ControlConfig>>(
    leader: &SpikeRaft<SM>,
    registry: &Rc<Registry<SM>>,
) -> Vec<Duration> {
    let mut samples = Vec::with_capacity(APPENDS);
    let mut leader = leader.clone();
    for _ in 0..APPENDS {
        let started = Instant::now();
        loop {
            match leader
                .client_write(ControlCommand::ObserveMember(member(NodeId::from(1))))
                .await
            {
                Ok(_) => break,
                Err(openraft::error::RaftError::APIError(
                    openraft::error::ClientWriteError::ForwardToLeader(forward),
                )) => {
                    // follow the leader, or wait for one to be elected
                    match forward
                        .leader_id
                        .and_then(|id| registry.rafts.borrow().get(&id).cloned())
                    {
                        Some(next) => leader = next,
                        None => {
                            glommio::timer::Timer::new(Duration::from_millis(50)).await;
                        }
                    }
                }
                Err(error) => panic!("a write failed: {error}"),
            }
        }
        samples.push(started.elapsed());
    }
    samples.sort();
    samples
}

/// The idle cost of N groups on memory stores
///
/// # Arguments
///
/// * `count` - How many groups
/// * `timers` - The timers they run under
async fn idle(count: usize, timers: Timers) -> String {
    let registry = Rc::new(Registry::<MemMachine> {
        rafts: RefCell::new(BTreeMap::new()),
        counters: RefCell::new(Counters::default()),
    });
    let before_rss = resident_bytes();
    let started = Instant::now();
    let leaders = start_groups(count, timers, &registry, |_| async {
        (MemLog::default(), MemMachine::default())
    })
    .await;
    let startup = started.elapsed();
    // settle, then measure a window with nothing but heartbeats in it
    glommio::timer::Timer::new(Duration::from_secs(1)).await;
    let rss = resident_bytes();
    let cpu_before = cpu_time();
    let appends_before = registry.counters.borrow().appends;
    let window_started = Instant::now();
    glommio::timer::Timer::new(IDLE_WINDOW).await;
    let window = window_started.elapsed();
    let cpu = cpu_time() - cpu_before;
    let appends = registry.counters.borrow().appends - appends_before;
    let per_group_rss = (rss.saturating_sub(before_rss)) as f64 / count as f64 / 1024.0;
    let row = format!(
        "| {count} | {} | {:.1} | {:.1} | {:.2} | {:.0} | {:.1} |",
        leaders.len(),
        rss as f64 / 1024.0 / 1024.0,
        per_group_rss,
        cpu.as_secs_f64() / window.as_secs_f64() * 100.0,
        appends as f64 / window.as_secs_f64(),
        startup.as_secs_f64(),
    );
    stop_all(&registry).await;
    row
}

/// Durable append latency: one group alone, then every group at once
async fn durable() -> Vec<String> {
    let dir = tempfile::tempdir().expect("a temp dir");
    let root = dir.path().to_path_buf();
    let registry = Rc::new(Registry::<durable::ControlStateMachine> {
        rafts: RefCell::new(BTreeMap::new()),
        counters: RefCell::new(Counters::default()),
    });
    let make = |root: std::path::PathBuf| {
        move |id: NodeId| {
            let path = root.join(id.to_string());
            async move { durable::open(&path).await.expect("a durable store opens") }
        }
    };
    // one group, alone
    let leaders = start_groups(1, Timers::C1Proposal, &registry, make(root.clone())).await;
    let alone = time_appends(&leaders[0], &registry).await;
    stop_all(&registry).await;
    let mut rows = vec![format!(
        "| 1 | 1 | {} | {} | {} |",
        us(percentile(&alone, 50.0)),
        us(percentile(&alone, 99.0)),
        us(*alone.last().unwrap_or(&Duration::ZERO)),
    )];
    // many groups, all appending at once: each leader writes `APPENDS` entries in its own task
    let leaders = start_groups(
        DURABLE_COUNT,
        Timers::C1Proposal,
        &registry,
        make(root.join("many")),
    )
    .await;
    let mut tasks = Vec::with_capacity(leaders.len());
    for leader in leaders {
        let registry = registry.clone();
        tasks.push(
            glommio::spawn_local(async move { time_appends(&leader, &registry).await }).detach(),
        );
    }
    let mut all = Vec::with_capacity(DURABLE_COUNT * APPENDS);
    for task in tasks {
        all.extend(task.await.expect("a timing task finishes"));
    }
    all.sort();
    stop_all(&registry).await;
    rows.push(format!(
        "| {DURABLE_COUNT} | {DURABLE_COUNT} | {} | {} | {} |",
        us(percentile(&all, 50.0)),
        us(percentile(&all, 99.0)),
        us(*all.last().unwrap_or(&Duration::ZERO)),
    ));
    rows
}

/// Run the spike on a pinned executor and print the tables
/// The member counts the fanout tables sweep
const FANOUT_MEMBERS: &[usize] = &[3, 8, 16, 32, 64];

/// The table counts the fanout tables sweep
const FANOUT_TABLES: &[usize] = &[1, 4, 16, 64];

/// The subscriber counts a push is priced at
const FANOUT_SUBSCRIBERS: &[usize] = &[1, 100, 1000];

/// The detector interval the report traffic is priced at, in milliseconds
const REPORT_INTERVAL_MS: u64 = 500;

/// How many times an encoding is repeated before its median is taken
const FANOUT_ROUNDS: usize = 200;

/// The tablet map a cluster of `members` nodes and `tables` tables commits once initialized
///
/// # Arguments
///
/// * `members` - How many members, the bootstrapper included
/// * `tables` - How many tables the schema has
fn map_for(members: usize, tables: usize) -> TabletMap {
    let mut state = ControlState::default();
    let ids: Vec<NodeId> = (0..members).map(|_| NodeId::mint()).collect();
    // the bootstrapper, then every joiner admitted and observed
    state.apply(&ControlCommand::Bootstrap {
        cluster: ClusterId::mint(),
        policy: shoal::server::conf::Cluster::default().policy(),
        member: member(ids[0]),
    });
    for id in &ids[1..] {
        state.apply(&ControlCommand::Admit(member(*id)));
        state.apply(&ControlCommand::ObserveMember(member(*id)));
    }
    // then the one explicit placement over all of them, with the schema's tables
    state.apply(&ControlCommand::Initialize {
        op: shoal::uuid::Uuid::new_v4(),
        principal: "spike".to_string(),
        expected_version: state.topology_version,
        nodes: ids.clone(),
        tables: (0..tables)
            .map(|index| {
                let name = format!("table_{index}");
                let id = TableId::of(&name);
                (name, id)
            })
            .collect(),
        buckets: Vec::new(),
        schema: Default::default(),
    });
    TabletMap::from_state(&state, Some(ids[0]), &[])
}

/// The median of a run of timings
///
/// # Arguments
///
/// * `f` - What to time, run `FANOUT_ROUNDS` times
fn median_of<F: FnMut()>(mut f: F) -> Duration {
    let mut timings: Vec<Duration> = (0..FANOUT_ROUNDS)
        .map(|_| {
            let start = Instant::now();
            f();
            start.elapsed()
        })
        .collect();
    timings.sort();
    percentile(&timings, 0.5)
}

/// Price the topology push and the report traffic at every size the sweep names
fn fanout() {
    println!("shoal-spike fanout: topology fanout and report traffic, Q13 at M3");
    println!(
        "host {} · governor {} · json bodies as the wire carries them",
        hostname(),
        governor()
    );
    println!();
    // the frame every subscribed client is pushed, per members and tables
    println!(
        "## Topology frame: encoded bytes and encode time per version (median of {FANOUT_ROUNDS})"
    );
    println!();
    println!("| members | tables | frame bytes | encode µs |");
    println!("| --- | --- | --- | --- |");
    for members in FANOUT_MEMBERS {
        for tables in FANOUT_TABLES {
            let map = map_for(*members, *tables);
            let frame = map.frame();
            let bytes = shoal::serde_json::to_vec(&frame)
                .expect("a frame encodes")
                .len();
            let encode = median_of(|| {
                let _ = shoal::serde_json::to_vec(&frame).expect("a frame encodes");
            });
            println!("| {members} | {tables} | {bytes} | {} |", us(encode));
        }
    }
    println!();
    // one version's push to S subscribers: encoded once, copied once per subscriber
    println!("## Push of one version, 64 members and 16 tables, per subscriber count");
    println!();
    println!("| subscribers | bytes written | µs per version (encode once, copy per subscriber) |");
    println!("| --- | --- | --- |");
    let map = map_for(64, 16);
    let frame = map.frame();
    for subscribers in FANOUT_SUBSCRIBERS {
        let bytes = shoal::serde_json::to_vec(&frame)
            .expect("a frame encodes")
            .len()
            * subscribers;
        let push = median_of(|| {
            let json = shoal::serde_json::to_vec(&frame).expect("a frame encodes");
            let copies: Vec<Vec<u8>> = (0..*subscribers).map(|_| json.clone()).collect();
            std::hint::black_box(copies);
        });
        println!("| {subscribers} | {bytes} | {} |", us(push));
    }
    println!();
    // the same frame with replica sets that left the rule and moves in flight, which F45 added
    println!("## Topology frame with configured sets and moves (F45), 64 members and 16 tables");
    println!();
    println!("| configured sets | moves | frame bytes | encode µs |");
    println!("| --- | --- | --- | --- |");
    let members: Vec<NodeId> = map.members.keys().copied().collect();
    for (sets, moves) in [(0, 0), (16, 0), (64, 0), (64, 8)] {
        let mut busy = map.frame();
        // a set is the sixty-four tablets the rule gives one node list, served by three shards
        busy.configurations = (0..sets)
            .map(|set| ConfiguredSet {
                tablets: (0..64u16).map(|k| set as u16 + 64 * k).collect(),
                members: (0..3)
                    .map(|copy| ShardAddr::new(members[(set + copy) % members.len()], 3))
                    .collect(),
                published_at: 1_000 + set as u64,
            })
            .collect();
        busy.moves = (0..moves)
            .map(|index| MoveSummary {
                op: shoal::uuid::Uuid::new_v4(),
                tablets: (0..64u16).map(|k| index as u16 + 64 * k).collect(),
                from: ShardAddr::new(members[index % members.len()], 2),
                to: ShardAddr::new(members[(index + 7) % members.len()], 5),
                phase: "catching_up".to_string(),
            })
            .collect();
        let bytes = shoal::serde_json::to_vec(&busy)
            .expect("a frame encodes")
            .len();
        let encode = median_of(|| {
            let _ = shoal::serde_json::to_vec(&busy).expect("a frame encodes");
        });
        println!("| {sets} | {moves} | {bytes} | {} |", us(encode));
    }
    println!();
    // the pool map beside it, X2's
    let today = shoal::serde_json::to_vec(&frame)
        .expect("a frame encodes")
        .len();
    print!("{}", placement::poolmap::fanout_tables(today));
    // and the pool map F85 commits, measured rather than modelled
    print!("{}", pool_map_tables(today));
    // the report every member sends the leader, and what the leader takes in per second
    println!("## Status reports at a {REPORT_INTERVAL_MS} ms interval");
    println!();
    println!("| members | report bytes | reports/s at the leader | bytes/s in at the leader | stats bytes | stats bytes/s in at the leader |");
    println!("| --- | --- | --- | --- | --- | --- |");
    for members in FANOUT_MEMBERS {
        let mut report = StatusReport {
            node: NodeId::mint(),
            incarnation: 3,
            seq: 100_000,
            topology_version: 100,
            applied_index: 100_000,
            shards_failed: Vec::new(),
            reachability: (0..members - 1).map(|_| (NodeId::mint(), 250)).collect(),
            quarantined: Vec::new(),
            free_bytes: 0,
            // two roots at full width, the lab's split layout: the WAL's beside the archives'
            // (F82)
            roots: report_roots(),
            devices: Vec::new(),
            group_bytes: Vec::new(),
            wire_max: shoal::shared::protocol::PROTOCOL_VERSION,
            stats: None,
        };
        let bytes = shoal::serde_json::to_vec(&report)
            .expect("a report encodes")
            .len();
        // the same report carrying a node's figures for a schema of four busy tables, which
        // rides one report in every STATS_EVERY_REPORTS (F52)
        report.stats = Some(busy_node_stats(4));
        let with_stats = shoal::serde_json::to_vec(&report)
            .expect("a report encodes")
            .len();
        let per_second = (members - 1) as f64 * 1000.0 / REPORT_INTERVAL_MS as f64;
        let stats_per_second = per_second / STATS_EVERY_REPORTS as f64;
        println!(
            "| {members} | {bytes} | {per_second:.0} | {:.0} | {with_stats} | {:.0} |",
            per_second * bytes as f64,
            per_second * bytes as f64 + stats_per_second * (with_stats - bytes) as f64
        );
    }
}

/// The roots a node with its archives on a disk of their own reports, every figure at full width
fn report_roots() -> Vec<shoal::shared::capacity::RootCapacity> {
    use shoal::shared::capacity::{RootCapacity, RootUse};
    vec![
        RootCapacity {
            path: "/optane/shoal-tmdb".to_string(),
            device: "259:1".to_string(),
            size_bytes: 279_964_545_024,
            free_bytes: 260_610_506_752,
            uses: vec![RootUse::Primary, RootUse::Latency],
        },
        RootCapacity {
            path: "/hdd/shoal-tmdb".to_string(),
            device: "8:1".to_string(),
            size_bytes: 6_001_039_839_232,
            free_bytes: 5_885_028_098_048,
            uses: vec![RootUse::Throughput],
        },
    ]
}

/// How many status reports in a row one carries a node's figures, as the control plane sends them
const STATS_EVERY_REPORTS: u64 = shoal::server::control::stats::STATS_EVERY_REPORTS as u64;

/// A node's figures for a schema of busy tables, every field non-zero, for pricing the report
///
/// # Arguments
///
/// * `tables` - How many tables the schema holds
fn busy_node_stats(tables: usize) -> shoal::shared::protocol::stats::NodeStats {
    use shoal::shared::protocol::stats::{NodeStats, Rates, TableStats, WriteCounters, WriteRates};
    // a rate with three windows that print at full width
    let rates = Rates {
        r10s: 12_345.678,
        r1m: 11_234.567,
        r5m: 10_123.456,
    };
    let write_rates = WriteRates {
        inserts: rates,
        updates: rates,
        deletes: rates,
        insert_bytes: rates,
        update_bytes: rates,
        delete_bytes: rates,
        misses: rates,
    };
    let counters = WriteCounters {
        inserts: 123_456_789,
        updates: 123_456_789,
        deletes: 123_456_789,
        insert_bytes: 123_456_789_012,
        update_bytes: 123_456_789_012,
        delete_bytes: 123_456_789_012,
        misses: 123_456,
    };
    // one row per table, and their sum
    let row = |table: String| TableStats {
        table,
        groups: 12,
        groups_led: 4,
        tablets: 4096,
        tablets_led: 1365,
        partitions: 12_345_678,
        partitions_led: 4_115_226,
        chained: 0,
        bytes: 123_456_789_012,
        bytes_led: 41_152_263_004,
        applied: write_rates,
        led: write_rates,
        applied_total: counters,
        led_total: counters,
    };
    let mut stats = NodeStats::empty(NodeId::mint());
    stats.tables = (0..tables).map(|table| row(format!("table_{table}"))).collect();
    stats.total = row(String::new());
    stats.stream_sent = rates;
    stats.stream_received = rates;
    stats
}

/// A pool map as F85 commits it: so many members, each with so many devices of so many slices
///
/// Every member stands on a host of its own in one of four racks, and every device is a 1 TB
/// `ssd`, so every record carries the domains and the size a deployed one does.
///
/// # Arguments
///
/// * `members` - The members
/// * `devices` - The devices each member claimed
/// * `slices` - The slices each device is cut into
fn pool_map_of(members: usize, devices: usize, slices: u16) -> shoal::shared::poolmap::PoolMap {
    use shoal::shared::devices::{DeviceFacts, DeviceId, SliceId};
    let mut map = shoal::shared::poolmap::PoolMap::default();
    for member in 0..members {
        // its domains, as its record names them
        let domains: BTreeMap<String, String> = [
            ("host".to_string(), format!("host-{member:02}")),
            ("rack".to_string(), format!("rack-{}", member % 4)),
        ]
        .into_iter()
        .collect();
        let facts: Vec<DeviceFacts> = (0..devices)
            .map(|_| DeviceFacts {
                id: DeviceId::mint(),
                class: "ssd".to_string(),
                slices: (0..slices).map(|_| SliceId::mint()).collect(),
                size_bytes: 1_000_204_886_016,
                weight: None,
                write_back: false,
                rotational: false,
                journal: None,
            })
            .collect();
        map.observe(NodeId::mint(), &domains, &facts)
            .expect("a member's devices are its own");
    }
    map
}

/// The pool map's frame as F85 commits it, at the lab's shapes and at sixty-four members,
/// beside X2's model of it
///
/// # Arguments
///
/// * `today` - The bytes of today's tablet frame at sixty-four members and sixteen tables
fn pool_map_tables(today: usize) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(out, "## The pool map as F85 commits it, JSON as the topology frame is pushed\n");
    let _ = writeln!(
        out,
        "| shape | members | devices | slices | frame bytes | bytes a device | over today's tablet frame | encode µs |"
    );
    let _ = writeln!(out, "| --- | --- | --- | --- | --- | --- | --- | --- |");
    for (name, members, devices, slices) in [
        ("lab", 3, 1, 1u16),
        ("lab-2", 3, 2, 1),
        ("6x12", 6, 12, 1),
        ("6x12-slices", 6, 12, 4),
        ("64x12", 64, 12, 1),
    ] {
        let map = pool_map_of(members, devices, slices);
        let bytes = shoal::serde_json::to_vec(&map).expect("a map encodes").len();
        let encode = median_of(|| {
            let _ = shoal::serde_json::to_vec(&map).expect("a map encodes");
        });
        let count = members * devices;
        let _ = writeln!(
            out,
            "| {name} | {members} | {count} | {} | {bytes} | {:.0} | {:.2}× | {} |",
            count * usize::from(slices),
            bytes as f64 / count as f64,
            bytes as f64 / today as f64,
            us(encode)
        );
    }
    out.push('\n');
    // what history costs: one reweight keeps an era a device
    let mut map = pool_map_of(3, 2, 1);
    let before = shoal::serde_json::to_vec(&map).expect("a map encodes").len();
    let nodes: Vec<NodeId> = map.devices.values().map(|record| record.node).collect::<std::collections::BTreeSet<_>>().into_iter().collect();
    let mut domains = BTreeMap::new();
    domains.insert("host".to_string(), "moved".to_string());
    for node in nodes {
        map.refresh_domains(node, &domains);
    }
    let after = shoal::serde_json::to_vec(&map).expect("a map encodes").len();
    let _ = writeln!(
        out,
        "A change of every device's domains keeps an era a device: lab-2 goes from {before} to {after} bytes, {:.0} a device.\n",
        (after - before) as f64 / 6.0
    );
    out
}

fn main() {
    // the fanout tables stand alone: no executor, no groups
    if std::env::args().nth(1).as_deref() == Some("fanout") {
        fanout();
        return;
    }
    // X6's device store measurements run executors of their own
    if std::env::args().nth(1).as_deref() == Some("device") {
        let args: Vec<String> = std::env::args().skip(2).collect();
        device::main(&args);
        return;
    }
    // and X6's figures retaken from the store F85 built
    if std::env::args().nth(1).as_deref() == Some("store") {
        let args: Vec<String> = std::env::args().skip(2).collect();
        store::main(&args);
        return;
    }
    // and X11's streams, whose server is executors and whose client is tokio
    if std::env::args().nth(1).as_deref() == Some("stream") {
        let args: Vec<String> = std::env::args().skip(2).collect();
        stream::main(&args);
        return;
    }
    // X13's driver alone, its client tokio and its server X11's
    if std::env::args().nth(1).as_deref() == Some("driver") {
        let args: Vec<String> = std::env::args().skip(2).collect();
        driver::main(&args);
        return;
    }
    // O153's figures, each always-on figure's primitive timed on one pinned core
    if std::env::args().nth(1).as_deref() == Some("figures") {
        let args: Vec<String> = std::env::args().skip(2).collect();
        figures::main(&args);
        return;
    }
    // X41's answer written where it was read against after a hop, two pinned executors in process
    if std::env::args().nth(1).as_deref() == Some("hop") {
        let args: Vec<String> = std::env::args().skip(2).collect();
        hop::main(&args);
        return;
    }
    // X21's placement values over tablets, pure as X2's simulation is
    if std::env::args().nth(1).as_deref() == Some("order") {
        let args: Vec<String> = std::env::args().skip(2).collect();
        order::main(&args);
        return;
    }
    // so does X2's placement simulation, which is pure
    if std::env::args().nth(1).as_deref() == Some("placement") {
        let args: Vec<String> = std::env::args().skip(2).collect();
        placement::main(&args);
        return;
    }
    println!(
        "shoal-spike: openraft {} on the glommio runtime",
        "0.10.0-alpha.34"
    );
    println!(
        "host {} · governor {} · pinned to cpu 1 · three members per group",
        hostname(),
        governor()
    );
    println!();
    let handle = LocalExecutorBuilder::new(Placement::Fixed(1))
        .name("shoal-spike")
        .spawn(|| async move {
            // a warm-up, so the first row measures a group and not the executor's first touch
            // of its own memory
            let _ = idle(1, Timers::OpenraftDefault).await;
            for timers in [Timers::OpenraftDefault, Timers::C1Proposal] {
                println!(
                    "## Idle cost, memory stores, {}s window, {}",
                    IDLE_WINDOW.as_secs(),
                    timers.label()
                );
                println!();
                println!("| groups | leaders | RSS MiB | RSS delta/group KiB | idle CPU % of one core | append_entries/s | startup s |");
                println!("| --- | --- | --- | --- | --- | --- | --- |");
                for count in IDLE_COUNTS {
                    let row = idle(*count, timers).await;
                    println!("{row}");
                }
                println!();
            }
            println!(
                "## Durable append, control store under a temp dir, {APPENDS} writes per leader, {}",
                Timers::C1Proposal.label()
            );
            println!();
            println!("| groups | leaders writing at once | p50 µs | p99 µs | max µs |");
            println!("| --- | --- | --- | --- | --- |");
            for row in durable().await {
                println!("{row}");
            }
        })
        .expect("the spike's executor spawns");
    handle.join().expect("the spike finishes");
}
