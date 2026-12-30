//! The tablet groups a shard hosts: building them, proposing through them, applying for them
//!
//! The replication half of a shard ([F40](../../../../docs/src/features/replication.md)). A
//! cluster node's shard computes from every map it installs which groups it is a member of,
//! builds a `Raft` per group on a task of its own, proposes every write it is routed through
//! the group serving the write's tablet, applies every committed batch the group's state machine
//! hands the loop, and resolves the shard's WAL segments as the groups apply past them. A
//! standalone node never enters this file: it has no WAL, no groups and no replication lane.
//!
//! # Invariants
//!
//! **The loop never awaits a `Raft` method.** `Raft::new` re-applies the checkpoint up to the
//! committed log id on the calling task, through `apply`, which posts to this loop and waits;
//! `client_write` waits for a commit that needs the loop to apply. Both are spawned, and the
//! loop hears their outcome as a message. Every `Raft` method call in this file is inside a
//! `spawn_local`.
//!
//! **An apply batch is applied in order, and parks whole.** A command that needs a partition
//! read from disk stops the batch where it stands; the read lands, the batch resumes at that
//! command, and nothing after it is applied first. Committed order is what makes every replica
//! derive the same result.
//!
//! **A segment is handed to the compactors in generation order, once, when every group's frames
//! in it are applied or gone.** That is [P4](../../../../docs/src/distributed/protocol.md) by
//! construction: nothing an archive holds was uncommitted when it was written.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_channel::oneshot;
use kanal::AsyncSender;
use openraft::error::{ClientWriteError, LinearizableReadError, RaftError};
use openraft::storage::EntryResponder;
use openraft::{Config, EntryPayload, Raft, ReadPolicy, SnapshotPolicy, StoredMembership};
use openraft_rt::WatchReceiver as _;
use tracing::{event, Level, Span};
use uuid::Uuid;

use super::snapshots::INSTALLING_ALREADY;
use super::Shard;
use crate::server::control::repair::{Quarantine, QuarantineAction, QuarantineReason};
use crate::server::control::{offer, ControlRequest, NotTaken};
use crate::server::database::ShoalDatabase;
use crate::server::map::GroupSpec;
use crate::server::messages::{QueryMetadata, ServerMsg};
use crate::server::peer::{LinkEvent, ReplicateReply};
use crate::server::replication::machine::{identity_ms, FRESH_AT_RECEIPT_MS};
use crate::server::replication::admission::{ProposalGate, ProposalPermit};
use crate::server::replication::install::{crash_point, CrashPoint};
use crate::server::replication::network::retention_spares_held;
use crate::server::replication::snapshot::{
    self, BuiltSnapshot, SnapshotManifest, SnapshotProvenance, SnapshotTrailer, SnapshotWriter, SNAPSHOTS_DIR,
};
use crate::server::replication::{
    ApplyOutcome, ApplyWaitEnd, BarrierAnswer, CommandResult, PlacementAnswer, DataConfig, GroupMachine, GroupNetwork,
    GroupReport, IntegrityStats, Lease, MachineState, ProposalOutcome, Remembered, ReplicationVerb,
    ResultKind, RpcFailure, ShardNetwork, ShardPeer, ShardReplication, SnapshotStats, Stall, TableHolding,
};
use crate::server::ring::Ring;
use crate::server::stage_profile::{StageDurability, StageOp, Stamp};
use crate::server::tables::storage::fs::{GroupUsage, UsageVersion};
use crate::server::tables::ApplyStep;
use crate::server::wal::{
    Checkpoint, GroupCheckpoint, GroupRetries, GroupStore, MemoryWal, Retries, RetriesEncoder,
    ShardWal, Vote, WalLogId,
};
use crate::server::ServerError;
use crate::shared::identity::{ClusterId, GroupId, NodeId, ShardAddr, TableId};
use crate::shared::objects::stripe_key;
use crate::shared::placement_state::{PgKey, PlacementState, RecordInput};
use crate::shared::pool_placement::pg_of;
use crate::shared::queries::ConditionRefusal;
use crate::shared::stripes::StripeRow;
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::peer::{Command, ReplicateKind, ReplicateRequestHead, RequestId};
use crate::shared::protocol::read::SessionToken;
use crate::shared::protocol::stats::{WriteCounters, WriteShedCause};
use crate::shared::responses::ResponseError;
use crate::shared::traits::{QuerySupport, TableNameSupport};
use crate::storage::CompactionJob;
use std::path::{Path, PathBuf};

/// The names a segment sweep's parts are counted under in a shard's loop profile, by whoever asked
/// for the sweep ([O160](../../../../docs/src/appendix/optimizations.md#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds))
///
/// A sweep runs between messages after nearly every applied batch, and once for each sealed
/// segment's message: counted under one name, the many cheap sweeps after applies would drown the
/// rare sealed one, so each caller passes the names its sweep is counted under.
#[cfg(feature = "loop-profile")]
#[derive(Debug, Clone, Copy)]
pub(super) struct SweepKinds {
    /// Listing the segments and judging each handed, purged or resolved
    pub(super) judge: &'static str,
    /// Finding and sorting each handed segment's frames, and the rest of a hand-off but its sends
    pub(super) frames: &'static str,
    /// The awaited sends to the compactors' channels
    pub(super) send: &'static str,
    /// Closing and removing each purged segment, awaited
    pub(super) delete: &'static str,
    /// Moving the checkpoints of the tables with nothing to merge in a handed segment
    pub(super) advance: &'static str,
    /// Judging the retention budget, which lists the segments again
    pub(super) retention: &'static str,
    /// How many segments the sweep handed to the compactors, a count rather than a time
    pub(super) segments: &'static str,
    /// How many frames those segments held, a count, counted only when one was handed
    pub(super) handed_frames: &'static str,
}

#[cfg(feature = "loop-profile")]
impl SweepKinds {
    /// The sweep a sealed segment's message asks for
    pub(super) const SEALED: Self = Self {
        judge: "sealed:judge",
        frames: "sealed:frames",
        send: "sealed:send",
        delete: "sealed:delete",
        advance: "sealed:advance",
        retention: "sealed:retention",
        segments: "count:sealed-segments",
        handed_frames: "count:sealed-frames",
    };

    /// Every other sweep: between messages after an applied batch, a repair's rotation, the fixture's
    pub(super) const BETWEEN: Self = Self {
        judge: "sweep:judge",
        frames: "sweep:frames",
        send: "sweep:send",
        delete: "sweep:delete",
        advance: "sweep:advance",
        retention: "sweep:retention",
        segments: "count:sweep-segments",
        handed_frames: "count:sweep-frames",
    };
}

/// What a call to hand sealed segments to the compactors did, for the sweep or step that made it
/// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step))
#[derive(Debug)]
pub(super) struct HandedOff<T> {
    /// How many segments it handed
    pub(super) segments: usize,
    /// How many frames they held
    pub(super) frames: usize,
    /// How long its sends to the compactors' channels took
    pub(super) sending: Duration,
    /// Each handed segment's tables with nothing for a compactor to merge there, done with it now
    /// (item 258)
    pub(super) merged_now: Vec<(u64, T)>,
    /// What its walks did, in a `loop-profile` build alone (O222)
    #[cfg(feature = "loop-profile")]
    pub(super) tally: super::handoff::WalkTally,
    /// How many index entries its walks visited, in a `loop-profile` build alone (O222)
    #[cfg(feature = "loop-profile")]
    pub(super) entries: usize,
    /// Its thread's counters as its first walk or finish began, when its caller asked for them, in a
    /// `loop-profile` build alone (O222)
    #[cfg(feature = "loop-profile")]
    pub(super) probe: Option<super::handoff::StepProbe>,
}

impl<T> Default for HandedOff<T> {
    /// Nothing handed
    fn default() -> Self {
        HandedOff {
            segments: 0,
            frames: 0,
            sending: Duration::ZERO,
            merged_now: Vec::new(),
            #[cfg(feature = "loop-profile")]
            tally: super::handoff::WalkTally::default(),
            #[cfg(feature = "loop-profile")]
            entries: 0,
            #[cfg(feature = "loop-profile")]
            probe: None,
        }
    }
}

/// How long a proposer waits before asking its own group again while its lease starts
const LEASE_POLL: Duration = Duration::from_millis(20);

/// How often a shard looks for a group it leads that its placement primary should lead
const BALANCE_INTERVAL: Duration = Duration::from_secs(5);

/// How long a shard has to have led a group before it hands it back to the placement primary
///
/// Long enough that a lead that just moved, by an election or a handoff, is not moved again
/// before the member it left has come back and caught up.
const BALANCE_SETTLE: Duration = Duration::from_secs(10);

/// How many entries behind this shard's log any voter may be for a group's lead to be handed
/// back, so a transfer never lands on, or restarts the stream to, a member still catching up
const BALANCE_LAG: u64 = 16;

/// How long after handing a group back a shard waits before trying that group again
const BALANCE_RETRY: Duration = Duration::from_secs(60);

/// How long a shard waits to try a group again after its primary said it may not lead, or did not
/// answer
///
/// Shorter than `BALANCE_RETRY`, since a refusal costs no leader change: a member that refused
/// while it applied its backlog has its leads back soon after it is through, not up to a minute
/// later ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md)).
const MAY_LEAD_RETRY: Duration = Duration::from_secs(10);

/// How often a proposal waiting in openraft asks whether its leader has gone quiet
/// ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md))
const QUIET_POLL: Duration = Duration::from_millis(100);

/// How long a handback waits for its primary to say whether it may lead
const MAY_LEAD_TIMEOUT: Duration = Duration::from_millis(500);

/// How often a shard reads the free bytes of its storage against the append reserve
/// ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md))
const DISK_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// How often a shard under the append reserve hands on the leads it still holds
const DISK_HANDOFF_INTERVAL: Duration = Duration::from_secs(5);

/// How many deadline ticks pass between two sweeps of the WAL segments
const REPORT_EVERY_TICKS: u32 = 10;

/// The parts a tick's replication report is timed by, kept in a `loop-profile` build alone
/// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
///
/// A report built on request keeps nothing, and a product build's recorder is empty, its
/// marks doing nothing.
#[derive(Debug, Default)]
pub(super) struct ReportParts {
    /// Each part's name and how long it took, in the order they were marked
    #[cfg(feature = "loop-profile")]
    parts: Vec<(&'static str, Duration)>,
    /// When the last part ended, if this recorder times its parts
    #[cfg(feature = "loop-profile")]
    at: Option<Instant>,
}

/// A tick's replication report while it is built a step at a time on the loop's second inbox
/// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
///
/// Every group's report is built in id order, [`REPORT_STEP`](super::idle::REPORT_STEP) a step,
/// then the shard's own figures over them in a step of their own, so no step holds the loop long.
/// A group added below the cursor while the report is built waits for the next tick's, and one
/// removed is reported once more.
#[derive(Debug, Default)]
pub(super) struct ReportBuild {
    /// The groups' reports built so far, in id order
    groups: Vec<GroupReport>,
    /// The last group built, which the next step starts after
    after: Option<GroupId>,
    /// Whether every group is built, so the next step is the shard's own figures
    built: bool,
}

impl ReportParts {
    /// A recorder that times every part from now on, in a `loop-profile` build
    fn timed() -> Self {
        ReportParts {
            #[cfg(feature = "loop-profile")]
            parts: Vec::with_capacity(8),
            #[cfg(feature = "loop-profile")]
            at: Some(Instant::now()),
        }
    }

    /// Count the time since the last mark against a part, and mark the clock again
    ///
    /// # Arguments
    ///
    /// * `part` - What the report did since the last mark, named `report:...`
    #[inline]
    fn mark(&mut self, part: &'static str) {
        #[cfg(feature = "loop-profile")]
        if let Some(at) = self.at.as_mut() {
            // the time since the last mark, against this part
            let now = Instant::now();
            self.parts.push((part, now.saturating_duration_since(*at)));
            *at = now;
        }
        #[cfg(not(feature = "loop-profile"))]
        let _ = part;
    }
}

/// What became of a shard's replication report at the end of a round
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReportSent {
    /// Nothing in it moved since the last one the control thread took, so nothing was sent
    Unchanged,
    /// The control thread took it, and it is the last one sent
    Sent,
    /// The control thread did not take it, so the last one sent is still the one before it
    NotTaken(NotTaken),
}

/// Send a shard's replication report when anything in it moved since the last one sent
///
/// The report is held against the last one the control thread took, and only one it took becomes
/// that: a report its full channel refused leaves the one before it standing, so the next round
/// finds this one moved and sends it again, where it used to be held as sent and not sent again
/// until something in it moved
/// ([Resolved #489](../../../../docs/src/appendix/resolved/full-control-channel-read-as-sent.md)).
///
/// # Arguments
///
/// * `control` - The control thread's request channel
/// * `last` - The report the control thread last took
/// * `report` - This round's report
/// * `parts` - Where the compare and the send are timed
fn send_report(
    control: &kanal::Sender<ControlRequest>,
    last: &mut Option<Arc<ShardReplication>>,
    report: ShardReplication,
    parts: &mut ReportParts,
) -> ReportSent {
    // held against the last one taken, never against one only offered
    let unchanged = last.as_deref() == Some(&report);
    parts.mark("report:compare");
    let sent = if unchanged {
        ReportSent::Unchanged
    } else {
        // shared with the control thread rather than copied for it
        let report = Arc::new(report);
        // only a report the control thread took becomes the last one sent
        match offer(control, ControlRequest::Replication(Arc::clone(&report))) {
            Ok(()) => {
                *last = Some(report);
                ReportSent::Sent
            }
            Err(why) => ReportSent::NotTaken(why),
        }
    };
    parts.mark("report:send");
    sent
}

/// Purge a copy's log through the boundary a repair or restore installed it at
///
/// The install replaced what the copy holds outside the log, so the entries below the
/// boundary are no longer its history: a member fed from them would get none of what the
/// install put there. Purged, the log sends such a member a snapshot instead
/// ([Resolved #168](../../../../docs/src/appendix/resolved/restored-rows-outside-the-log.md)).
///
/// # Arguments
///
/// * `group` - The group
/// * `raft` - Its handle, if it is up
/// * `boundary` - The install's boundary
pub(super) fn purge_installed<D: ShoalDatabase>(
    group: GroupId,
    raft: Option<Raft<DataConfig, GroupMachine<D>>>,
    boundary: u64,
) {
    let Some(raft) = raft else {
        return;
    };
    glommio::spawn_local(async move {
        // openraft purges up to the snapshot the install left it, which is at the boundary
        match raft.trigger().purge_log(boundary).await {
            Ok(()) => event!(Level::INFO, msg = "purged the log below an install", group = %group, boundary),
            Err(error) => event!(Level::WARN, msg = "the log below an install could not be purged", group = %group, boundary, %error),
        }
    })
    .detach();
}

/// How long a stalling copy that leads waits for its lead to move before its core stops
///
/// The group's writes commit and wait on a machine that applies nothing meanwhile, so it is
/// short; an election after the core stops is the fallback
/// ([Resolved #167](../../../../docs/src/appendix/resolved/stalled-leader-handoff.md)).
const STALL_HANDOFF_WAIT: Duration = Duration::from_secs(3);

/// How long the sweep waits for a group's core to answer whether it runs
///
/// A running core answers in microseconds and a dead one at once; the bound is for a core
/// that is busy, which is asked again on the next sweep rather than waited on by the loop.
const CORE_PROBE_TIMEOUT: Duration = Duration::from_millis(200);

/// How often a shard probes its groups' cores at most: the probe's own promise, a message a group
/// every second or so, which an applied batch's sweep had made one after every batch (item 352)
const CORE_PROBE_EVERY: Duration = Duration::from_secs(1);

/// One group this shard hosts
pub(super) struct Group<D: ShoalDatabase> {
    /// What the map says the group is
    pub(super) spec: GroupSpec,
    /// The table it serves, in the schema's naming
    pub(super) table: D::TableNames,
    /// That table's name as the schema spells it, made once for every report to copy
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    pub(super) table_name: String,
    /// What its tablets held in its table's archives at its last report, and the version of the
    /// table's counters it was summed at, so a report sums them again only once they changed (O199)
    pub(super) usage_cache: std::cell::Cell<Option<(UsageVersion, GroupUsage)>>,
    /// Its handle, once the task that builds it has posted it
    pub(super) raft: Option<Raft<DataConfig, GroupMachine<D>>>,
    /// What the loop and the group's state machine share
    pub(super) state: Rc<RefCell<MachineState>>,
    /// Its log store
    pub(super) store: GroupStore,
    /// Bytes proposed through this shard for it and not yet answered
    pub(super) pending_bytes: usize,
    /// The gate its writes pass into openraft through on this shard, local and hopped alike
    /// ([Resolved #129](../../../../docs/src/appendix/resolved/overload-sheds.md))
    pub(super) gate: ProposalGate,
    /// Writes that arrived while the handle was still being built, proposed once it is
    ///
    /// A map install rebuilds a group's handle on a task of its own, and a write in the gap
    /// between the install and the handle is a write to a group that exists and is not up yet;
    /// it waits here rather than being refused, and is refused only if the build fails.
    pub(super) waiting: Vec<(QueryMetadata, D::TableNames, u64, Vec<u8>)>,
    /// The newest snapshot file cut for it, held for transfers
    /// ([F43](../../../../docs/src/features/node-recovery.md))
    pub(super) snapshot: Option<Rc<BuiltSnapshot>>,
    /// Older files a transfer still holds, deleted once it lets go
    pub(super) retired: Vec<Rc<BuiltSnapshot>>,
    /// Whether a cut is in flight
    pub(super) snapshot_building: bool,
    /// Transfers waiting for the cut in flight
    pub(super) snapshot_waiting: Vec<oneshot::Sender<Result<Rc<BuiltSnapshot>, String>>>,
    /// When this copy's handle came up, for the grace an empty volatile copy grants votes under
    /// ([Resolved #109](../../../../docs/src/appendix/resolved/volatile-majority-loss.md))
    pub(super) up_since: Option<Instant>,
    /// Whether this shard held this volatile group's log before, in a run that is over
    ///
    /// Read from the `volatile/` markers under the shard's WAL directory at start and written
    /// there the first time the group comes up. An empty volatile copy that held the group
    /// before is empty because its memory went, not because the group is new, and is judged
    /// so when it is asked for a vote and when it would initialize the group
    /// ([Resolved #109](../../../../docs/src/appendix/resolved/volatile-majority-loss.md)).
    pub(super) held_before: bool,
    /// Why this copy's `RaftCore` is gone, if the sweep found it so
    ///
    /// A core that panicked leaves its handle answering nothing and its metrics as they were;
    /// the sweep asks each handle a question only a running core answers and keeps the
    /// answer here, so the report says the copy is down rather than what it last was
    /// ([Resolved #109](../../../../docs/src/appendix/resolved/volatile-majority-loss.md)).
    pub(super) core_dead: Option<String>,
    /// Whether this copy's start ended without a handle because its replay stalled
    ///
    /// Set once the task building the handle has given up, so a repair that restarts the group
    /// never races a start still in flight over the same store
    /// ([Resolved #160](../../../../docs/src/appendix/resolved/unreadable-partition-stalls-one-copy.md)).
    pub(super) start_failed: bool,
    /// The boundary of a repair or restore install whose log below it is still to be purged
    ///
    /// Such an install replaces the copy's rows outside the log, so the log below the
    /// boundary no longer says what the copy holds, and a member fed from it would be missing
    /// what the install put there ([Resolved #168](../../../../docs/src/appendix/resolved/restored-rows-outside-the-log.md)).
    pub(super) purge_through: Option<u64>,
    /// The boundary of the last repair or restore file this copy installed, or zero
    ///
    /// A cut below it was taken of the rows the install replaced, and is never a source: one in
    /// flight when the install landed is dropped rather than handed to its waiters
    /// ([Resolved #168](../../../../docs/src/appendix/resolved/restored-rows-outside-the-log.md)).
    pub(super) installed_at: u64,
    /// How many installs this copy has begun, a snapshot's, a repair's or a restore's
    ///
    /// A page of a walk read while one began may have met the install's files, so a page whose
    /// count moved while it read is refused rather than handed out
    /// ([F87](../../../../docs/src/features/tablet-walk.md)). A cell, since an install begins
    /// through a shared borrow of the group.
    pub(super) installs: std::cell::Cell<u64>,
}

/// The directory under a shard's WAL where every volatile group it ever held is marked
const VOLATILE_DIR: &str = "volatile";

/// Every volatile group this shard has held before, by the markers under its WAL directory
///
/// # Arguments
///
/// * `wal_dir` - The shard's WAL directory
fn scan_held_volatile(wal_dir: &Path) -> HashSet<GroupId> {
    let mut held = HashSet::new();
    // every marker is named by its group; anything else in the directory is not one
    if let Ok(entries) = std::fs::read_dir(wal_dir.join(VOLATILE_DIR)) {
        for entry in entries.flatten() {
            if let Some(group) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u64>().ok())
            {
                held.insert(GroupId(group));
            }
        }
    }
    held
}

/// Mark that this shard holds a volatile group, so a restart knows an empty copy lost its log
///
/// # Arguments
///
/// * `wal_dir` - The shard's WAL directory
/// * `group` - The group
async fn mark_held_volatile(wal_dir: &Path, group: GroupId) -> std::io::Result<()> {
    let dir = wal_dir.join(VOLATILE_DIR);
    std::fs::create_dir_all(&dir)?;
    // an empty file named by the group, written the way every marker under the WAL is
    crate::server::wal::write_atomic(&dir, &group.0.to_string(), Vec::new()).await
}

/// The directory under a shard's WAL where a durable copy whose log was lost keeps its floor
const FLOOR_DIR: &str = "floor";

/// What a durable copy whose log was lost remembers of it, until it is fed past it again
///
/// A voter's log is part of every quorum it acknowledged in, so an emptied voter that grants
/// its vote to a candidate lacking what it held can elect a leader missing committed entries,
/// which is how [#109](../../../../docs/src/appendix/resolved/volatile-majority-loss.md) lost
/// them on a volatile group. The floor is the last log id the copy knew of; until its own log
/// reaches it again the copy grants only to a candidate at or past it. The vote is the last one
/// it granted, so it never votes twice in a term
/// ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md)).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct VoteFloor {
    /// The last log id the copy knew of when its log was lost
    pub(super) floor: WalLogId,
    /// The last vote the copy granted, if it knew one
    pub(super) vote: Option<Vote>,
}

/// Every floor a durable copy on this shard is held to, by the markers under its WAL directory
///
/// # Arguments
///
/// * `wal_dir` - The shard's WAL directory
fn scan_floors(wal_dir: &Path) -> HashMap<GroupId, VoteFloor> {
    let mut floors = HashMap::new();
    // every marker is named by its group and holds its floor; anything else is not one
    if let Ok(entries) = std::fs::read_dir(wal_dir.join(FLOOR_DIR)) {
        for entry in entries.flatten() {
            let Some(group) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u64>().ok())
            else {
                continue;
            };
            // a marker that cannot be read is said by name; the copy then votes unguarded
            match std::fs::read(entry.path())
                .map_err(|error| error.to_string())
                .and_then(|bytes| {
                    serde_json::from_slice::<VoteFloor>(&bytes).map_err(|error| error.to_string())
                }) {
                Ok(floor) => {
                    floors.insert(GroupId(group), floor);
                }
                Err(error) => {
                    event!(Level::ERROR, msg = "a copy's vote floor could not be read", group = %GroupId(group), error);
                }
            }
        }
    }
    floors
}

/// Write a durable copy's floor, synced, before its log is forgotten
///
/// # Arguments
///
/// * `wal_dir` - The shard's WAL directory
/// * `group` - The group
/// * `floor` - The floor
async fn write_floor(wal_dir: &Path, group: GroupId, floor: &VoteFloor) -> std::io::Result<()> {
    let dir = wal_dir.join(FLOOR_DIR);
    std::fs::create_dir_all(&dir)?;
    // the floor as json, written the way every marker under the WAL is
    let bytes = serde_json::to_vec(floor).map_err(std::io::Error::other)?;
    crate::server::wal::write_atomic(&dir, &group.0.to_string(), bytes).await
}

/// Remove a copy's floor once it has been fed past it
///
/// # Arguments
///
/// * `wal_dir` - The shard's WAL directory
/// * `group` - The group
fn remove_floor(wal_dir: &Path, group: GroupId) -> std::io::Result<()> {
    match std::fs::remove_file(wal_dir.join(FLOOR_DIR).join(group.0.to_string())) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Whether a durable copy held to a floor grants a vote to the candidate asking
///
/// A copy under no floor, or one whose own log reached its floor again, judges the candidate
/// the way openraft does. One still below it grants only to a candidate whose last log id is at
/// or past the floor, compared as openraft compares log ids: such a candidate holds at least
/// what this copy held, so electing it loses nothing this copy acknowledged. There is no grace:
/// what a durable copy acknowledged may be held nowhere else, so its group waits rather than
/// lose it ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md)).
///
/// # Arguments
///
/// * `floor` - The floor this copy is held to, if any
/// * `own_last_index` - The last log index this copy holds, if any
/// * `candidate_last` - The candidate's last log id, if any
#[must_use]
pub(super) fn grants_above_floor(
    floor: Option<&WalLogId>,
    own_last_index: Option<u64>,
    candidate_last: Option<&WalLogId>,
) -> bool {
    // no floor, or a log fed past it again
    let Some(floor) = floor else {
        return true;
    };
    if own_last_index.is_some_and(|index| index >= floor.index) {
        return true;
    }
    // below it: only a candidate holding at least what this copy held
    candidate_last.is_some_and(|candidate| candidate >= floor)
}

/// Whether this node's copy of a group may take the group's lead now
///
/// Not while the node is under the append reserve
/// ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md)) or its
/// links are judged slow
/// ([Resolved #182](../../../../docs/src/appendix/resolved/slow-link-leadership.md)), and not while
/// the copy is still applying more than `BALANCE_LAG` of what it was told committed: a member
/// restarted behind is matched in a second or two and may have tens of thousands of entries left to
/// apply, and every write to a group it led would wait behind them ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md)).
///
/// # Arguments
///
/// * `disk_low` - Whether the node is under the append reserve
/// * `links_impaired` - Whether the node's links are judged slow
/// * `applied` - The last index the copy applied
/// * `committed` - The last index the copy was told is committed
#[must_use]
pub(super) fn may_lead(disk_low: bool, links_impaired: bool, applied: u64, committed: u64) -> bool {
    // a node with no room to append, or links too slow to lead over
    if disk_low || links_impaired {
        return false;
    }
    // and a copy within the lag of what it was told committed
    committed <= applied.saturating_add(BALANCE_LAG)
}

/// Whether a handback goes ahead on what its ask of `MayLead` came to
///
/// The primary's own answer decides, and a refusal, which is what a member on an older build that
/// does not know the question gives, goes ahead. An ask never sent, or not answered within
/// `MAY_LEAD_TIMEOUT`, is a no: a member too busy to answer, or one its link cannot reach, is
/// no member to hand a lead to ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md)).
///
/// # Arguments
///
/// * `asked` - What the ask came to
#[must_use]
pub(super) fn takes_lead(asked: &Result<bool, RpcFailure>) -> bool {
    match asked {
        // the primary's own answer
        Ok(may) => *may,
        // a refusal: an older build that does not know the question
        Err(RpcFailure::Remote(_)) => true,
        // no answer at all
        Err(RpcFailure::NotSent(_) | RpcFailure::Unreachable(_)) => false,
    }
}

/// Forget a durable copy's log, holding it to a floor on its vote until it is fed past it
///
/// The floor is written, synced, before the log is forgotten, and the copy's last vote is
/// staged again after it, so no crash between the steps leaves a copy that lost its log and
/// votes unguarded, or one that can vote twice in a term
/// ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md)).
///
/// # Arguments
///
/// * `replication` - The shard's replication state
/// * `group` - The group
/// * `checkpoint` - The copy's checkpoint, if it has one
async fn forget_durable_log<D: ShoalDatabase>(
    replication: &mut Replication<D>,
    group: GroupId,
    checkpoint: Option<&WalLogId>,
) -> Result<(), ServerError> {
    // the last log id the copy knew of: its log's, its checkpoint's, or a floor it had already
    let mut floor = std::cmp::max(replication.wal.last_log_id_of(group), checkpoint.cloned());
    let held = replication.floors.get(&group).cloned();
    if let Some(held) = &held {
        floor = std::cmp::max(floor, Some(held.floor.clone()));
    }
    // the vote the log holds is the newest; a floor's is from a loss before it
    let vote = replication
        .wal
        .vote_of(group)
        .or_else(|| held.and_then(|held| held.vote));
    if let Some(floor) = floor {
        let marker = VoteFloor { floor, vote: vote.clone() };
        write_floor(&replication.wal_dir, group, &marker)
            .await
            .map_err(ServerError::IO)?;
        event!(Level::WARN, msg = "a copy's log is forgotten; it grants no vote below its floor until it is fed past it", group = %group, floor = %marker.floor, vote = ?marker.vote);
        replication.floors.insert(group, marker);
    }
    replication.integrity.log_lost += 1;
    replication.volatile.forget(group);
    replication
        .wal
        .forget(group)
        .map_err(|error| ServerError::GlommioGeneric(format!("the log of group {group} could not be forgotten: {error}")))?;
    // the vote survives the log, so the copy keeps the term it voted in
    if let Some(vote) = &vote {
        replication
            .wal
            .restore_vote(group, vote)
            .map_err(|error| ServerError::GlommioGeneric(format!("the vote of group {group} could not be kept: {error}")))?;
    }
    Ok(())
}

/// Whether an empty volatile copy grants a vote to the candidate asking
///
/// A volatile group's log lives in memory, so a member that restarts comes back with none, and
/// with no vote. Whatever it acknowledged before is gone, and so is the one thing Raft's safety
/// rests on: that every majority which committed an entry holds it, so a candidate missing it
/// cannot gather a majority of votes. A copy that forgot what it acknowledged would vote for
/// such a candidate. That is how a leader that committed rows with one follower, restarted and
/// asked by the other follower, which had missed them, elected it and lost the rows, and how
/// the follower that kept them met the new leader's entries under its committed index and
/// tripped openraft's `has_log_id`
/// ([Resolved #142](../../../../docs/src/appendix/resolved/volatile-amnesiac-vote.md)).
///
/// So a copy that is empty since its start and held the group before counts as down: for the
/// grace it grants nothing, and the members that kept their memory elect among themselves,
/// which a majority of them can do alone. Only after the grace does it grant, and then first
/// to a candidate with a real log - the survivor of a group most of whose members lost their
/// memory ([Resolved #109](../../../../docs/src/appendix/resolved/volatile-majority-loss.md)) -
/// and to a candidate as empty as itself only after half a grace more, when nobody with a log
/// has asked: the whole group lost its memory, and the ephemeral contract - a majority's memory
/// lost is the data lost - is honoured explicitly.
///
/// A copy that never held the group has lost nothing, so it grants as openraft would: a fresh
/// group's copies elect at once. A copy fed a log again judges as openraft does too: what it
/// holds came from a leader.
///
/// # Arguments
///
/// * `volatile` - Whether the group's log is in memory
/// * `restarted` - Whether this shard held the group before, so a memory log it had is gone
/// * `own_last_index` - The last log index this copy holds, if any
/// * `candidate_last_index` - The last log index the candidate holds, if any
/// * `up_for` - How long this copy's handle has been up
/// * `grace` - How long an empty copy counts as down, two election timeouts
#[must_use]
pub(super) fn grants_to_empty_candidate(
    volatile: bool,
    restarted: bool,
    own_last_index: Option<u64>,
    candidate_last_index: Option<u64>,
    up_for: Duration,
    grace: Duration,
) -> bool {
    // a durable copy, a copy on a node that never lost anything, or one that holds a log,
    // judges the candidate the way openraft does
    if !volatile || !restarted || own_last_index.is_some_and(|index| index > 0) {
        return true;
    }
    // for the grace a copy that forgot what it acknowledged is as good as down
    if up_for < grace {
        return false;
    }
    // then a candidate with a real log is the survivor, and gets the vote
    if candidate_last_index.is_some_and(|index| index > 0) {
        return true;
    }
    // two empties: not until half a grace more says nobody with a log is coming
    up_for >= grace + grace / 2
}

/// An apply batch stopped on a partition read
pub(super) struct ParkedApply {
    /// The group the batch belongs to
    pub(super) group: GroupId,
    /// The batch, the command that parked it at the front
    entries: VecDeque<EntryResponder<DataConfig>>,
    /// Fired once the batch is through, or with why it was let go unapplied
    done: oneshot::Sender<Result<(), String>>,
}

impl ParkedApply {
    /// Let the batch go unapplied, saying why: its responders fail and the copy's apply with them,
    /// which ends its core, and the refusals that meet the stopped core name the reason (item 288)
    ///
    /// # Arguments
    ///
    /// * `why` - Why it was let go
    fn let_go(self, why: String) {
        // the entries' responders drop with the batch, and the apply hears why
        let _ = self.done.send(Err(why));
    }
}

/// What proposals have come to on this shard, for the report
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct ProposalStats {
    /// Proposals answered unknown
    pub(super) unknown: u64,
    /// Proposals refused
    pub(super) rejected: u64,
}

/// Everything the replication half of a shard owns
pub(super) struct Replication<D: ShoalDatabase> {
    /// The shard's WAL, which every persistent group's log lives in
    pub(super) wal: ShardWal,
    /// The volatile logs, which every ephemeral group's log lives in
    pub(super) volatile: MemoryWal,
    /// The network the groups' RPCs go over
    pub(super) network: ShardNetwork,
    /// Every group, by identity
    pub(super) groups: BTreeMap<GroupId, Group<D>>,
    /// Which group serves which tablet of which table
    pub(super) tablets: HashMap<(TableId, u16), GroupId>,
    /// Apply batches stopped on a partition read, by the table and partition they wait on
    pub(super) parked: HashMap<(D::TableNames, u64), Vec<ParkedApply>>,
    /// The checkpoint file and its retry sidecar as the last write captured them, or the open
    /// read them
    ///
    /// Shared with a write's task, which captures them a group at a time and puts them here once
    /// its capture is whole, before it writes them (O159); never borrowed across an await.
    pub(super) kept: Rc<RefCell<KeptCheckpoint>>,
    /// Which write of the checkpoint file is the latest
    pub(super) checkpoint_version: u64,
    /// Whether a checkpoint write is in flight
    pub(super) checkpoint_writing: bool,
    /// Whether the checkpoint moved while a write was in flight
    pub(super) checkpoint_dirty: bool,
    /// The tables still compacting each handed segment
    pub(super) compacting: HashMap<u64, HashSet<D::TableNames>>,
    /// The segments each table is done with whose checkpoints wait for an earlier one's merge
    ///
    /// A table's checkpoints move in segment order: one moved past a segment its compactor
    /// has not merged names frames its archives do not hold
    /// ([Resolved #260](../../../../docs/src/appendix/resolved/checkpoint-in-segment-order.md)).
    pub(super) done_with: HashMap<D::TableNames, BTreeSet<u64>>,
    /// What proposals have come to
    pub(super) stats: ProposalStats,
    /// The rows and bytes each group's copy on this shard has applied since the shard started
    ///
    /// Kept apart from the group's slot so a slot rebuilt for a new map keeps counting, and
    /// dropped with a group the map no longer names
    /// ([F52](../../../../docs/src/features/cluster-stats.md))
    pub(super) writes: HashMap<GroupId, WriteCounters>,
    /// What snapshots have done ([F43](../../../../docs/src/features/node-recovery.md))
    pub(super) snapshots: SnapshotStats,
    /// What the loop found of its storage's integrity: the counters the archive maps do not
    /// keep ([F44](../../../../docs/src/features/repair.md))
    pub(super) integrity: IntegrityStats,
    /// The snapshots being received, one partial per group at most
    pub(super) installs: super::snapshots::Installs,
    /// The installs in progress, one per group at most
    pub(super) active_installs: HashMap<GroupId, super::snapshots::ActiveInstall>,
    /// The received snapshots verified at open and not yet installed, by group
    pub(super) pending_installs: HashMap<GroupId, (PathBuf, SnapshotManifest)>,
    /// How many committed write replies to drop before answering clients again, for the fixture
    pub(super) drop_replies: u64,
    /// Whether sealed segments are held back from the compactors, for the fixture
    pub(super) hold_handoffs: bool,
    /// The sealed segment being handed to the compactors, its frames found a step at a time, if one is
    /// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step))
    pub(super) handoff: Option<super::handoff::Handoff<D::TableNames>>,
    /// Whether a step of the hand-off waits in the loop's second inbox, so no second is queued beside it
    pub(super) handoff_queued: bool,
    /// How many index entries a step of a hand-off may visit: [`super::idle::HANDOFF_STEP`] but in a
    /// test that asks for fewer
    pub(super) handoff_step: usize,
    /// How the shard handed its sealed segments, and the longest that held its loop
    pub(super) handoffs: crate::server::replication::report::Handoffs,
    /// How many rebuilds of the groups there have been
    pub(super) epoch: u64,
    /// Deadline ticks since the last segment sweep
    pub(super) ticks: u32,
    /// Whether this shard's groups have stopped standing for election because it can reach
    /// nobody over the replication lane
    /// ([Resolved #106](../../../../docs/src/appendix/resolved/isolated-member-term-inflation.md))
    pub(super) isolated: bool,
    /// The volatile groups this shard held in a run that is over, from the markers on disk
    ///
    /// Read once, when the shard starts, and never again in the run: a marker this run wrote
    /// is about the next run, and a group rebuilt within this run has not lost its memory
    /// ([Resolved #109](../../../../docs/src/appendix/resolved/volatile-majority-loss.md))
    pub(super) held_volatile: HashSet<GroupId>,
    /// The last report the control thread was sent, so an unchanged one is not sent again
    ///
    /// Shared with the control thread, which keeps the same report, so a send copies none of it
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
    pub(super) last_report: Option<Arc<ShardReplication>>,
    /// A tick's report being built a step at a time on the loop's second inbox, if one is
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    pub(super) building: Option<ReportBuild>,
    /// Whether the groups are being stopped
    pub(super) stopping: bool,
    /// When this shard began leading each group it leads, for the settle before it hands one
    /// back to its placement primary ([O63](../../../../docs/src/appendix/optimizations.md#o63-leadership-never-returns-to-a-groups-placement-primary))
    pub(super) led_since: HashMap<GroupId, Instant>,
    /// When this shard last looked for a group to hand back
    pub(super) last_balance: Instant,
    /// When this shard may next try to hand each group back: `BALANCE_RETRY` after a handback,
    /// so a transfer that did not take is not tried again, with the leader change each try costs,
    /// for a minute, and `MAY_LEAD_RETRY` after its primary said it may not lead or did not
    /// answer, which the ask's task sets
    /// ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md))
    pub(super) handed_back: Rc<RefCell<HashMap<GroupId, Instant>>>,
    /// The free bytes of this node's storage and the reserve they are under, while they are
    ///
    /// Below `replication.append_reserve` the shard leads nothing: a write it would append as
    /// a leader is refused, its leads are handed on and none is taken back, and it goes on
    /// following and serving reads ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md)).
    pub(super) disk_low: Option<(u64, u64)>,
    /// When the free bytes were last read
    pub(super) disk_checked: Option<Instant>,
    /// When the leads were last handed on for want of space
    pub(super) disk_handoff: Option<Instant>,
    /// Whether this shard's groups stand for election: not while it is isolated or under the
    /// append reserve
    pub(super) stands: bool,
    /// Whether this node's links are judged slow, which hands its leads on as a low disk does
    /// ([Resolved #182](../../../../docs/src/appendix/resolved/slow-link-leadership.md))
    pub(super) links_impaired: bool,
    /// Whether a segment sweep is wanted before the next message
    pub(super) sweep_due: bool,
    /// How often this shard probed its groups' cores, and what that held its loop for (item 352)
    pub(super) core_probes: crate::server::replication::report::CoreProbes,
    /// Whether a probe of the groups' cores is wanted before the next message: set on the tick, at
    /// most once [`CORE_PROBE_EVERY`], never by an applied batch (item 352)
    pub(super) probe_due: bool,
    /// Whether a probe's task is still asking, so no second one starts beside it
    pub(super) probe_in_flight: bool,
    /// When the last probe started
    pub(super) last_probe: Option<Instant>,
    /// The sealed segment the sweep last found unresolved, the group it waits on, since when,
    /// and when that was last said: a checkpoint held for a minute by one group is otherwise
    /// silent (item 142)
    pub(super) unresolved: Option<(u64, GroupId, Instant, Instant)>,
    /// The shard's WAL directory, where quarantine markers live
    pub(super) wal_dir: PathBuf,
    /// The quarantines found at open, applied to their groups as they are built
    pub(super) quarantines: HashMap<GroupId, crate::server::control::repair::Quarantine>,
    /// The group repairs this shard is driving right now, by operation and group
    pub(super) driving: HashSet<(Uuid, GroupId)>,
    /// The phase each driver here committed last, which the map may be behind on
    pub(super) driven: HashMap<(Uuid, GroupId), crate::server::control::repair::RepairPhase>,
    /// When each group this shard leads is next due a scheduled scrub
    pub(super) next_scrub: HashMap<GroupId, Instant>,
    /// When each group this shard leads may next ask for the repair of a stalled member
    /// ([Resolved #160](../../../../docs/src/appendix/resolved/unreadable-partition-stalls-one-copy.md))
    pub(super) next_stall_repair: HashMap<GroupId, Instant>,
    /// The group whose stalled member's repair this shard asked for and has had no answer on
    ///
    /// One at a time, so the next is written at the version the one before it moved to
    /// ([Resolved #469](../../../../docs/src/appendix/resolved/stalled-copies-asked-in-turn.md)).
    pub(super) stall_repair_asking: Option<GroupId>,
    /// The least map version this shard's next ask for a stalled member's repair may be written
    /// against: the version its last answer said the cluster had reached, so no ask is written
    /// where it is sure to be refused stale
    pub(super) stall_repair_floor: u64,
    /// The digest task of each group's newest scrub still reading its cut, with its operation
    /// and index, so a newer scrub of the group cancels it
    /// ([Resolved #164](../../../../docs/src/appendix/resolved/replayed-scrub-cuts.md))
    pub(super) digest_tasks: HashMap<GroupId, (Uuid, u64, glommio::Task<()>)>,
    /// The group moves this shard is driving right now, by operation and group
    /// ([F45](../../../../docs/src/features/replica-migration.md))
    pub(super) driving_moves: HashSet<(Uuid, GroupId)>,
    /// The progress each move driver here committed last, which the map may be behind on
    pub(super) driven_moves: HashMap<(Uuid, GroupId), crate::server::control::migrate::GroupMove>,
    /// The copies this shard retired under a move, kept for the grace, by group
    pub(super) retired: HashMap<GroupId, super::migrate::RetiredCopy>,
    /// The groups the map stopped naming here whose handles are still shutting down
    ///
    /// Their logs are forgotten once they have, and a copy the map names again meanwhile waits
    /// for that ([Resolved #175](../../../../docs/src/appendix/resolved/stopped-group-log.md)).
    pub(super) stopping_groups: HashSet<GroupId>,
    /// The copies whose log could not be read, forgotten and built empty once this run
    ///
    /// A learner since [Resolved #175](../../../../docs/src/appendix/resolved/stopped-group-log.md),
    /// and a durable voter under a floor on its vote since
    /// [Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md).
    pub(super) reset_copies: HashSet<GroupId>,
    /// The floors the durable copies whose log was lost are held to, by group
    ///
    /// Read from the markers under the WAL when the shard starts, added to when a log is
    /// forgotten, and cleared once a copy has applied past its floor
    /// ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md)).
    pub(super) floors: HashMap<GroupId, VoteFloor>,
    /// The group backups this shard is driving right now, by operation and group
    /// ([F49](../../../../docs/src/features/backup-and-recovery.md))
    pub(super) driving_backups: HashSet<(Uuid, GroupId)>,
    /// The phase each backup driver here committed last, which the map may be behind on
    pub(super) driven_backups:
        HashMap<(Uuid, GroupId), crate::server::control::backup::BackupPhase>,
    /// The tries each group's archive here met a refusal for now, and when it is driven again
    /// (item 322)
    pub(super) backup_retries: HashMap<(Uuid, GroupId), (u32, Instant)>,
    /// The group restores this shard is driving right now, by operation and group
    pub(super) driving_restores: HashSet<(Uuid, GroupId)>,
    /// The archives of objects this shard is putting again right now, by operation and name
    /// ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md))
    pub(super) driving_archives: HashSet<(Uuid, String)>,
    /// How each archive's last driver here ended, which the map may be behind on
    /// ([Resolved #261](../../../../docs/src/appendix/resolved/archive-driven-once.md))
    pub(super) driven_archives: HashMap<(Uuid, String), super::restore::DrivenArchive>,
    /// How each restore driver here left its group, which the map may be behind on
    pub(super) driven_restores: HashMap<(Uuid, GroupId), super::restore::DrivenRestore>,
}

impl<D: ShoalDatabase> Shard<D>
where
    [<<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as rkyv::Archive>::Archived]:
        rkyv::DeserializeUnsized<
            [<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds],
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// This node's identity, on a cluster node
    pub(super) fn node_id(&self) -> NodeId {
        self.local
            .as_ref()
            .map_or(NodeId::default(), |local| local.borrow().node)
    }

    /// Open the WAL and build the network, on a cluster node, then the groups the map names
    ///
    /// # Arguments
    ///
    /// * `network` - The replication network the peer listener built
    pub(super) async fn open_replication(
        &mut self,
        network: ShardNetwork,
    ) -> Result<(), ServerError> {
        let Some(setup) = self.peer_setup.clone() else {
            return Ok(());
        };
        let Some(cluster) = self.conf.cluster.clone() else {
            return Ok(());
        };
        // the WAL under the latency sensitive path, per shard
        let dir = self
            .conf
            .storage
            .default
            .filesystem
            .latency_sensitive
            .path
            .join(crate::server::wal::WAL_DIR)
            .join(&self.info.name);
        let wal = ShardWal::open(
            &dir,
            cluster.replication.segment_bytes(),
            cluster.replication.log_cache_bytes,
        )
        .await
        .map_err(ServerError::IO)?;
        // the group commit delay this node is configured with, none by default
        wal.set_commit_delay(cluster.replication.wal_commit_delay.duration());
        // how its segments are written and synced, buffered unless named; a shared flush refused
        // by name on a filesystem that may not overwrite in place (F138)
        wal.set_mode(cluster.replication.wal_mode)
            .map_err(ServerError::IO)?;
        // every batch it writes and syncs counted as Standard I/O on its device, in this shard's slot,
        // so a scan's Bulk reads of the device give way to it, unless the node answers no scans (F175)
        if let Some(pace) = self.scans.paces.as_ref().and_then(|paces| paces.of(&dir)) {
            wal.set_pace(pace, self.shard_id);
        }
        // a sealed segment is the loop's to judge, so the writer tells it
        let sealed_tx = self.shard_local_tx.clone_sync();
        wal.on_sealed(Rc::new(move |generation| {
            let _ = sealed_tx.try_send(ServerMsg::WalSealed { generation });
        }));
        let checkpoint = Checkpoint::read(&dir).await.map_err(ServerError::IO)?;
        // the retry tables as of that checkpoint, from whichever sidecar file describes it
        // ([Resolved #115](../../../../docs/src/appendix/resolved/retry-sidecar-crash-window.md))
        let retries = Retries::recover(&dir, &checkpoint)
            .await
            .map_err(ServerError::IO)?;
        // where received snapshots are assembled, bounded in bytes on disk and in the queue
        let installs = super::snapshots::Installs::new(&dir, cluster.replication.install_bytes);
        let _ = setup;
        // a received snapshot whose marker survived a crash is installed again when its group
        // is built, or cleaned up if the checkpoint passed it meanwhile
        // ([F43](../../../../docs/src/features/node-recovery.md))
        let pending_installs = super::snapshots::scan_pending(&installs, &checkpoint).await;
        // a quarantine decided before a restart holds through it
        // ([F44](../../../../docs/src/features/repair.md))
        let quarantines = super::repair::scan_quarantine(&dir);
        // a copy retired before a restart stays retired until its files are reclaimed
        // ([F45](../../../../docs/src/features/replica-migration.md))
        let retired = super::migrate::scan_retired(&dir);
        let _ = setup;
        self.replication = Some(Replication {
            wal,
            volatile: MemoryWal::new(),
            network,
            groups: BTreeMap::new(),
            tablets: HashMap::new(),
            parked: HashMap::new(),
            kept: Rc::new(RefCell::new(KeptCheckpoint {
                checkpoint: Rc::new(checkpoint),
                retries: Rc::new(retries),
            })),
            checkpoint_version: 0,
            checkpoint_writing: false,
            checkpoint_dirty: false,
            compacting: HashMap::new(),
            done_with: HashMap::new(),
            stats: ProposalStats::default(),
            snapshots: SnapshotStats::default(),
            integrity: IntegrityStats::default(),
            installs,
            active_installs: HashMap::new(),
            pending_installs,
            drop_replies: 0,
            hold_handoffs: false,
            handoff: None,
            handoff_queued: false,
            handoff_step: super::idle::HANDOFF_STEP,
            handoffs: crate::server::replication::report::Handoffs::default(),
            epoch: 0,
            ticks: 0,
            isolated: false,
            held_volatile: scan_held_volatile(&dir),
            last_report: None,
            building: None,
            writes: HashMap::new(),
            stopping: false,
            led_since: HashMap::new(),
            last_balance: Instant::now(),
            handed_back: Rc::new(RefCell::new(HashMap::new())),
            disk_low: None,
            disk_checked: None,
            disk_handoff: None,
            stands: true,
            links_impaired: false,
            sweep_due: false,
            core_probes: crate::server::replication::report::CoreProbes::default(),
            probe_due: false,
            probe_in_flight: false,
            last_probe: None,
            unresolved: None,
            wal_dir: dir.clone(),
            quarantines,
            driving: HashSet::new(),
            driven: HashMap::new(),
            next_scrub: HashMap::new(),
            next_stall_repair: HashMap::new(),
            stall_repair_asking: None,
            stall_repair_floor: 0,
            digest_tasks: HashMap::new(),
            driving_moves: HashSet::new(),
            driven_moves: HashMap::new(),
            retired,
            stopping_groups: HashSet::new(),
            reset_copies: HashSet::new(),
            floors: scan_floors(&dir),
            driving_backups: HashSet::new(),
            driven_backups: HashMap::new(),
            backup_retries: HashMap::new(),
            driving_restores: HashSet::new(),
            driving_archives: HashSet::new(),
            driven_archives: HashMap::new(),
            driven_restores: HashMap::new(),
        });
        self.rebuild_groups().await?;
        Ok(())
    }

    /// Whether a table stores rows on disk, and so logs through the WAL rather than memory
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    fn is_persistent(table: D::TableNames) -> bool {
        D::persistent_tables()
            .iter()
            .any(|name| TableId::of(name) == table.table_id())
    }

    /// Rebuild the groups from the map this shard holds
    ///
    /// A group the map still names is kept, one it no longer names is stopped, and one it
    /// newly names is built on a task of its own. Called on every installed map and once at
    /// start.
    pub(super) async fn rebuild_groups(&mut self) -> Result<(), ServerError> {
        let me = self.node_id();
        let cluster = self.conf.cluster.clone().unwrap_or_default();
        let shard_id = self.shard_id;
        let placed = self.placed;
        let tx = self.shard_local_tx.clone();
        let map = self.map.get();
        let table_map = &self.table_map;
        let hosting = self.hosting.clone();
        let Some(replication) = self.replication.as_mut() else {
            return Ok(());
        };
        if replication.stopping {
            return Ok(());
        }
        replication.epoch += 1;
        // the volatile groups this shard held in a run that is over, as read when it started
        let held_volatile = replication.held_volatile.clone();
        // the groups this executor hosts under the map, if the node is placed at all: every
        // group whose slot the hosting puts here ([F47](../../../../docs/src/features/local-rehome.md))
        let specs: Vec<GroupSpec> = if placed {
            map.replica_groups(me)
                .into_iter()
                .filter(|spec| hosting.host_of_slot(spec.mine) == shard_id)
                .collect()
        } else {
            Vec::new()
        };
        let wanted: HashSet<GroupId> = specs.iter().map(|spec| spec.id).collect();
        // the failover base the cluster agreed, or this node's own until a map carries one
        // truncation cannot happen: a failover base is seconds, not weeks
        #[allow(clippy::cast_possible_truncation)]
        let failover_ms = if map.primary_failover_ms > 0 {
            map.primary_failover_ms
        } else {
            cluster.primary_failover_after.duration().as_millis() as u64
        };
        // a hop is refused after four of the groups' heartbeats of silence at this base
        replication.network.set_failover_base(failover_ms);
        // stop what the map no longer names
        let gone: Vec<GroupId> = replication
            .groups
            .keys()
            .filter(|id| !wanted.contains(id))
            .copied()
            .collect();
        // a write waiting on a group the map dropped is answered below, once the borrow is done
        let mut orphaned = Vec::new();
        // a group a published move took from this shard is retired rather than only stopped
        // ([F45](../../../../docs/src/features/replica-migration.md))
        let mut retiring = Vec::new();
        for id in gone {
            // a group gone from this shard stops being counted here
            replication.writes.remove(&id);
            if let Some(mut group) = replication.groups.remove(&id) {
                orphaned.extend(
                    std::mem::take(&mut group.waiting)
                        .into_iter()
                        .map(|waiting| (id, waiting)),
                );
                // the member the move took is the slot that hosted the group here
                let my_addr = group.spec.me(me);
                let moved = map
                    .moves
                    .iter()
                    .find(|record| {
                        record.from == my_addr
                            && record.groups.contains_key(&id)
                            && record.is_published()
                    })
                    .map(|record| record.op);
                if let Some(op) = moved {
                    retiring.push((id, group, op));
                    continue;
                }
                event!(Level::INFO, msg = "stopping a tablet group the map no longer names", group = %id);
                // its log goes with it: the segments it is in are reclaimed as soon as no group
                // this shard hosts needs them, so a copy of the group built here again would read
                // an index into files that are gone, and a failed move's learner is built again
                // by the move asked next ([Resolved #175](../../../../docs/src/appendix/resolved/stopped-group-log.md))
                replication.stopping_groups.insert(id);
                let raft = group.raft;
                let tx = tx.clone();
                glommio::spawn_local(async move {
                    // the handle first, so nothing appends to the log once the loop forgets it
                    if let Some(raft) = raft {
                        let _ = raft.shutdown().await;
                    }
                    let _ = tx.send(ServerMsg::GroupStopped { group: id }).await;
                })
                .detach();
            }
        }
        replication.tablets.clear();
        // build what it newly names
        for spec in specs {
            // a group still shutting down here is built once its log is forgotten
            if replication.stopping_groups.contains(&spec.id) {
                event!(Level::INFO, msg = "the map names a group still stopping here; building it once it has", group = %spec.id);
                continue;
            }
            // a group whose retired copy is still here is built once the copy is reclaimed
            if replication.retired.contains_key(&spec.id) {
                event!(Level::WARN, msg = "the map names a group whose retired copy is not reclaimed yet; building it once it is", group = %spec.id);
                continue;
            }
            for tablet in &spec.tablets {
                replication.tablets.insert((spec.table, *tablet), spec.id);
            }
            if let Some(existing) = replication.groups.get_mut(&spec.id) {
                // the same identity is the same table over the same tablets; the members may
                // have moved under it, and a learner may have become a member, which the
                // raft already knows from its own log - the spec refreshes in place and the
                // handle is never rebuilt ([F45](../../../../docs/src/features/replica-migration.md))
                if existing.spec.members != spec.members || existing.spec.learner != spec.learner {
                    event!(Level::INFO, msg = "a tablet group's members moved under it", group = %spec.id, members = ?spec.members, learner = spec.learner);
                }
                existing.spec = spec;
                // its usage summed again over the tablets the spec names now (O199)
                existing.usage_cache.set(None);
                continue;
            }
            let Some(table) = D::table_of_id(spec.table) else {
                event!(Level::WARN, msg = "the map names a table this schema does not have", table = %spec.table);
                continue;
            };
            // the store: the WAL for a persistent table, memory for an ephemeral one, either
            // feeding a member batches bounded in bytes (Resolved #202)
            let store = if Self::is_persistent(table) {
                replication.wal.store(spec.id)
            } else {
                replication.volatile.store(spec.id)
            }
            .batch_bytes(cluster.replication.append_batch_bytes);
            // the checkpoint the group starts from, if its table's archives hold one, and the
            // retry table as of it, which the log above the checkpoint cannot rebuild
            let (checkpoint, membership, seed, placement) = {
                let kept = replication.kept.borrow();
                match kept.checkpoint.get(spec.id) {
                    Some(point) if store.is_volatile() => {
                        let _ = point;
                        (None, StoredMembership::default(), Vec::new(), Some(PlacementState::default()))
                    }
                    Some(point) => (
                        point.applied.clone(),
                        point.membership(),
                        kept.retries.seed_for(spec.id, point),
                        kept.retries.placement_for(spec.id, point),
                    ),
                    None => (None, StoredMembership::default(), Vec::new(), Some(PlacementState::default())),
                }
            };
            // a durable log with a hole in it lost a segment: a replay over the hole applies
            // the entries around it and not the ones in it. One wholly at or below the
            // checkpoint holds nothing the archives lack, and is purged; one above it is a
            // log this copy cannot trust, forgotten under a floor on its vote
            // ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md))
            if !store.is_volatile() {
                if let Some((from, to)) = replication.wal.hole_of(spec.id) {
                    match &checkpoint {
                        Some(point) if point.index >= to => {
                            event!(Level::WARN, msg = "a durable log has a hole below its checkpoint; purging through the checkpoint", group = %spec.id, from, to, checkpoint = point.index);
                            replication.wal.stage_purge(spec.id, point.clone()).map_err(ServerError::IO)?;
                        }
                        _ => {
                            event!(Level::ERROR, msg = "a durable log has a hole past its checkpoint; forgetting it, and its leader will feed it again", group = %spec.id, table = %table, from, to, checkpoint = checkpoint.as_ref().map(|point| point.index));
                            forget_durable_log(replication, spec.id, checkpoint.as_ref()).await?;
                        }
                    }
                }
            }
            // a durable group whose checkpoint or archives say this shard held it, with no
            // log behind them, lost its WAL: what it acknowledged is gone, and the leader
            // feeds it again rather than stopping - said here, once, by name, since the
            // leader's side of a reversion is a library log line
            // ([Resolved #99](../../../../docs/src/appendix/resolved/durable-log-reversion.md)).
            // A copy whose log this shard forgot is already held to a floor; one that lost its
            // log before this run is held to its checkpoint, which is the most it can know
            // ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md))
            if !store.is_volatile()
                && replication.wal.last_log_id_of(spec.id).is_none()
                && !replication.floors.contains_key(&spec.id)
            {
                let held = match &checkpoint {
                    Some(point) => Some(format!("checkpoint {}", point.index)),
                    None if table_map.holds_any(table, &spec.tablets) => {
                        Some("archives".to_string())
                    }
                    None => None,
                };
                if let Some(held) = held {
                    replication.integrity.log_lost += 1;
                    event!(
                        Level::ERROR,
                        msg = "a durable group has no log behind what this shard holds of it: its WAL was lost, and its leader will feed it again",
                        group = %spec.id,
                        table = %table,
                        held,
                    );
                    if let Some(point) = &checkpoint {
                        let marker = VoteFloor {
                            floor: point.clone(),
                            vote: None,
                        };
                        write_floor(&replication.wal_dir, spec.id, &marker)
                            .await
                            .map_err(ServerError::IO)?;
                        replication.floors.insert(spec.id, marker);
                    }
                }
            }
            if !seed.is_empty() {
                event!(Level::DEBUG, msg = "seeded a group's retry table from its sidecar", group = %spec.id, entries = seed.len());
            }
            let mut machine_state = MachineState::at(checkpoint, membership, seed);
            // the placement state as of the checkpoint; a sidecar that does not describe the
            // checkpoint leaves it unknown, and the copy applies nothing until it is repaired (F88)
            match placement {
                Some(placement) => machine_state.seed_placement(placement),
                // only a bucket's tables hold placement state; any other loses no more than the
                // retry entries it always lost to such a sidecar
                None if table.bucket().is_none() => {}
                None => {
                    event!(Level::ERROR, msg = "a durable group's sidecar does not describe its checkpoint, so its placement state is unknown; the copy applies nothing until a snapshot repairs it", group = %spec.id, table = %table);
                    machine_state.placement_unknown = true;
                }
            }
            // what the checkpoint says this copy had forgotten
            // ([F45](../../../../docs/src/features/replica-migration.md))
            machine_state.expired_before = replication
                .kept
                .borrow()
                .checkpoint
                .get(spec.id)
                .map_or(0, |point| point.expired_before);
            // a received snapshot past the checkpoint, which openraft installs as it builds
            // the group ([F43](../../../../docs/src/features/node-recovery.md))
            machine_state.pending_install = replication.pending_installs.remove(&spec.id);
            // a quarantine that outlived a restart
            if let Some(quarantine) = replication.quarantines.remove(&spec.id) {
                event!(Level::WARN, msg = "a copy is still quarantined from before the restart", group = %spec.id, reason = quarantine.reason.as_str());
                machine_state.quarantined = Some(quarantine);
            }
            let state = Rc::new(RefCell::new(machine_state));
            let machine = GroupMachine::new(
                spec.id,
                state.clone(),
                tx.clone(),
                replication.network.snapshot_holds(),
            );
            // a volatile group this shard held in a run that is over starts empty because
            // its memory went, which is not how a new group starts
            let held_before = store.is_volatile() && held_volatile.contains(&spec.id);
            let group = Group {
                spec: spec.clone(),
                table,
                table_name: table.to_string(),
                usage_cache: std::cell::Cell::new(None),
                raft: None,
                state,
                store: store.clone(),
                pending_bytes: 0,
                gate: ProposalGate::default(),
                waiting: Vec::new(),
                snapshot: None,
                retired: Vec::new(),
                snapshot_building: false,
                snapshot_waiting: Vec::new(),
                up_since: None,
                held_before,
                core_dead: None,
                start_failed: false,
                purge_through: None,
                installed_at: 0,
                installs: std::cell::Cell::new(0),
            };
            replication.groups.insert(spec.id, group);
            // the handle is built on a task of its own, since building it applies
            let network = GroupNetwork {
                group: spec.id,
                network: replication.network.clone(),
            };
            let config = group_config(&cluster, failover_ms, spec.id);
            spawn_group_start(
                tx.clone(),
                me,
                spec,
                config,
                network,
                store,
                machine,
                None,
                held_before,
            );
        }
        // the copies a move took from here retire, with their files, for the grace
        for (id, group, op) in retiring {
            self.retire_group(id, group, op).await?;
        }
        // the writes that waited on a group this node no longer hosts are refused by name
        for (id, (meta, table, key, _)) in orphaned {
            let outcome =
                ProposalOutcome::NotLeader(format!("group {id} left this node before it was up"));
            // truncation cannot happen: a tablet id is twelve bits
            #[allow(clippy::cast_possible_truncation)]
            let tablet = Ring::tablet_of(key) as u16;
            self.answer_proposal(meta, table, tablet, None, outcome, 0, None)
                .await?;
        }
        Ok(())
    }

    /// Restart a group from its checkpoint with a received repair snapshot to install
    ///
    /// The live handle is shut down and built again as a process restart would build it: the
    /// resident partitions of the group's tablets dropped, the applied position set back to
    /// the checkpoint, and the received file pending past it, so openraft's startup installs
    /// the file through the compactor and then replays the retained log above it
    /// ([F44](../../../../docs/src/features/repair.md)). Proposals queue meanwhile, and the
    /// quarantine keeps the tablets from serving.
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `path` - The verified file
    /// * `manifest` - What it is
    pub(super) fn restart_group_for_install(
        &mut self,
        group: GroupId,
        path: PathBuf,
        manifest: SnapshotManifest,
    ) -> Result<(), String> {
        let me = self.node_id();
        let cluster = self.conf.cluster.clone().unwrap_or_default();
        let map = self.map.get();
        let tx = self.shard_local_tx.clone();
        let Some(replication) = self.replication.as_mut() else {
            return Err("this node hosts no tablet groups".to_string());
        };
        let Some(slot) = replication.groups.get_mut(&group) else {
            return Err(format!("group {group} is not hosted on this shard"));
        };
        // an install under way, or a test's found so (item 297)
        if replication.active_installs.contains_key(&group)
            || crate::server::objects::faults::install_found_busy()
        {
            return Err(format!("group {group} {INSTALLING_ALREADY}"));
        }
        // a copy whose start stalled has no handle to stop, and nothing still starting
        let previous = match slot.raft.take() {
            Some(previous) => Some(previous),
            None if slot.start_failed => None,
            None => return Err(format!("group {group} is still starting")),
        };
        slot.start_failed = false;
        slot.core_dead = None;
        // no cut below this file is a source from here on
        slot.installed_at = slot.installed_at.max(manifest.boundary.index);
        // and no page of a walk read across it is handed out
        slot.installs.set(slot.installs.get() + 1);
        let table = slot.table;
        let tablets = slot.spec.tablets.clone();
        // the state a restart would find: the checkpoint, and the file pending past it
        let (checkpoint, membership, quarantined, expired_before) = {
            let state = slot.state.borrow();
            (
                state.checkpoint.clone(),
                state.checkpoint_membership.clone(),
                state.quarantined,
                state.expired_before,
            )
        };
        let (seed, placement) = {
            let kept = replication.kept.borrow();
            match checkpoint
                .as_ref()
                .and_then(|point| kept.checkpoint.get(group).map(|file| (point, file)))
            {
                Some((point, file)) if file.applied.as_ref() == Some(point) => (
                    kept.retries.seed_for(group, file),
                    kept.retries.placement_for(group, file),
                ),
                _ => (Vec::new(), None),
            }
        };
        let mut machine_state = MachineState::at(checkpoint.clone(), membership, seed);
        // the file pending past the checkpoint carries its own placement state, which its
        // install puts in place of whatever this one is (F88)
        machine_state.seed_placement(placement.unwrap_or_default());
        machine_state.pending_install = Some((path, manifest));
        machine_state.repair_pending = true;
        machine_state.quarantined = quarantined;
        machine_state.expired_before = expired_before;
        let state = Rc::new(RefCell::new(machine_state));
        slot.state = state.clone();
        slot.snapshot = None;
        slot.snapshot_building = false;
        // an apply parked on a read for this group belonged to the old handle
        for batches in replication.parked.values_mut() {
            batches.retain(|batch| batch.group != group);
        }
        replication.parked.retain(|_, batches| !batches.is_empty());
        event!(Level::WARN, msg = "restarting a group from its checkpoint to install a repair snapshot", group = %group, checkpoint = checkpoint.as_ref().map_or(0, |point| point.index));
        // the resident copies are the old generation; the log above the checkpoint rebuilds them
        self.tables.evict_tablets(table, &tablets);
        let replication = self.replication.as_mut().expect("still here");
        let slot = replication.groups.get(&group).expect("still here");
        // truncation cannot happen: a failover base is seconds, not weeks
        #[allow(clippy::cast_possible_truncation)]
        let failover_ms = if map.primary_failover_ms > 0 {
            map.primary_failover_ms
        } else {
            cluster.primary_failover_after.duration().as_millis() as u64
        };
        let config = group_config(&cluster, failover_ms, group);
        let network = GroupNetwork {
            group,
            network: replication.network.clone(),
        };
        let machine = GroupMachine::new(
            group,
            state,
            tx.clone(),
            replication.network.snapshot_holds(),
        );
        spawn_group_start(
            tx,
            me,
            slot.spec.clone(),
            config,
            network,
            slot.store.clone(),
            machine,
            previous,
            slot.held_before,
        );
        Ok(())
    }

    /// Restart a volatile group empty, so its leader feeds it whole again
    ///
    /// A divergent copy of an ephemeral table's group is repaired the way a restart repairs it:
    /// its memory log and its resident partitions dropped, after which the leader's replication
    /// feeds it from the log or the volatile snapshot ([F44](../../../../docs/src/features/repair.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    pub(super) fn rebuild_group_empty(&mut self, group: GroupId) -> Result<(), String> {
        let me = self.node_id();
        let cluster = self.conf.cluster.clone().unwrap_or_default();
        let map = self.map.get();
        let tx = self.shard_local_tx.clone();
        let Some(replication) = self.replication.as_mut() else {
            return Err("this node hosts no tablet groups".to_string());
        };
        let Some(slot) = replication.groups.get_mut(&group) else {
            return Err(format!("group {group} is not hosted on this shard"));
        };
        if !slot.store.is_volatile() {
            return Err(format!(
                "group {group} is durable; a durable copy is repaired by a snapshot"
            ));
        }
        let Some(previous) = slot.raft.take() else {
            return Err(format!("group {group} is still starting"));
        };
        let table = slot.table;
        let tablets = slot.spec.tablets.clone();
        let state = Rc::new(RefCell::new(MachineState::at(
            None,
            StoredMembership::default(),
            Vec::new(),
        )));
        slot.state = state.clone();
        slot.snapshot = None;
        slot.snapshot_building = false;
        for batches in replication.parked.values_mut() {
            batches.retain(|batch| batch.group != group);
        }
        replication.parked.retain(|_, batches| !batches.is_empty());
        // the memory log goes with the handle
        replication.volatile.forget(group);
        event!(Level::WARN, msg = "restarting a volatile group empty to repair it", group = %group);
        self.tables.evict_tablets(table, &tablets);
        let replication = self.replication.as_mut().expect("still here");
        let slot = replication.groups.get(&group).expect("still here");
        // truncation cannot happen: a failover base is seconds, not weeks
        #[allow(clippy::cast_possible_truncation)]
        let failover_ms = if map.primary_failover_ms > 0 {
            map.primary_failover_ms
        } else {
            cluster.primary_failover_after.duration().as_millis() as u64
        };
        let config = group_config(&cluster, failover_ms, group);
        let network = GroupNetwork {
            group,
            network: replication.network.clone(),
        };
        let machine = GroupMachine::new(
            group,
            state,
            tx.clone(),
            replication.network.snapshot_holds(),
        );
        spawn_group_start(
            tx,
            me,
            slot.spec.clone(),
            config,
            network,
            slot.store.clone(),
            machine,
            Some(previous),
            slot.held_before,
        );
        Ok(())
    }

    /// Hand every sealed segment holding a group's frames above a boundary to its compactor again
    ///
    /// After a repair install the archives are the source's generation at the boundary, and
    /// what the old generation had merged above it is gone with it; the frames are still in
    /// the sealed segments the loop already handed, so they are handed again for this group
    /// alone ([F44](../../../../docs/src/features/repair.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `boundary` - The install's boundary
    pub(super) fn rehand_segments(
        &mut self,
        group: GroupId,
        boundary: u64,
    ) -> Result<(), ServerError> {
        let sinks: HashMap<D::TableNames, kanal::AsyncSender<CompactionJob>> =
            self.tables.compaction_sinks().into_iter().collect();
        let Some(replication) = self.replication.as_mut() else {
            return Ok(());
        };
        let Some(slot) = replication.groups.get(&group) else {
            return Ok(());
        };
        let table = slot.table;
        let Some(sink) = sinks.get(&table) else {
            return Ok(());
        };
        let mut handed = 0usize;
        for segment in replication.wal.segments() {
            if !segment.sealed || !segment.handed {
                continue;
            }
            let Some(last) = segment.last.get(&group) else {
                continue;
            };
            if last.index <= boundary {
                continue;
            }
            let mut frames = replication
                .wal
                .frames_in(segment.generation, &[(group, boundary)]);
            if frames.is_empty() {
                continue;
            }
            frames.sort_by_key(|frame| frame.index);
            // a list no thread keeps: a re-hand after an install is rare, and its list is made here
            let refs = std::sync::Arc::new(crate::server::wal::kept::FrameList::from(frames));
            // the segment is compacting again for this table, so it is not deleted meanwhile
            replication
                .compacting
                .entry(segment.generation)
                .or_default()
                .insert(table);
            let job = CompactionJob::Segment {
                path: replication.wal.segment_path(segment.generation),
                generation: segment.generation,
                frames: refs,
                positions: vec![(group, last.clone())],
            };
            if sink.try_send(job).is_err() {
                return Err(ServerError::GlommioGeneric(format!(
                    "{table}'s compactor is not taking jobs"
                )));
            }
            handed += 1;
        }
        if handed > 0 {
            let _ = sink.try_send(CompactionJob::Archives);
        }
        event!(Level::INFO, msg = "handed the segments above a repair install again", group = %group, boundary, segments = handed);
        Ok(())
    }

    /// Take a group's handle from the task that built it
    /// Take a group's handle from the task that built it
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `raft` - Its handle, or why it could not be built
    pub(super) async fn handle_group_up(
        &mut self,
        group: GroupId,
        raft: Result<Raft<DataConfig, GroupMachine<D>>, String>,
    ) -> Result<(), ServerError> {
        let Some(replication) = self.replication.as_mut() else {
            return Ok(());
        };
        match (replication.groups.get_mut(&group), raft) {
            // a handle for a group the map still names, and the writes that waited for it
            (Some(slot), Ok(raft)) => {
                event!(Level::INFO, msg = "a tablet group is up", group = %group, members = slot.spec.members.len());
                slot.raft = Some(raft);
                slot.up_since = Some(Instant::now());
                // a new handle is a new core, whatever the last one came to
                slot.core_dead = None;
                slot.start_failed = false;
                // an install that landed while the group was coming up has its log purged now
                if let Some(boundary) = slot.purge_through.take() {
                    purge_installed(group, slot.raft.clone(), boundary);
                }
                // a volatile group is marked as held whenever it comes up here, so the next
                // run of this shard knows an empty copy of it lost its log; what this run
                // knows stays what the scan at its start said
                if slot.store.is_volatile() {
                    let wal_dir = replication.wal.dir();
                    glommio::spawn_local(async move {
                        if let Err(error) = mark_held_volatile(&wal_dir, group).await {
                            event!(Level::WARN, msg = "could not mark a volatile group as held", group = %group, %error);
                        }
                    })
                    .detach();
                }
                let waiting = std::mem::take(&mut slot.waiting);
                for (meta, table, key, payload) in waiting {
                    self.propose_write(meta, table, key, payload).await?;
                }
                // a repair or a move waiting on this group is driven once it is led, and so
                // is a backup or a restore
                self.drive_repairs();
                self.drive_moves();
                self.drive_backups();
                self.drive_restores();
            }
            // a handle built for a group the map has since dropped
            (None, Ok(raft)) => {
                glommio::spawn_local(async move {
                    let _ = raft.shutdown().await;
                })
                .detach();
            }
            // a copy whose replay stalled on an unreadable partition waits for its repair,
            // and the shard and every other group on it carry on
            // ([Resolved #160](../../../../docs/src/appendix/resolved/unreadable-partition-stalls-one-copy.md))
            (Some(slot), Err(error)) if slot.state.borrow().stalled.is_some() => {
                event!(Level::ERROR, msg = "a tablet group's start stalled on a partition it could not read; the copy waits for a repair", group = %group, error);
                slot.start_failed = true;
                // the writes that waited for the handle are refused, retriably
                let waiting = std::mem::take(&mut slot.waiting);
                for (meta, table, key, _) in waiting {
                    // truncation cannot happen: a tablet id is twelve bits
                    #[allow(clippy::cast_possible_truncation)]
                    let tablet = Ring::tablet_of(key) as u16;
                    let outcome = ProposalOutcome::NotLeader(format!(
                        "group {group}'s copy on this node stalled on a partition it could not read, and is being repaired"
                    ));
                    self.answer_proposal(meta, table, tablet, None, outcome, 0, None)
                        .await?;
                }
            }
            // a learner holds no vote and nothing it acknowledged counts toward a quorum, so one
            // whose log cannot be read is built again with none, once, and fed by its leader;
            // a copy whose log pointed into reclaimed segments killed its node at every start
            // ([Resolved #175](../../../../docs/src/appendix/resolved/stopped-group-log.md)).
            // A durable voter is built again the same way under a floor on its vote, so it
            // cannot elect a leader missing what it acknowledged
            // ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md))
            (Some(slot), Err(error))
                if (slot.spec.learner || !slot.store.is_volatile())
                    && !replication.reset_copies.contains(&group) =>
            {
                let learner = slot.spec.learner;
                event!(Level::ERROR, msg = "a copy could not be built; forgetting its log and building it empty", group = %group, learner, error);
                replication.reset_copies.insert(group);
                // the writes that waited for the handle are refused, retriably, before it goes
                let waiting = std::mem::take(&mut slot.waiting);
                // what the first build took from the shard's memory goes back for the next: a
                // quarantine still on disk, and a received snapshot not yet installed
                if let Some(removed) = replication.groups.remove(&group) {
                    let mut state = removed.state.borrow_mut();
                    if let Some(quarantine) = state.quarantined.take() {
                        replication.quarantines.insert(group, quarantine);
                    }
                    if let Some(install) = state.pending_install.take() {
                        replication.pending_installs.insert(group, install);
                    }
                }
                if learner {
                    replication.volatile.forget(group);
                    if let Err(error) = replication.wal.forget(group) {
                        return Err(ServerError::GlommioGeneric(format!(
                            "tablet group {group} could not be built, and its log could not be forgotten: {error}"
                        )));
                    }
                } else {
                    let checkpoint = replication
                        .kept
                        .borrow()
                        .checkpoint
                        .get(group)
                        .and_then(|point| point.applied.clone());
                    forget_durable_log(replication, group, checkpoint.as_ref()).await?;
                }
                for (meta, table, key, _) in waiting {
                    // truncation cannot happen: a tablet id is twelve bits
                    #[allow(clippy::cast_possible_truncation)]
                    let tablet = Ring::tablet_of(key) as u16;
                    let outcome = ProposalOutcome::NotLeader(format!(
                        "group {group}'s copy on this node is being built again"
                    ));
                    self.answer_proposal(meta, table, tablet, None, outcome, 0, None)
                        .await?;
                }
                // the map still names it, so it is built again, empty
                return self.rebuild_groups().await;
            }
            // a group that could not be built is a shard that cannot serve its tablets
            (_, Err(error)) => {
                return Err(ServerError::GlommioGeneric(format!(
                    "tablet group {group} could not be built: {error}"
                )));
            }
        }
        Ok(())
    }

    /// Apply a batch of committed entries a group's state machine handed the loop
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `entries` - The entries, in order
    /// * `done` - Fired once the batch is through, or with why it was let go
    pub(super) async fn handle_apply(
        &mut self,
        group: GroupId,
        entries: Vec<EntryResponder<DataConfig>>,
        done: oneshot::Sender<Result<(), String>>,
    ) -> Result<(), ServerError> {
        self.run_apply(
            ParkedApply {
                group,
                entries: VecDeque::from(entries),
                done,
            },
            false,
        )
        .await
    }

    /// Apply a batch from its front until it is through or a command needs a read
    ///
    /// # Arguments
    ///
    /// * `batch` - The batch
    /// * `resumed` - Whether the front command already asked for a read, and applies without one
    async fn run_apply(
        &mut self,
        mut batch: ParkedApply,
        mut resumed: bool,
    ) -> Result<(), ServerError> {
        while let Some((entry, responder)) = batch.entries.pop_front() {
            let log_id = entry.log_id.clone();
            let group = batch.group;
            // the group the entry belongs to, which a batch for a dropped group no longer has
            let Some((table, generation, state, volatile)) =
                self.group_apply_context(group, log_id.index)
            else {
                // a dropped group's batch is let go: its responders fail, its machine's apply
                // returns, and the handle being shut down is what asked for both
                return Ok(());
            };
            // a copy whose placement state is unknown applies no command: one judged against
            // its base where its peers moved past it would diverge from them, so it stops and is
            // repaired from a snapshot, as a copy that could not read a partition is (F88)
            if matches!(entry.payload, EntryPayload::Normal(_)) && state.borrow().placement_unknown {
                event!(Level::ERROR, msg = "a copy whose placement state is unknown stops applying until it is repaired", group = %group, table = %table, index = log_id.index);
                batch.entries.push_front((entry, responder));
                self.stall_copy(batch, table, u64::MAX).await;
                return Ok(());
            }
            let outcome = match &entry.payload {
                // a blank or a membership entry moves the applied position and nothing else
                EntryPayload::Blank => None,
                EntryPayload::Membership(membership) => {
                    state.borrow_mut().note_membership(StoredMembership::new(
                        Some(log_id.clone()),
                        membership.clone(),
                    ));
                    None
                }
                EntryPayload::Normal(command) if command.placement_command().is_some() => {
                    // a placement command changes its placement group's state and writes no
                    // row; it is judged against the state every earlier entry left, so every
                    // replica accepts or refuses it alike ([F88](../../../../docs/src/features/recovery-and-moves.md))
                    match command.placement_command().flatten() {
                        Some(cmd) => match state.borrow_mut().apply_placement(log_id.index, &cmd) {
                            // a scrub's step is one a placement group: logged quietly (F89)
                            Ok(()) if cmd.is_scrub() => {
                                event!(Level::DEBUG, msg = "applied a scrub's command", group = %group, index = log_id.index, command = ?cmd);
                                Some(ApplyOutcome::Applied(CommandResult {
                                    kind: ResultKind::Placement,
                                    ok: true,
                                }))
                            }
                            Ok(()) => {
                                event!(Level::INFO, msg = "applied a placement command", group = %group, index = log_id.index, command = ?cmd);
                                Some(ApplyOutcome::Applied(CommandResult {
                                    kind: ResultKind::Placement,
                                    ok: true,
                                }))
                            }
                            Err(refusal) => {
                                event!(Level::INFO, msg = "refused a placement command", group = %group, index = log_id.index, command = ?cmd, %refusal);
                                Some(ApplyOutcome::Refused(format!(
                                    "the placement command was refused: {refusal}"
                                )))
                            }
                        },
                        None => Some(ApplyOutcome::Refused(
                            "a placement command whose payload is not one".to_string(),
                        )),
                    }
                }
                EntryPayload::Normal(command) if command.scrub_op().is_some() => {
                    // a scrub: take the canonical cut at this index, and write nothing
                    // ([F44](../../../../docs/src/features/repair.md))
                    let op = command.scrub_op().expect("a scrub names its operation");
                    self.apply_scrub(group, table, op, log_id.index, &state)
                        .await;
                    Some(ApplyOutcome::Applied(CommandResult {
                        kind: ResultKind::Scrub,
                        ok: true,
                    }))
                }
                EntryPayload::Normal(command) => {
                    // a repeat of a remembered identity is answered as the first was
                    let remembered = state.borrow_mut().dedup.get(&command.request).copied();
                    match remembered {
                        Some(remembered) if remembered.digest == command.digest() => {
                            // a retry of a write refused for a reason no compactor judges is kept out of
                            // the archives as the write it repeats was, or the compactor folds the row
                            // every copy refused: a declared table's collision or bound (F164), a stripe
                            // commit's placement (F88) (Resolved #436)
                            if matches!(
                                remembered.result.kind,
                                ResultKind::Refused(
                                    ConditionRefusal::KeyCollision
                                        | ConditionRefusal::OrderEntry
                                        | ConditionRefusal::Placement
                                )
                            ) {
                                if let Some(replication) = self.replication.as_ref() {
                                    replication.wal.exclude(group, log_id.index);
                                }
                            }
                            Some(ApplyOutcome::Duplicate(remembered.result))
                        }
                        // the object layer alone writes a bucket's generated tables, and derives a
                        // stripe commit's identity a try, so a retry of a write on another
                        // coordinator proposes a try's identity with its own row and learns from
                        // the answer whether that try committed (F86)
                        Some(remembered) if table.bucket().is_some() => {
                            Some(ApplyOutcome::Reused(remembered.result))
                        }
                        Some(_) => Some(ApplyOutcome::Refused(
                            "the request identity was reused with a different payload".to_string(),
                        )),
                        None => {
                            // a stripe commit names the placement group epoch it was staged
                            // under, and is refused at any other: judged after the retry table,
                            // so a repeat is answered as it first was (F88)
                            let stripe = D::stripe_commit_of(table, command)
                                .and_then(|row| self.stripe_placement(&row).map(|place| (row, place)));
                            let claimed = stripe.as_ref().and_then(|(row, (key, _))| {
                                row.claims().map(|epoch| (epoch, state.borrow().placement.epoch(key)))
                            });
                            match claimed {
                                Some((claim, epoch)) if claim != epoch => {
                                    event!(Level::DEBUG, msg = "refused a stripe commit staged under another placement epoch", group = %group, index = log_id.index, claim, epoch);
                                    let result = CommandResult {
                                        kind: ResultKind::Refused(ConditionRefusal::Placement),
                                        ok: false,
                                    };
                                    let remembered = Remembered {
                                        digest: command.digest(),
                                        result,
                                        applied: log_id.index,
                                    };
                                    {
                                        let mut refused = state.borrow_mut();
                                        refused.remember(command.request, remembered);
                                        refused.placement_refusals += 1;
                                    }
                                    // the frame never reaches an archive: a compactor would judge
                                    // only its row's condition and fold the row this refused
                                    if let Some(replication) = self.replication.as_ref() {
                                        replication.wal.exclude(group, log_id.index);
                                    }
                                    Some(ApplyOutcome::Applied(result))
                                }
                                _ => match self
                                    .tables
                                    .apply_command(table, command, generation, resumed)
                                {
                            ApplyStep::Done(result) => {
                                event!(Level::DEBUG, msg = "applied a command", group = %group, index = log_id.index, table = %table, ok = result.ok);
                                // a write a declared table refused never reaches an archive: a
                                // compactor would fold the row its copy refused, over another key's
                                // partition for a collision (F164)
                                if matches!(
                                    result.kind,
                                    ResultKind::Refused(ConditionRefusal::KeyCollision | ConditionRefusal::OrderEntry)
                                ) {
                                    if let Some(replication) = self.replication.as_ref() {
                                        replication.wal.exclude(group, log_id.index);
                                    }
                                }
                                let remembered = Remembered {
                                    digest: command.digest(),
                                    result,
                                    applied: log_id.index,
                                };
                                let mut applied = state.borrow_mut();
                                applied.remember(command.request, remembered);
                                // the missed record, derived from the row this commit made
                                if let (true, Some((row, (key, bound)))) = (result.ok, stripe) {
                                    applied.derive_placement(
                                        log_id.index,
                                        key,
                                        (row.object, row.stripe),
                                        RecordInput::of(&row),
                                        bound,
                                    );
                                }
                                drop(applied);
                                Some(ApplyOutcome::Applied(result))
                            }
                            ApplyStep::Refused(reason) => Some(ApplyOutcome::Refused(reason)),
                            ApplyStep::NeedsLoad(partition) => {
                                // the read is asked for and the batch waits where it stands
                                let span = Span::current();
                                let coming =
                                    self.tables.request_load(table, partition, &span).await?;
                                batch.entries.push_front((entry, responder));
                                if coming {
                                    self.replication
                                        .as_mut()
                                        .expect("a group has a replication half")
                                        .parked
                                        .entry((table, partition))
                                        .or_default()
                                        .push(batch);
                                    return Ok(());
                                }
                                // nothing on disk: apply again without asking
                                resumed = true;
                                continue;
                            }
                                },
                            }
                        }
                    }
                }
            };
            // a write this copy applied for the first time is counted, a repeat or a scrub is not
            if let (Some(ApplyOutcome::Applied(result)), EntryPayload::Normal(command)) =
                (&outcome, &entry.payload)
            {
                self.count_write(group, *result, command.payload.len());
            }
            // the entry is applied, whatever it was
            resumed = false;
            let mut applied = state.borrow_mut();
            applied.applied = Some(log_id);
            // a volatile group's checkpoint is its applied position: nothing of it reaches a
            // disk, so nothing else ever moves it, and without a moving checkpoint the snapshot
            // builder is never offered and the log is never purged
            // ([Resolved #105](../../../../docs/src/appendix/resolved/volatile-groups-never-purged.md))
            if volatile {
                applied.checkpoint = applied.applied.clone();
                applied.checkpoint_membership = applied.membership.clone();
                applied.fold_placement();
                applied.checkpoint_durable = true;
            }
            drop(applied);
            if let Some(responder) = responder {
                responder.send(outcome.unwrap_or(ApplyOutcome::Refused(
                    "a blank or membership entry has no result".to_string(),
                )));
            }
        }
        let _ = batch.done.send(Ok(()));
        // an applied position may have resolved a sealed segment
        if let Some(replication) = self.replication.as_mut() {
            replication.sweep_due = true;
        }
        Ok(())
    }

    /// Count one applied write against its group
    ///
    /// An insert, update or delete that changed a row counts one row and its intent's bytes; an
    /// update or delete that found no row counts a miss; a scrub counts nothing
    /// ([F52](../../../../docs/src/features/cluster-stats.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group the write was applied for
    /// * `result` - What applying it came to
    /// * `bytes` - The size of its replicated intent
    fn count_write(&mut self, group: GroupId, result: CommandResult, bytes: usize) {
        // only a shard with a replication half has groups to count against
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        let counters = replication.writes.entry(group).or_default();
        // each kind lands on its own counters, and a write that found nothing is a miss
        match (result.kind, result.ok) {
            (ResultKind::Insert, true) => {
                counters.inserts += 1;
                counters.insert_bytes += bytes;
            }
            (ResultKind::Update, true) => {
                counters.updates += 1;
                counters.update_bytes += bytes;
            }
            (ResultKind::Delete, true) => {
                counters.deletes += 1;
                counters.delete_bytes += bytes;
            }
            (ResultKind::Insert | ResultKind::Update | ResultKind::Delete, false) => {
                counters.misses += 1;
            }
            // a refused conditional write changed nothing, which is what a miss counts
            (ResultKind::Refused(_), _) => {
                counters.misses += 1;
            }
            (ResultKind::Scrub | ResultKind::Placement, _) => {}
        }
    }

    /// The placement group a stripe row falls in, and how many stripes its pool's missed record
    /// keeps a position, from the committed object policy
    ///
    /// The policy is committed once, at bootstrap, and never replaced, so every copy of the
    /// stripe's tablet group finds the same group and the same bound
    /// ([F88](../../../../docs/src/features/recovery-and-moves.md)).
    ///
    /// # Arguments
    ///
    /// * `row` - The stripe row
    fn stripe_placement(&self, row: &StripeRow) -> Option<(PgKey, usize)> {
        let map = self.map.get();
        let (_, pool) = map.objects.pool_of_consumer(row.consumer)?;
        // the stripe's placement group, as every coordinator places it
        let key = stripe_key(row.consumer, row.object, row.stripe);
        Some((
            (row.consumer, pg_of(key, pool.groups_per_tablet())),
            pool.missed_record_bound(),
        ))
    }

    /// What applying an entry of a group needs: its table, its frame's generation, its state,
    /// and whether its log lives in memory alone
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `index` - The entry's index
    fn group_apply_context(
        &self,
        group: GroupId,
        index: u64,
    ) -> Option<(D::TableNames, u64, Rc<RefCell<MachineState>>, bool)> {
        let replication = self.replication.as_ref()?;
        let slot = replication.groups.get(&group)?;
        // the generation the entry's frame is in, or the active one for a volatile group
        let generation = replication
            .wal
            .generation_of(group, index)
            .unwrap_or_else(|| replication.wal.active_generation());
        Some((
            slot.table,
            generation,
            slot.state.clone(),
            slot.store.is_volatile(),
        ))
    }

    /// Apply a scrub: hash the resident half on the loop, and read the archived half on a task
    ///
    /// The applied position moves past the scrub as soon as this returns; the task posts
    /// `ServerMsg::Digested` when it has read, verified and hashed every archived record of
    /// the group's tablets as the map stood here ([F44](../../../../docs/src/features/repair.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `table` - Its table
    /// * `op` - The operation
    /// * `index` - The index the scrub was applied at
    /// * `state` - The group's machine state
    async fn apply_scrub(
        &mut self,
        group: GroupId,
        table: D::TableNames,
        op: Uuid,
        index: u64,
        state: &Rc<RefCell<MachineState>>,
    ) {
        // the table's own fingerprint, which copies of it on another build of the schema share
        let table_fingerprint =
            <D::ClientType as QuerySupport>::table_fingerprint_of(table.table_id()).unwrap_or(0);
        // the tablets the group serves, as the map placed them
        let tablets: Vec<u16> = self
            .replication
            .as_ref()
            .and_then(|replication| replication.groups.get(&group))
            .map(|slot| slot.spec.tablets.clone())
            .unwrap_or_default();
        // a nudge only moves the log along, and nobody polls its digest
        if op == crate::server::replication::digest::NUDGE {
            return;
        }
        state.borrow_mut().note_scrub(op, index);
        if let Some(replication) = self.replication.as_mut() {
            replication.integrity.scrubs += 1;
        }
        // the resident pass is the pause; the rest is the task's
        let cut = match self.tables.canonical_cut(table, &tablets).await {
            Ok(cut) => cut,
            Err(error) => {
                event!(Level::ERROR, msg = "a scrub could not take its cut", group = %group, op = %op, error = ?error);
                state.borrow_mut().record_digest(
                    op,
                    index,
                    crate::server::replication::DigestAnswer::Unknown,
                );
                return;
            }
        };
        event!(Level::INFO, msg = "applied a scrub", group = %group, op = %op, index, resident = cut.resident.len(), overlays = cut.overlays.len(), archived = cut.archived.len());
        let tx = self.shard_local_tx.clone();
        let task = glommio::spawn_local(async move {
            let outcome = cut
                .finish(table_fingerprint, &tablets, index)
                .await
                .map_err(|error| format!("{error:?}"));
            let _ = tx
                .send(ServerMsg::Digested {
                    group,
                    op,
                    index,
                    outcome,
                })
                .await;
        });
        // an older scrub of the group still reading its cut is superseded: a group's scrubs
        // are driven one at a time, so nobody waits for it now, and a copy replaying a run of
        // them would otherwise read its archives once for each
        let superseded = self
            .replication
            .as_mut()
            .and_then(|replication| replication.digest_tasks.insert(group, (op, index, task)));
        if let Some((old_op, old_index, old_task)) = superseded {
            drop(old_task);
            state.borrow_mut().record_digest(
                old_op,
                old_index,
                crate::server::replication::DigestAnswer::Unknown,
            );
        }
    }

    /// Record what a scrub's task came to
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `op` - The operation
    /// * `index` - The index the scrub was applied at
    /// * `outcome` - The report, or why there is none
    pub(super) fn handle_digested(
        &mut self,
        group: GroupId,
        op: Uuid,
        index: u64,
        outcome: Result<crate::server::replication::DigestReport, String>,
    ) {
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        // the task that posted this is done
        if replication
            .digest_tasks
            .get(&group)
            .is_some_and(|(known, at, _)| *known == op && *at == index)
        {
            if let Some((_, _, task)) = replication.digest_tasks.remove(&group) {
                task.detach();
            }
        }
        let Some(slot) = replication.groups.get(&group) else {
            return;
        };
        match outcome {
            Ok(report) => {
                event!(Level::INFO, msg = "a scrub's digest is in", group = %group, op = %op, boundary = report.boundary, digest = format!("{:016x}", report.digest), partitions = report.partitions, rows = report.rows, integrity = ?report.integrity, unverified = report.unverified);
                replication.integrity.scrub_bytes += report.bytes;
                replication.integrity.scrub_partitions += report.partitions;
                slot.state.borrow_mut().record_digest(
                    op,
                    index,
                    crate::server::replication::DigestAnswer::Report(report),
                );
            }
            Err(error) => {
                event!(Level::ERROR, msg = "a scrub's cut could not be read", group = %group, op = %op, error);
                slot.state.borrow_mut().record_digest(
                    op,
                    index,
                    crate::server::replication::DigestAnswer::Unknown,
                );
            }
        }
    }

    /// Resume every apply batch parked on a partition, now that its read has landed or failed
    ///
    /// A read that failed outright stalls the copy the batch belongs to, and nothing else on
    /// this shard ([Resolved #160](../../../../docs/src/appendix/resolved/unreadable-partition-stalls-one-copy.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `partition` - The partition
    /// * `failed` - Whether the read failed outright, which no replica can serve past
    pub(super) async fn resume_parked(
        &mut self,
        table: D::TableNames,
        partition: u64,
        failed: bool,
    ) -> Result<(), ServerError> {
        let parked = match self.replication.as_mut() {
            Some(replication) => replication.parked.remove(&(table, partition)),
            None => None,
        };
        let Some(parked) = parked else {
            return Ok(());
        };
        // a replica that cannot read its archive cannot apply past it: a result computed
        // without the read would diverge from the leader's. So that copy stops, and the shard
        // and every other group on it carry on
        if failed {
            for batch in parked {
                self.stall_copy(batch, table, partition).await;
            }
            return Ok(());
        }
        for batch in parked {
            self.run_apply(batch, true).await?;
        }
        Ok(())
    }

    /// Stop one copy applying, on an entry whose partition it could not read
    ///
    /// The copy is quarantined as unreadable, which the leader repairs from a snapshot without
    /// an operator, and the batch is let go: its responders fail and the machine's apply with
    /// them, which ends this copy's core - or its start, if the entry was being replayed - and
    /// nothing else. The log and the vote are untouched, since neither depends on the archives.
    /// A copy that leads hands the lead to another voter first, so the group's writes are not
    /// held for an election.
    ///
    /// # Arguments
    ///
    /// * `batch` - The parked batch, its entry that could not be applied at the front
    /// * `table` - The table
    /// * `partition` - The partition that could not be read
    async fn stall_copy(&mut self, batch: ParkedApply, table: D::TableNames, partition: u64) {
        let group = batch.group;
        let node = self.node_id();
        // where the copy stops: the entry at the front of the batch
        let index = batch
            .entries
            .front()
            .map_or(0, |(entry, _)| entry.log_id.index);
        let Some(slot) = self
            .replication
            .as_mut()
            .and_then(|replication| replication.groups.get_mut(&group))
        else {
            return;
        };
        slot.state.borrow_mut().stalled = Some(Stall { index, partition });
        let raft = slot.raft.clone();
        let me = slot.spec.me(node);
        event!(Level::ERROR, msg = "a replicated apply could not read its partition; this copy stops applying until it is repaired", group = %group, table = %table, partition = format!("{partition:016x}"), index);
        // quarantined as unreadable, persisted and reported, which the leader repairs
        let quarantine = Quarantine {
            reason: QuarantineReason::Unreadable,
            at: index,
            op: Uuid::nil(),
        };
        self.handle_quarantine(group, QuarantineAction::Set(quarantine), None)
            .await;
        // the batch let go ends the apply, and with it this copy's core or its start. A copy
        // that leads hands its lead on first and lets go once another member has it, or after
        // a bound: letting go at once ended the core before the transfer took, and on the lab
        // every write of the group, through any node, reached the dead core for 16 s until an
        // election moved the lead ([Resolved #167](../../../../docs/src/appendix/resolved/stalled-leader-handoff.md))
        let Some(raft) = raft else {
            batch.let_go(format!("the shard loop let an apply batch go: this copy of group {group} stalled on partition {partition:016x}"));
            return;
        };
        let (leads, successor) = {
            let metrics = raft.metrics().borrow_watched().clone();
            let leads = metrics.current_leader == Some(me);
            // the voter furthest along, so the election it is asked to win it can win at once
            let successor = metrics
                .replication
                .as_ref()
                .and_then(|matched| {
                    matched
                        .iter()
                        .filter(|(voter, _)| **voter != me)
                        .max_by_key(|(_, log_id)| log_id.as_ref().map_or(0, |log_id| log_id.index))
                        .map(|(voter, _)| *voter)
                })
                .or_else(|| raft.voter_ids().find(|voter| *voter != me));
            (leads, successor)
        };
        let (true, Some(successor)) = (leads, successor) else {
            batch.let_go(format!("the shard loop let an apply batch go: this copy of group {group} stalled on partition {partition:016x}, leading nothing"));
            return;
        };
        glommio::spawn_local(async move {
            if let Err(error) = raft.trigger().transfer_leader(successor).await {
                event!(Level::WARN, msg = "a stalling copy could not hand its lead on", group = %group, to = %successor, %error);
            }
            let moved = raft
                .wait(Some(STALL_HANDOFF_WAIT))
                .metrics(|metrics| metrics.current_leader != Some(me), "the lead moved on")
                .await;
            // the batch goes either way, saying whether the lead had moved on first
            if moved.is_err() {
                event!(Level::WARN, msg = "a stalling copy's lead did not move within the bound; its core stops anyway", group = %group, bound_ms = STALL_HANDOFF_WAIT.as_millis() as u64);
                batch.let_go(format!(
                    "the shard loop let an apply batch go: this copy of group {group} stalled and its lead did not move within {STALL_HANDOFF_WAIT:?}"
                ));
            } else {
                batch.let_go(format!(
                    "the shard loop let an apply batch go: this copy of group {group} stalled after its lead moved on"
                ));
            }
        })
        .detach();
    }

    /// Propose a write through the group serving its tablet
    ///
    /// Admission is judged here - the shard's pending bytes and a volatile log's bound - and a
    /// task waits on the group, so the loop keeps serving meanwhile; the outcome comes back as
    /// [`ServerMsg::Proposed`].
    ///
    /// # Arguments
    ///
    /// * `meta` - The write's metadata
    /// * `table` - The table it names
    /// * `key` - The partition key it names
    /// * `payload` - The table's serialized intent
    pub(super) async fn propose_write(
        &mut self,
        mut meta: QueryMetadata,
        table: D::TableNames,
        key: u64,
        payload: Vec<u8>,
    ) -> Result<(), ServerError> {
        // a write's stamps say what it was and how it was made durable
        meta.stamps.set_op(StageOp::Insert);
        meta.stamps.set_durability(StageDurability::Fsync);
        let tablet = Ring::tablet_of(key);
        // truncation cannot happen: a tablet id is twelve bits
        #[allow(clippy::cast_possible_truncation)]
        let tablet = tablet as u16;
        let cluster = self.conf.cluster.clone().unwrap_or_default();
        let node = self.node_id();
        let Some(replication) = self.replication.as_mut() else {
            return self
                .answer_proposal(
                    meta,
                    table,
                    tablet,
                    None,
                    ProposalOutcome::Failed("this node hosts no tablet groups".to_string()),
                    0,
                    None,
                )
                .await;
        };
        let Some(id) = replication
            .tablets
            .get(&(table.table_id(), tablet))
            .copied()
        else {
            let outcome = ProposalOutcome::NotLeader(format!(
                "no group serves tablet {tablet} of {table} on this node"
            ));
            return self
                .answer_proposal(meta, table, tablet, None, outcome, 0, None)
                .await;
        };
        let Some(group) = replication.groups.get_mut(&id) else {
            let outcome = ProposalOutcome::NotLeader(format!("group {id} is not hosted here"));
            return self
                .answer_proposal(meta, table, tablet, None, outcome, 0, None)
                .await;
        };
        // a stopping shard has taken its groups' handles to hand them off and stop them, and
        // none is coming back: the write is refused now, retriably, rather than parked on a
        // handle that will never be built ([Resolved #139](../../../../docs/src/appendix/resolved/leadership-handoff-on-stop.md))
        if replication.stopping {
            let outcome = ProposalOutcome::NotLeader(format!(
                "group {id} is stopping on this node; its lead is being handed to another member"
            ));
            return self
                .answer_proposal(meta, table, tablet, None, outcome, 0, None)
                .await;
        }
        // a copy that stalled on an unreadable partition applies nothing, so a write through
        // it is refused retriably and the client takes it to another member
        // ([Resolved #160](../../../../docs/src/appendix/resolved/unreadable-partition-stalls-one-copy.md))
        let stalled = group.state.borrow().stalled.is_some();
        if stalled {
            let outcome = ProposalOutcome::NotLeader(format!(
                "group {id}'s copy on this node stalled on a partition it could not read, and is being repaired"
            ));
            return self
                .answer_proposal(meta, table, tablet, None, outcome, 0, None)
                .await;
        }
        // a group whose handle is still being built takes the write once it is up
        if group.raft.is_none() {
            group.waiting.push((meta, table, key, payload));
            return Ok(());
        }
        let bytes = payload.len();
        // admission: a definite refusal, judged before anything is recorded
        if group.pending_bytes + bytes > cluster.replication.pending_bytes {
            let why = format!(
                "{} bytes are proposed and unanswered for group {id}, past the {} byte bound",
                group.pending_bytes, cluster.replication.pending_bytes
            );
            // counted and warned of under its cause (item 357)
            crate::server::sheds::note(WriteShedCause::PendingBytes, &why);
            let outcome = ProposalOutcome::Shed(why);
            return self
                .answer_proposal(meta, table, tablet, None, outcome, 0, None)
                .await;
        }
        if group.store.is_volatile()
            && group.store.bytes() + bytes > cluster.replication.volatile_log_bytes
        {
            let why = format!(
                "the volatile logs hold {} bytes, past the {} byte bound",
                group.store.bytes(),
                cluster.replication.volatile_log_bytes
            );
            // counted and warned of under its cause (item 357)
            crate::server::sheds::note(WriteShedCause::VolatileLog, &why);
            let outcome = ProposalOutcome::Shed(why);
            return self
                .answer_proposal(meta, table, tablet, None, outcome, 0, None)
                .await;
        }
        // an identity older than the group promises to remember is refused before anything
        // is proposed, so the log never carries a retry that might be a second effect
        // ([F45](../../../../docs/src/features/replica-migration.md))
        let request = RequestId {
            bundle: *meta.id.as_bytes(),
            index: meta.index as u64,
        };
        // truncation cannot happen: a retry window is minutes, not weeks
        #[allow(clippy::cast_possible_truncation)]
        let window_ms = cluster.replication.retry_window.duration().as_millis() as u64;
        let now = super::migrate::now_ms();
        let (expired, forgotten) = {
            let state = group.state.borrow();
            (
                state.is_expired(&request, now, window_ms),
                state.forgotten(&request),
            )
        };
        if expired {
            // a write that reached this server within seconds of being minted cannot be a late
            // retry, so one whose identity was forgotten while it queued is refused retriably,
            // for its client to send again as a new write, rather than as expired
            // ([#180](../../../../docs/src/appendix/resolved/first-write-past-identity-memory.md))
            let within_window = identity_ms(&request)
                .is_some_and(|minted| minted >= now.saturating_sub(window_ms));
            let fresh = identity_ms(&request).is_some_and(|minted| {
                meta.received_ms.saturating_sub(minted) <= FRESH_AT_RECEIPT_MS
            });
            let outcome = if forgotten && within_window && fresh {
                let why = format!(
                    "this write waited in the server until group {id} forgot identities minted after its own; it was not applied, so send it again as a new write"
                );
                // counted and warned of under its cause (item 357)
                crate::server::sheds::note(WriteShedCause::ForgottenIdentity, &why);
                ProposalOutcome::Shed(why)
            } else {
                ProposalOutcome::Expired(format!(
                    "the identity of this write is older than the {:?} retry window, or older than an identity group {id} has forgotten; a retry this late is not answered its first result",
                    cluster.replication.retry_window.duration()
                ))
            };
            return self
                .answer_proposal(meta, table, tablet, None, outcome, 0, None)
                .await;
        }
        group.pending_bytes += bytes;
        let command = Command {
            table: table.table_id(),
            tablet,
            request,
            payload,
        };
        let raft = group.raft.clone();
        let network = replication.network.clone();
        // the gate the write passes into openraft through, if this shard leads the group
        let gate = group.gate.clone();
        // and whether this node has the space to take it as a leader
        let disk_low = replication.disk_low;
        // this copy's state, which says whether it is installing a snapshot
        let state = group.state.clone();
        // this node's member of the group: the slot hosting it, not the executor
        // ([F47](../../../../docs/src/features/local-rehome.md))
        let me = group.spec.me(node);
        // the write's budget: the proposal deadline, or what is left of the bundle's if that is
        // shorter - a forwarded write counts down from the origin's budget, never up from a
        // fresh one ([C2](../../../../docs/src/distributed/transport.md))
        let bundle_left = Duration::from_nanos(meta.read.deadline.since(Stamp::now()));
        let deadline = cluster
            .replication
            .write_timeout
            .duration()
            .min(bundle_left);
        let all =
            self.map.get().write_consistency == crate::server::conf::cluster::Consistency::All;
        let tx = self.shard_local_tx.clone();
        glommio::spawn_local(async move {
            // the leader it hops to, if it does, so the shard can count the hop (F74)
            let hop = std::cell::Cell::new(None);
            let outcome = propose_through(
                raft.as_ref(),
                &network,
                &state,
                &gate,
                disk_low,
                id,
                me,
                command,
                deadline,
                true,
                all,
                &hop,
            )
            .await;
            let _ = tx
                .send(ServerMsg::Proposed {
                    meta,
                    table,
                    tablet,
                    group: Some(id),
                    outcome,
                    bytes,
                    hop: hop.get(),
                })
                .await;
        })
        .detach();
        Ok(())
    }

    /// Answer a client whose proposal resolved, with the session token it minted if it committed
    ///
    /// A committed write's answer carries the cluster, the table, the tablet, the group and the
    /// index it committed at, so a later read can be served past it on any replica. A
    /// duplicate carries the index its repeat committed at rather than the original's: a bound
    /// past the repeat is past the original too, so it is never wrong, only later than it need
    /// be ([F41](../../../../docs/src/features/read-consistency.md)).
    ///
    /// # Arguments
    ///
    /// * `meta` - The write's metadata
    /// * `table` - The table it named
    /// * `tablet` - The tablet its key hashed to
    /// * `group` - The group it went through, if admission let it that far
    /// * `outcome` - What the proposal came to
    /// * `bytes` - How many bytes were held pending for it
    /// * `leader` - The node leading the group, when the proposal hopped there from this one,
    ///   which a committed answer names to a client that asked
    ///   ([F74](../../../../docs/src/features/client-routing.md))
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn answer_proposal(
        &mut self,
        mut meta: QueryMetadata,
        table: D::TableNames,
        tablet: u16,
        group: Option<GroupId>,
        outcome: ProposalOutcome,
        bytes: usize,
        leader: Option<crate::shared::identity::NodeId>,
    ) -> Result<(), ServerError> {
        // the bytes are no longer pending, and the stats say what happened
        if let Some(replication) = self.replication.as_mut() {
            if let Some(slot) = group.and_then(|group| replication.groups.get_mut(&group)) {
                slot.pending_bytes = slot.pending_bytes.saturating_sub(bytes);
            }
            match &outcome {
                ProposalOutcome::Unknown(_) => replication.stats.unknown += 1,
                ProposalOutcome::Shed(_)
                | ProposalOutcome::NotLeader(_)
                | ProposalOutcome::Failed(_)
                | ProposalOutcome::Expired(_) => {
                    replication.stats.rejected += 1;
                }
                ProposalOutcome::Answered {
                    outcome: ApplyOutcome::Refused(_),
                    ..
                } => replication.stats.rejected += 1,
                ProposalOutcome::Answered { .. } => {}
            }
        }
        let (client, id, index, end) = (meta.client, meta.id, meta.index, meta.end);
        let committed = matches!(
            &outcome,
            ProposalOutcome::Answered {
                outcome: ApplyOutcome::Applied(_) | ApplyOutcome::Duplicate(_),
                ..
            }
        );
        // a committed write mints a token naming where it committed
        let token = match (&outcome, group) {
            (
                ProposalOutcome::Answered {
                    outcome: ApplyOutcome::Applied(_) | ApplyOutcome::Duplicate(_),
                    index: committed,
                },
                Some(group),
            ) => Some(SessionToken {
                cluster: self.map.get().cluster.unwrap_or_default(),
                table: table.table_id(),
                tablet,
                group,
                index: *committed,
            }),
            _ => None,
        };
        let response = match outcome {
            ProposalOutcome::Answered {
                outcome: ApplyOutcome::Applied(result) | ApplyOutcome::Duplicate(result),
                ..
            } => D::write_response(table, id, index, end, result),
            // a try of an object write committed or was refused before under another payload:
            // said so to the object layer, which alone writes these tables (F86)
            ProposalOutcome::Answered {
                outcome: ApplyOutcome::Reused(result),
                ..
            } => D::ClientType::failed(
                table,
                id,
                index,
                end,
                ResponseError::new(
                    ErrorCode::IdentityReused,
                    if result.ok { "applied" } else { "refused" }.to_string(),
                ),
            ),
            ProposalOutcome::Answered {
                outcome: ApplyOutcome::Refused(msg),
                ..
            } => D::ClientType::failed(
                table,
                id,
                index,
                end,
                ResponseError::new(ErrorCode::Internal, msg),
            ),
            ProposalOutcome::Shed(msg) => D::ClientType::failed(
                table,
                id,
                index,
                end,
                ResponseError::new(ErrorCode::Shedding, msg),
            ),
            ProposalOutcome::NotLeader(msg) => D::ClientType::failed(
                table,
                id,
                index,
                end,
                ResponseError::new(ErrorCode::NotLeader, msg),
            ),
            ProposalOutcome::Unknown(msg) => D::ClientType::failed(
                table,
                id,
                index,
                end,
                ResponseError::new(ErrorCode::OutcomeUnknown, msg),
            ),
            ProposalOutcome::Failed(msg) => D::ClientType::failed(
                table,
                id,
                index,
                end,
                ResponseError::new(ErrorCode::Unavailable, msg),
            ),
            ProposalOutcome::Expired(msg) => D::ClientType::failed(
                table,
                id,
                index,
                end,
                ResponseError::new(ErrorCode::IdentityExpired, msg),
            ),
        };
        meta.stamps.mark_exec_done();
        let span = meta.span.clone();
        // the fixture's lost response: the write committed and applied, and its answer goes
        // nowhere, which is what a retry under the same identity has to recover from
        if committed {
            if let Some(replication) = self.replication.as_mut() {
                if replication.drop_replies > 0 {
                    replication.drop_replies -= 1;
                    event!(Level::WARN, msg = "dropping a committed write's reply, as the fixture asked", id = %id, index);
                    return Ok(());
                }
            }
        }
        // the token rides the answer to a client that asked for one, and the answer head to a
        // peer that forwarded the write
        // a committed write that hopped names its leader beside its token (F74)
        let leader = leader.filter(|_| token.is_some());
        self.reply_with_token(
            client,
            id,
            meta.read.attempt,
            span,
            meta.stamps,
            response,
            token,
            leader,
        )
        .await
    }

    /// Answer a replication request a peer sent this shard
    ///
    /// # Arguments
    ///
    /// * `origin` - The peer
    /// * `head` - The request's fixed fields
    /// * `payload` - Its payload
    /// * `version` - The wire version the payload is encoded at
    /// * `reply` - Where the answer goes
    pub(super) fn handle_replication(
        &mut self,
        origin: NodeId,
        head: ReplicateRequestHead,
        payload: Vec<u8>,
        version: u8,
        reply: kanal::AsyncSender<ReplicateReply>,
    ) {
        let group = GroupId(head.group);
        let node = self.node_id();
        let Some(replication) = self.replication.as_ref() else {
            let _ = reply.try_send(ReplicateReply::error(
                head.id,
                "this node hosts no tablet groups",
            ));
            return;
        };
        // a request from a peer is the peer speaking, which a hop to it is judged by
        // ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md))
        replication.network.heard_from(origin);
        // whether a retired copy is gone is asked of a shard that may not host the group at all
        // ([F45](../../../../docs/src/features/replica-migration.md))
        if head.kind == ReplicateKind::Retired {
            let gone = !replication.groups.contains_key(&group)
                && !replication.retired.contains_key(&group);
            let _ = reply.try_send(encode_reply(head.id, &gone));
            return;
        }
        let Some(slot) = replication.groups.get(&group) else {
            let _ = reply.try_send(ReplicateReply::error(
                head.id,
                format!("group {group} is not hosted on this shard"),
            ));
            return;
        };
        // and the member that sent it, the group's copy on its node, is alive however long its
        // answers to this shard's own requests take (item 284)
        if let Some(sender) = slot.spec.members.iter().find(|member| member.node == origin) {
            replication.network.heard_from_member(*sender);
        }
        // a copy whose start stalled has no handle and never will until it is repaired, and
        // answers what its repair asks of it - the snapshot, its quarantine, how far it
        // applied and its digest - from what the loop holds
        // ([Resolved #160](../../../../docs/src/appendix/resolved/unreadable-partition-stalls-one-copy.md))
        let answers_stalled = slot.start_failed
            && matches!(
                head.kind,
                ReplicateKind::Snapshot
                    | ReplicateKind::Quarantine
                    | ReplicateKind::Applied
                    | ReplicateKind::Digest
            );
        let raft = slot.raft.clone();
        if raft.is_none() && !answers_stalled {
            let _ = reply.try_send(ReplicateReply::error(
                head.id,
                format!("group {group} is still starting"),
            ));
            return;
        }
        // a snapshot rpc is the receiver's: judged on the loop against what it holds
        // ([F43](../../../../docs/src/features/node-recovery.md))
        if head.kind == ReplicateKind::Snapshot {
            self.handle_snapshot_rpc(origin, head, payload, version, reply);
            return;
        }
        // a quarantine is the holding shard's to persist, on the loop, and answered once it is
        // ([F44](../../../../docs/src/features/repair.md))
        if head.kind == ReplicateKind::Quarantine {
            match postcard::from_bytes::<crate::server::control::repair::QuarantineAction>(&payload)
            {
                Ok(action) => {
                    let tx = self.shard_local_tx.clone();
                    glommio::spawn_local(async move {
                        let (done_tx, done) = oneshot::channel();
                        let _ = tx
                            .send(ServerMsg::Quarantine {
                                group,
                                action,
                                reply: Some(done_tx),
                            })
                            .await;
                        let answer = match done.await {
                            Ok(Ok(())) => encode_reply(head.id, &()),
                            Ok(Err(error)) => ReplicateReply::error(head.id, error),
                            Err(_) => ReplicateReply::error(
                                head.id,
                                "the quarantine was dropped".to_string(),
                            ),
                        };
                        let _ = reply.send(answer).await;
                    })
                    .detach();
                }
                Err(error) => {
                    let _ = reply.try_send(ReplicateReply::error(
                        head.id,
                        format!("decoding a quarantine: {error}"),
                    ));
                }
            }
            return;
        }
        // whether this copy may lead now: not while its node is under the append reserve
        // ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md))
        // or its links are slow, nor while it still applies more than the lag of what it was told
        // committed ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md))
        if head.kind == ReplicateKind::MayLead {
            let disk_low = replication.disk_low.is_some();
            let links_impaired = replication.links_impaired;
            // what this copy applied, and the most it was told committed: the leader's commit runs
            // past what this copy's log holds until it is fed
            let applied = slot.state.borrow().applied_index();
            let committed = raft.as_ref().map_or(0, |raft| {
                let receiver = raft.metrics();
                let metrics = receiver.borrow_watched();
                std::cmp::max(
                    metrics.local_committed.as_ref().map_or(0, |log_id| log_id.index),
                    metrics.cluster_committed.as_ref().map_or(0, |log_id| log_id.index),
                )
            });
            let may = may_lead(disk_low, links_impaired, applied, committed);
            // a copy refused for its backlog alone says so, the line a stalled lab run looks for
            if !may && !disk_low && !links_impaired {
                event!(Level::INFO, msg = "a copy still applying what it was told committed may not lead", group = %group, applied, committed);
            }
            let _ = reply.try_send(encode_reply(head.id, &may));
            return;
        }
        // how far this copy has applied is answered from what the loop holds
        // ([F45](../../../../docs/src/features/replica-migration.md))
        if head.kind == ReplicateKind::Applied {
            let applied = slot
                .state
                .borrow()
                .applied
                .as_ref()
                .map_or(0, |log_id| log_id.index);
            let _ = reply.try_send(encode_reply(head.id, &applied));
            return;
        }
        // a digest is answered from what the loop holds
        // ([F44](../../../../docs/src/features/repair.md))
        if head.kind == ReplicateKind::Digest {
            let answer = match <[u8; 16]>::try_from(payload.as_slice()) {
                Ok(bytes) => encode_reply(
                    head.id,
                    &slot.state.borrow().digest_of(Uuid::from_bytes(bytes)),
                ),
                Err(_) => ReplicateReply::error(
                    head.id,
                    "a digest request names no operation".to_string(),
                ),
            };
            let _ = reply.try_send(answer);
            return;
        }
        // everything else is the handle's
        let Some(raft) = raft else {
            let _ = reply.try_send(ReplicateReply::error(
                head.id,
                format!("group {group} is still starting"),
            ));
            return;
        };
        let network = replication.network.clone();
        // the gate a hopped write passes into openraft through, the same one this shard's own
        // writes to the group take ([Resolved #129](../../../../docs/src/appendix/resolved/overload-sheds.md))
        let gate = slot.gate.clone();
        let disk_low = replication.disk_low;
        let me = slot.spec.me(node);
        let deadline = Duration::from_millis(u64::from(head.deadline_ms.max(1)));
        let all =
            self.map.get().write_consistency == crate::server::conf::cluster::Consistency::All;
        // what a vote request is judged against before openraft sees it: whether this copy's
        // log is in memory, whether this node has started before, and how long the copy has
        // been up empty
        let volatile = slot.store.is_volatile();
        let restarted = slot.held_before;
        // and the floor a durable copy whose log was lost is held to
        // ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md))
        let floor = replication
            .floors
            .get(&group)
            .map(|floor| floor.floor.clone());
        let up_for = slot
            .up_since
            .map_or(Duration::ZERO, |since| since.elapsed());
        let _ = origin;
        // this copy's state, which a proposal's wait for its own apply reads
        let state = slot.state.clone();
        // when the request reached this shard, which an empty append's answer is timed from (F99)
        let arrived = Instant::now();
        glommio::spawn_local(async move {
            let answer = match head.kind {
                ReplicateKind::AppendEntries => match postcard::from_bytes::<openraft::raft::AppendEntriesRequest<DataConfig>>(&payload) {
                    // a node under the append reserve takes no more entries into a durable log:
                    // the leader sees an append that failed and tries again later, the group
                    // commits on its other voters, and this copy follows its leader's heartbeats
                    // and serves what it holds until there is space again, rather than filling
                    // the disk and stopping ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md))
                    Ok(rpc) if disk_low.is_some() && !volatile && !rpc.entries.is_empty() => ReplicateReply::error(
                        head.id,
                        "append_entries: this node's storage is under the append reserve; it takes no entries until there is space".to_string(),
                    ),
                    Ok(rpc) => {
                        // an empty append is a strong read's round or a heartbeat, and how long
                        // this copy took to answer one is counted from its arrival (F99)
                        let empty = rpc.entries.is_empty();
                        match raft.append_entries(rpc).await {
                            Ok(response) => {
                                if empty {
                                    network.note_round_answered(arrived.elapsed());
                                }
                                encode_reply(head.id, &response)
                            }
                            Err(error) => ReplicateReply::error(head.id, format!("append_entries: {error}")),
                        }
                    }
                    Err(error) => ReplicateReply::error(head.id, format!("decoding append_entries: {error}")),
                },
                // a vote, or a pre-vote asking whether one would be granted, judged by the same rules
                // ([Resolved #144](../../../../docs/src/appendix/resolved/post-heal-elections.md))
                ReplicateKind::Vote | ReplicateKind::PreVote => match postcard::from_bytes::<openraft::raft::VoteRequest<DataConfig>>(&payload) {
                    Ok(rpc) => {
                        // an empty volatile copy that forgot what it acknowledged grants
                        // nothing for the grace, so it cannot elect a candidate missing what it
                        // committed ([Resolved #142](../../../../docs/src/appendix/resolved/volatile-amnesiac-vote.md)),
                        // and nothing to a candidate as empty as itself for longer, so two
                        // members that lost their memory at once cannot elect each other over
                        // a survivor that kept it
                        // ([Resolved #109](../../../../docs/src/appendix/resolved/volatile-majority-loss.md)).
                        // the grace is four leases, twice the window a failover takes, so the
                        // members that kept their memory have elected among themselves before
                        // this copy grants anything; it was two of the old double leases, the
                        // same four bases ([F62](../../../../docs/src/features/failover-window.md))
                        let (own_last, own_vote, grace) = {
                            let metrics = raft.metrics();
                            let metrics = metrics.borrow_watched();
                            (
                                metrics.last_log_index,
                                metrics.vote.clone(),
                                Duration::from_millis(raft.config().election_timeout_max * 4),
                            )
                        };
                        let candidate_last = rpc.last_log_id.as_ref().map(|log_id| log_id.index);
                        if !grants_to_empty_candidate(volatile, restarted, own_last, candidate_last, up_for, grace) {
                            event!(Level::WARN, msg = "a volatile copy that lost its memory refused a vote", group = %group, candidate = %rpc.vote, candidate_last = ?rpc.last_log_id, up_for = ?up_for);
                            let refused = openraft::raft::VoteResponse::<DataConfig>::new(own_vote, None, false);
                            encode_reply(head.id, &refused)
                        } else if !grants_above_floor(floor.as_ref(), own_last, rpc.last_log_id.as_ref()) {
                            // a durable copy whose log was lost grants nothing below what it
                            // held, so it cannot elect a leader missing what it acknowledged
                            // ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md))
                            event!(Level::WARN, msg = "a copy below its floor refused a candidate behind it", group = %group, candidate = %rpc.vote, floor = ?floor, candidate_last = ?rpc.last_log_id);
                            let refused = openraft::raft::VoteResponse::<DataConfig>::new(own_vote, None, false);
                            encode_reply(head.id, &refused)
                        } else {
                            // a pre-vote never persists a vote or moves this copy's term
                            let answered = if head.kind == ReplicateKind::PreVote {
                                raft.pre_vote(rpc).await
                            } else {
                                raft.vote(rpc).await
                            };
                            match answered {
                                Ok(response) => encode_reply(head.id, &response),
                                Err(error) => ReplicateReply::error(head.id, format!("{}: {error}", head.kind.name())),
                            }
                        }
                    }
                    Err(error) => ReplicateReply::error(head.id, format!("decoding {}: {error}", head.kind.name())),
                },
                // the lead handed to this member, or to another it is told about
                // ([F45](../../../../docs/src/features/replica-migration.md))
                // a transfer is taken whatever this node's space: one refused leaves its leader
                // forwarding every write and sending no heartbeat until an election, and a node
                // under the append reserve hands the lead on again at its next check; the
                // handback asks `MayLead` first so it seldom comes to that
                // ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md))
                ReplicateKind::TransferLeader => match postcard::from_bytes(&payload) {
                    Ok(request) => match raft.handle_transfer_leader(request).await {
                        Ok(response) => encode_reply(head.id, &response),
                        Err(error) => ReplicateReply::error(head.id, format!("transfer_leader: {error}")),
                    },
                    Err(error) => ReplicateReply::error(head.id, format!("decoding transfer_leader: {error}")),
                },
                ReplicateKind::Propose => match Command::decode(&payload) {
                    Ok(command) => {
                        // one hop only: a proposal that arrived here is not forwarded again
                        let outcome = propose_through(Some(&raft), &network, &state, &gate, disk_low, group, me, command, deadline, false, all, &std::cell::Cell::new(None)).await;
                        encode_reply(head.id, &outcome)
                    }
                    Err(error) => ReplicateReply::error(head.id, format!("decoding a proposal: {error}")),
                },
                // a snapshot rpc and a digest are judged on the loop, so they are answered before this task
                ReplicateKind::Snapshot
                | ReplicateKind::Digest
                | ReplicateKind::Quarantine
                | ReplicateKind::Applied
                | ReplicateKind::Retired
                | ReplicateKind::MayLead => {
                    unreachable!("answered on the loop")
                }
                // some placement groups' state as a linearizable read: the term confirmed as a
                // read barrier confirms it, this copy's own apply through the read's index, then
                // what it holds (F88)
                ReplicateKind::Placement => match postcard::from_bytes::<Vec<PgKey>>(&payload) {
                    Ok(keys) => {
                        let answer = if let Some(quiet) = Lease::quorum_quiet(&raft, &network) {
                            PlacementAnswer::NoQuorum(format!(
                                "{me} leads the group but no quorum of its members' nodes has been heard from for {quiet:?}"
                            ))
                        } else {
                            match raft.get_read_linearizer(ReadPolicy::ReadIndex).await {
                                Ok(linearizer) => match linearizer.await_ready(&raft).await {
                                    Ok(ready) => {
                                        let placed = state.borrow();
                                        PlacementAnswer::Ready {
                                            index: ready.read_log_id().index(),
                                            groups: keys.iter().map(|key| (*key, placed.placement.view(key))).collect(),
                                        }
                                    }
                                    Err(fatal) => PlacementAnswer::NoQuorum(format!("the group stopped: {fatal}")),
                                },
                                Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(forward))) => {
                                    PlacementAnswer::NotLeader(forward.leader_node.or(forward.leader_id))
                                }
                                Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(short))) => {
                                    PlacementAnswer::NoQuorum(short.to_string())
                                }
                                Err(RaftError::Fatal(fatal)) => PlacementAnswer::NoQuorum(format!("the group stopped: {fatal}")),
                            }
                        };
                        encode_reply(head.id, &answer)
                    }
                    Err(error) => ReplicateReply::error(head.id, format!("decoding a placement read: {error}")),
                },
                // a read barrier: confirm leadership inside the lease where lease reads are on
                // and it holds, else with a heartbeat round (F100), and answer the read log id,
                // or say who leads instead. A lapsed lease is answered by name rather than waited
                // out, since its heartbeat round cannot complete
                ReplicateKind::ReadBarrier => {
                    let quiet = Lease::quorum_quiet(&raft, &network);
                    if let Some(quiet) = quiet {
                        let answer = BarrierAnswer::NoQuorum(format!(
                            "{me} leads the group but no quorum of its members' nodes has been heard from for {quiet:?}"
                        ));
                        encode_reply(head.id, &answer)
                    } else if Lease::of(&raft, me) == Lease::Lapsed {
                        let answer = BarrierAnswer::NoQuorum(format!(
                            "the lease of {me} on the group lapsed: no quorum acknowledged it within {:?}",
                            Lease::length(&raft)
                        ));
                        encode_reply(head.id, &answer)
                    } else {
                        match super::reads::linearizer_of(&raft, &network, me).await {
                            Ok(linearizer) => encode_reply(head.id, &BarrierAnswer::Ready(linearizer.read_log_id().clone())),
                            Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(forward))) => {
                                encode_reply(head.id, &BarrierAnswer::NotLeader(forward.leader_node.or(forward.leader_id)))
                            }
                            Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(short))) => {
                                encode_reply(head.id, &BarrierAnswer::NoQuorum(short.to_string()))
                            }
                            Err(RaftError::Fatal(fatal)) => ReplicateReply::error(head.id, format!("read_barrier: {fatal}")),
                        }
                    }
                }
            };
            let _ = reply.send(answer).await;
        })
        .detach();
    }

    /// Act on what a replication link learned
    ///
    /// A replication link is one member's, a slot on a peer node, and its events name the slot,
    /// so each answer and each drop reaches the link it came from and no other
    /// ([F84](../../../../docs/src/features/replication-lane-handoff.md)). An event naming no slot
    /// is not a replication link's, and is ignored.
    ///
    /// # Arguments
    ///
    /// * `event` - The link event
    pub(super) fn handle_replication_link(&mut self, event: LinkEvent) {
        let Some(replication) = self.replication.as_ref() else {
            return;
        };
        match event {
            LinkEvent::Frame {
                node,
                slot: Some(slot),
                head,
                payload,
                ..
            } => {
                let member = ShardAddr::new(node, slot);
                replication
                    .network
                    .answered(member, &head, payload.to_vec());
            }
            LinkEvent::Down {
                node,
                slot: Some(slot),
                reason,
                unsent,
                ..
            } => {
                let member = ShardAddr::new(node, slot);
                replication.network.down(member, &reason, &unsent);
            }
            LinkEvent::Frame { slot: None, .. }
            | LinkEvent::Down { slot: None, .. }
            | LinkEvent::Up { .. } => {}
        }
    }

    /// Ask every group's handle whether its core still runs, on a task of its own, at most once a
    /// second
    ///
    /// openraft's `RaftCore` is a task; one that panics - a debug assertion, say - ends with its
    /// handle still held and its metrics frozen where they were, and nothing else says so. A
    /// question only the core answers comes back `Fatal` from a dead one at once, since the
    /// task it would wait on has finished. The questions go out together on a task the loop
    /// never waits on, and their answers come back as `ServerMsg::CoresProbed`: asked on the loop
    /// one after another after every applied batch, they held it for a round trip a group, up to
    /// [`CORE_PROBE_TIMEOUT`] each for a busy core, and a shard under writes answered no message
    /// meanwhile ([Resolved #352](../../../../docs/src/appendix/resolved/core-probes-off-the-loop.md)).
    /// A dead core is reported within a second and a probe's bound.
    pub(super) fn probe_cores(&mut self) {
        let started = Instant::now();
        let loop_tx = self.shard_local_tx.clone();
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        replication.probe_due = false;
        // a copy that applied past its floor holds what it lost again, and votes as any copy
        // ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md));
        // the floors are the loop's, so they are judged here
        let fed: Vec<GroupId> = replication
            .floors
            .iter()
            .filter(|(group, floor)| {
                replication
                    .groups
                    .get(group)
                    .is_some_and(|slot| slot.state.borrow().applied_index() >= floor.floor.index)
            })
            .map(|(group, _)| *group)
            .collect();
        for group in fed {
            match remove_floor(&replication.wal_dir, group) {
                Ok(()) => {
                    event!(Level::INFO, msg = "a copy was fed past its floor, and votes as any copy again", group = %group);
                    replication.floors.remove(&group);
                }
                Err(error) => {
                    event!(Level::WARN, msg = "a copy's floor could not be removed", group = %group, %error);
                }
            }
        }
        // the handles to ask, each with the start of the core it is a handle to, taken out of the
        // borrow first
        let handles: Vec<(GroupId, Option<Instant>, Raft<DataConfig, GroupMachine<D>>)> = replication
            .groups
            .iter()
            .filter(|(_, slot)| slot.core_dead.is_none())
            .filter_map(|(group, slot)| slot.raft.clone().map(|raft| (*group, slot.up_since, raft)))
            .collect();
        replication.probe_in_flight = true;
        replication.last_probe = Some(started);
        let probes = &mut replication.core_probes;
        probes.probes += 1;
        probes.loop_held_us += u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        // every core asked at once, off the loop: a live core answers in microseconds, a dead one
        // answers `Fatal` at once, and one busy past the bound is neither and is asked again next
        // second. No borrow is held here (glommio polls the task before the call returns)
        glommio::spawn_local(async move {
            let asked = handles.into_iter().map(|(group, since, raft)| async move {
                let answer =
                    glommio::timer::timeout(CORE_PROBE_TIMEOUT, async { Ok(raft.is_initialized().await) }).await;
                match answer {
                    Ok(Err(fatal)) => Some((group, since, fatal.to_string())),
                    _ => None,
                }
            });
            let dead: Vec<(GroupId, Option<Instant>, String)> =
                futures::future::join_all(asked).await.into_iter().flatten().collect();
            let took = started.elapsed();
            // a loop that has stopped has nobody to tell
            let _ = loop_tx.send(ServerMsg::CoresProbed { dead, took }).await;
        })
        .detach();
    }

    /// Record what a probe of the groups' cores found
    ///
    /// A core found dead is marked only if the slot still holds the core the probe asked - its
    /// handle up since the same start, not stopping - so a probe's late verdict never marks a group
    /// rebuilt or restarted since it was asked
    /// ([Resolved #352](../../../../docs/src/appendix/resolved/core-probes-off-the-loop.md)).
    ///
    /// # Arguments
    ///
    /// * `dead` - The groups whose cores answered `Fatal`, each with the start of the core asked
    /// * `took` - How long the probe took from its first question to its last answer
    pub(super) fn cores_probed(&mut self, dead: Vec<(GroupId, Option<Instant>, String)>, took: Duration) {
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        replication.probe_in_flight = false;
        let probes = &mut replication.core_probes;
        probes.longest_us = probes.longest_us.max(u64::try_from(took.as_micros()).unwrap_or(u64::MAX));
        for (group, since, fatal) in dead {
            // the group as it was asked, and still not being stopped
            if replication.stopping_groups.contains(&group) {
                continue;
            }
            let Some(slot) = replication.groups.get_mut(&group) else {
                continue;
            };
            if slot.raft.is_none() || slot.up_since != since || slot.core_dead.is_some() {
                continue;
            }
            event!(Level::ERROR, msg = "a tablet group's core is gone on this shard; the copy serves nothing until the process restarts", group = %group, %fatal);
            slot.core_dead = Some(fatal);
        }
    }

    /// Judge every sealed segment: hand a resolved one to the compactors, delete a purged one
    ///
    /// Segments are handed in generation order and only once: a segment behind an unresolved
    /// one waits, since compacting it first would apply a later write under an earlier one.
    /// A hand-off finds its frames a bounded number of index entries a step: its first step runs
    /// here, the rest from the loop's second inbox, and a sweep never walks one already begun,
    /// so the sweeps after every applied batch do not take a step each. It only tries a walked
    /// hand-off's finish again, which may have waited for a group to apply
    /// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)).
    ///
    /// # Arguments
    ///
    /// * `kinds` - The names this sweep's parts are counted under, by whoever asked for it, in a
    ///   `loop-profile` build alone (O160)
    pub(super) async fn sweep_segments(
        &mut self,
        #[cfg(feature = "loop-profile")] kinds: SweepKinds,
    ) -> Result<(), ServerError> {
        let Some(replication) = self.replication.as_mut() else {
            return Ok(());
        };
        // an attribution build times each part of the sweep, every part on every sweep, so the
        // parts sum to its hold; a part's time includes whatever the executor ran while it awaited
        #[cfg(feature = "loop-profile")]
        let mut part = Instant::now();
        replication.sweep_due = false;
        // the handed segments, which lead the list since segments are handed in generation
        // order: each gone once every group in it purged past it
        let mut deletions = Vec::new();
        for segment in replication.wal.segments() {
            if !segment.sealed || !segment.handed {
                break;
            }
            // handed and compacted: gone once every group in it purged past it
            let compacting = replication
                .compacting
                .get(&segment.generation)
                .is_some_and(|tables| !tables.is_empty());
            let purged = segment.last.iter().all(|(group, last)| {
                replication.groups.get(group).is_none_or(|slot| {
                    slot.state.borrow().checkpoint_index() >= last.index
                        // durably purged: a purge staged but not synced is one a crash
                        // loses, and the entries behind it would be gone with the segment
                        // ([Resolved #151](../../../../docs/src/appendix/resolved/purge-ahead-of-its-marker.md))
                        && slot
                            .store
                            .durable_purged_index()
                            .is_some_and(|purged| purged >= last.index)
                })
            });
            if !compacting && purged {
                deletions.push(segment.generation);
            }
        }
        // a hand-off begun here, or a walked one's finish tried again; one still walking is
        // left to its steps (O200)
        let begins = replication
            .handoff
            .as_ref()
            .is_none_or(super::handoff::Handoff::walked);
        let budget = replication.handoff_step;
        // the segments listed and judged, then the hand-off but its sends, and its sends, apart
        #[cfg(feature = "loop-profile")]
        self.loop_profile.mark(kinds.judge, &mut part);
        let handed = if begins {
            self.hand_off_segments(
                budget,
                #[cfg(feature = "loop-profile")]
                true,
            )?
        } else {
            HandedOff::default()
        };
        #[cfg(feature = "loop-profile")]
        {
            // a step of a hand-off this sweep walked or finished, logged whole if it held the loop
            // long (O222)
            if let Some(probe) = handed.probe {
                probe
                    .end(handed.tally, handed.entries, handed.frames, handed.segments > 0)
                    .log_if_slow("sweep");
            }
            self.loop_profile
                .count(kinds.frames, part.elapsed().saturating_sub(handed.sending));
            self.loop_profile.count(kinds.send, handed.sending);
            self.loop_profile
                .count_value(kinds.segments, handed.segments as u64);
            if handed.segments > 0 {
                self.loop_profile
                    .count_value(kinds.handed_frames, handed.frames as u64);
            }
            part = Instant::now();
        }
        let Some(replication) = self.replication.as_mut() else {
            return Ok(());
        };
        for generation in deletions {
            replication.compacting.remove(&generation);
            if let Err(error) = replication.wal.delete_segment(generation).await {
                event!(
                    Level::WARN,
                    msg = "failed to delete a purged wal segment",
                    generation,
                    ?error
                );
            }
        }
        // the purged segments' removals
        #[cfg(feature = "loop-profile")]
        self.loop_profile.mark(kinds.delete, &mut part);
        // a table with nothing to merge in a segment is done with it, whether others compact it
        // or nothing does (item 258), and its groups' checkpoints move once every segment of it
        // before this one is merged (item 260)
        for (generation, table) in handed.merged_now {
            self.advance_in_order(generation, table);
        }
        #[cfg(feature = "loop-profile")]
        self.loop_profile.mark(kinds.advance, &mut part);
        self.enforce_retention();
        #[cfg(feature = "loop-profile")]
        self.loop_profile.mark(kinds.retention, &mut part);
        Ok(())
    }

    /// Hand resolved sealed segments to the compactors, as far as a budget of index entries goes
    ///
    /// The hand-off in progress is walked on, or the oldest unhanded segment begun once it is
    /// sealed, resolved and not held. A walked hand-off is judged again and finished:
    ///
    /// - each table's frames are sent to its compactor, followed by a nudge to merge;
    /// - the segment is marked handed and its compacting tables recorded.
    ///
    /// All of that happens in this one call, so no compactor's answer can reach the loop before
    /// its table is recorded. With budget left the next segment is begun. Once the budget runs
    /// out mid-walk, one step is queued on the loop's second inbox, which takes the walk on.
    /// A finish that waits for a group to apply is tried again by a later sweep. The compactors'
    /// channels are unbounded, so a send never waits; one fails only once its compactor is gone,
    /// which stops the shard as an awaited send's failure did
    /// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)).
    ///
    /// # Arguments
    ///
    /// * `budget` - How many index entries this call may visit
    /// * `probe` - Whether to read its thread's counters as its first walk or finish begins, for a
    ///   sweep's record of its step, in a `loop-profile` build alone
    ///   ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond))
    ///
    /// # Errors
    ///
    /// Fails if a compactor's channel is closed.
    pub(super) fn hand_off_segments(
        &mut self,
        budget: usize,
        #[cfg(feature = "loop-profile")] probe: bool,
    ) -> Result<HandedOff<D::TableNames>, ServerError> {
        let started = Instant::now();
        let mut handed = HandedOff::default();
        // whether this call walked a hand-off or sent one, which counts as one of its holds
        let mut worked = false;
        let mut left = budget;
        // the compactors' channels, taken once a hand-off is ready to send
        let mut sinks: Option<HashMap<D::TableNames, AsyncSender<CompactionJob>>> = None;
        let Some(replication) = self.replication.as_mut() else {
            return Ok(handed);
        };
        // the thread's counters as the first walk or finish begins, when the caller asked, in a
        // `loop-profile` build (O222)
        #[cfg(feature = "loop-profile")]
        let mut probed: Option<super::handoff::StepProbe> = None;
        loop {
            // the hand-off in progress, or the oldest unhanded segment's, begun once it is
            // sealed, resolved and not held
            let mut handoff = match replication.handoff.take() {
                Some(handoff) => handoff,
                None => {
                    let Some(segment) = replication.wal.next_unhanded() else {
                        break;
                    };
                    if !segment.sealed {
                        break;
                    }
                    // resolved: every group with frames in it applied past them, or is gone
                    let waiting = segment.last.iter().find(|(group, last)| {
                        replication
                            .groups
                            .get(group)
                            .is_some_and(|slot| slot.state.borrow().applied_index() < last.index)
                    });
                    if let Some((group, last)) = waiting {
                        // one group holding the segment, and with it every later one and every
                        // checkpoint on the shard, is said every half minute while it holds
                        note_unresolved(replication, segment.generation, *group, last.index);
                        break;
                    }
                    replication.unresolved = None;
                    // a hold keeps every sealed segment from the compactors, as a backlog would
                    if replication.hold_handoffs {
                        break;
                    }
                    let groups = &replication.groups;
                    super::handoff::Handoff::new(&segment, &|group| hosted_group(groups, group))
                }
            };
            // its frames found, as far as the budget goes
            if !handoff.walked() {
                worked = true;
                #[cfg(feature = "loop-profile")]
                if probe && probed.is_none() {
                    probed = Some(super::handoff::StepProbe::begin());
                }
                let groups = &replication.groups;
                let walked = handoff.walk(
                    &replication.wal,
                    &|group| hosted_group(groups, group),
                    &mut left,
                );
                // what the walk did, in an attribution build (O222)
                #[cfg(feature = "loop-profile")]
                handed.tally.absorb(&handoff.take_tally());
                if !walked {
                    // the rest from the loop's second inbox, one step queued at a time
                    replication.handoff = Some(handoff);
                    if !replication.handoff_queued {
                        replication.handoff_queued = true;
                        self.idle.push(super::idle::IdleStep::Handoff);
                    }
                    break;
                }
            }
            // a hold set while it walked keeps it from the compactors until released
            if replication.hold_handoffs {
                replication.handoff = Some(handoff);
                break;
            }
            // judged again as it is sent, so it hands what a whole hand-off would now
            #[cfg(feature = "loop-profile")]
            if probe && probed.is_none() {
                probed = Some(super::handoff::StepProbe::begin());
            }
            let generation = handoff.generation();
            let groups = &replication.groups;
            let finish = handoff.finish(&replication.wal, &|group| hosted_group(groups, group));
            let tables = match finish {
                super::handoff::Finish::Ready(tables) => tables,
                // a group's apply fell short of the segment since it was begun, as a repair's
                // restart brings it back to the install's boundary: a later sweep tries again
                super::handoff::Finish::Waiting { group, last } => {
                    note_unresolved(replication, generation, group, last);
                    replication.handoff = Some(handoff);
                    break;
                }
                // a group the segment holds came to be hosted here since: begun again
                super::handoff::Finish::Changed => continue,
            };
            worked = true;
            let sinks = sinks.get_or_insert_with(|| self.tables.compaction_sinks().into_iter().collect());
            // the sends timed apart from the rest of the hand-off
            let sent = Instant::now();
            let mut compacting = HashSet::new();
            for table in tables {
                match sinks.get(&table.table) {
                    Some(sink) if !table.frames.is_empty() => {
                        handed.frames += table.frames.len();
                        compacting.insert(table.table);
                        send_job(
                            sink,
                            table.table,
                            CompactionJob::Segment {
                                path: replication.wal.segment_path(generation),
                                generation,
                                // shared by the job and the clone each run takes, so it comes
                                // back to this thread's room whole once the merge lets it go (O222)
                                frames: std::sync::Arc::new(table.frames),
                                positions: table.positions,
                            },
                        )?;
                        send_job(sink, table.table, CompactionJob::Archives)?;
                    }
                    // a table with no compactor, or no frames, is done with the segment now
                    _ => handed.merged_now.push((generation, table.table)),
                }
            }
            handed.sending += sent.elapsed();
            replication.wal.mark_handed(generation);
            event!(
                Level::DEBUG,
                msg = "handed a wal segment to the compactors",
                generation,
                tables = compacting.len()
            );
            replication.compacting.insert(generation, compacting);
            // a finish that waited on a group waits no more
            replication.unresolved = None;
            handed.segments += 1;
            // the next segment judged by the next sweep, or here while the budget lasts
            replication.sweep_due = true;
            if left == 0 {
                break;
            }
        }
        // what the hand-offs did, and the longest any held the loop, in every build
        if worked {
            let held = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
            let stats = &mut replication.handoffs;
            stats.steps += 1;
            stats.segments += handed.segments as u64;
            stats.frames += handed.frames as u64;
            stats.longest_us = stats.longest_us.max(held);
        }
        // how far its walks went, and its thread's counters for the caller's record, in an
        // attribution build (O222)
        #[cfg(feature = "loop-profile")]
        {
            handed.entries = budget.saturating_sub(left);
            handed.probe = probed;
        }
        Ok(handed)
    }

    /// Take one step of a sealed segment's hand-off on the loop's second inbox
    ///
    /// The step walks the hand-off on by [`super::idle::HANDOFF_STEP`] index entries, or a test's
    /// fewer, finishes it once walked, and begins the next segment's while the budget lasts. A
    /// table with nothing to merge in a segment it finished is done with it now (item 258)
    /// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)).
    ///
    /// # Errors
    ///
    /// Fails if a compactor's channel is closed.
    pub(super) fn handoff_step(&mut self) -> Result<(), ServerError> {
        // the step's whole hold, and its thread's counters as it began, in a `loop-profile` build
        // (O222)
        #[cfg(feature = "loop-profile")]
        let probe = super::handoff::StepProbe::begin();
        let Some(replication) = self.replication.as_mut() else {
            return Ok(());
        };
        // this step was the one queued, so the next may be queued behind it
        replication.handoff_queued = false;
        let budget = replication.handoff_step;
        let handed = self.hand_off_segments(
            budget,
            #[cfg(feature = "loop-profile")]
            false,
        )?;
        // a table with nothing to merge in a finished segment is done with it (items 258 and 260)
        #[cfg(feature = "loop-profile")]
        let (segments, frames, entries, tally) = (handed.segments, handed.frames, handed.entries, handed.tally);
        for (generation, table) in handed.merged_now {
            self.advance_in_order(generation, table);
        }
        // the step whole, the frames of the segments it finished, and what it did (O222)
        #[cfg(feature = "loop-profile")]
        {
            let record = probe.end(tally, entries, frames, segments > 0);
            self.loop_profile.count("step:handoff", record.held);
            if segments > 0 {
                self.loop_profile
                    .count_value("count:handoff-frames", frames as u64);
            }
            self.record_handoff_step(&record);
        }
        Ok(())
    }

    /// Count a step of the loop's second inbox's hand-off by what it did, and log it whole if it
    /// held the loop long, in a `loop-profile` build alone
    /// ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond))
    ///
    /// Its hold is counted under `handoff:finish`, `handoff:faulted` or `handoff:clean`, its
    /// faults under `count:handoff-faults` and the 2 MiB regions of a list its pushes reached first
    /// under `count:handoff-regions`, each only when it took any.
    ///
    /// # Arguments
    ///
    /// * `record` - The step
    #[cfg(feature = "loop-profile")]
    fn record_handoff_step(&mut self, record: &super::handoff::StepRecord) {
        // its hold by what it did
        self.loop_profile.count(record.kind(), record.held);
        // its faults, and the regions of a list its pushes reached first
        let faults = record.events.faults();
        if faults > 0 {
            self.loop_profile.count_value("count:handoff-faults", faults);
        }
        if record.tally.regions > 0 {
            self.loop_profile
                .count_value("count:handoff-regions", u64::from(record.tally.regions));
        }
        // a slow one whole, for the join with a kernel trace of its thread
        record.log_if_slow("step");
    }

    /// Force the groups pinning the oldest sealed segments past them once the budget is passed
    ///
    /// The entries budget is a preference and the bytes budget is a bound
    /// ([Q9](../../../../docs/src/distributed/protocol.md)): when the sealed segments still on
    /// disk hold more than `retained_bytes`, every group with frames in the oldest of them is
    /// asked to snapshot and purge through its last entry there, so the next sweep can delete
    /// them. A member behind the forced purge point falls to the snapshot path; nothing pins
    /// the leader's log for a follower ([F43](../../../../docs/src/features/node-recovery.md)).
    ///
    /// A group a member is taking a snapshot of is passed over while the sealed bytes are within
    /// `retained_bytes` and `hold_bytes` together: purging it would take the entries after the
    /// snapshot's boundary, and the member would be sent another snapshot when its install ended
    /// ([cluster testing, round 14](../../../../docs/src/cluster-testing/correctness.md#15-round-14)).
    fn enforce_retention(&mut self) {
        // the budget and the allowance past it for snapshots in flight
        let (budget, hold) = self.conf.cluster.as_ref().map_or((u64::MAX, 0), |cluster| {
            (
                cluster.replication.retained_bytes,
                cluster.replication.hold_bytes,
            )
        });
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        let sealed: Vec<_> = replication
            .wal
            .segments()
            .into_iter()
            .filter(|segment| segment.sealed)
            .collect();
        let total: u64 = sealed.iter().map(|segment| segment.bytes).sum();
        if total <= budget {
            return;
        }
        // a held group is forced too once the allowance is spent
        let spares_held = retention_spares_held(total, budget, hold);
        let holds = replication.network.snapshot_holds();
        let mut held = total;
        // the oldest segments, until what is left fits the budget, and each group to force with
        // the furthest entry any of them needs it purged through
        let mut forced = 0u64;
        let mut passed = 0u64;
        let mut to_force: HashMap<GroupId, (u64, u64, u64, u64, bool)> = HashMap::new();
        for segment in &sealed {
            if held <= budget {
                break;
            }
            held = held.saturating_sub(segment.bytes);
            for (group, last) in &segment.last {
                let Some(slot) = replication.groups.get(group) else {
                    continue;
                };
                let (checkpoint, purged) = {
                    let state = slot.state.borrow();
                    (
                        state.checkpoint_index(),
                        slot.store.purged_index().unwrap_or(0),
                    )
                };
                // a group not yet compacted past the segment cannot purge it; one purged past
                // it already is not what pins it
                if checkpoint < last.index || purged >= last.index {
                    continue;
                }
                // a member taking a snapshot of this group needs the entries past its boundary
                let taking = holds.held(*group);
                if taking && spares_held {
                    passed += 1;
                    continue;
                }
                // only as far as the segments dropped need: the entries after them stay for the
                // members the budget does not have to drop
                let entry = to_force
                    .entry(*group)
                    .or_insert((last.index, segment.generation, checkpoint, purged, taking));
                if last.index > entry.0 {
                    *entry = (last.index, segment.generation, checkpoint, purged, taking);
                }
            }
        }
        // each group once a sweep, and not again while its last force is in flight: a sweep runs
        // every few seconds, and asking every time for every segment was hundreds of triggers a
        // second on the lab ([#192](../../../../docs/src/appendix/resolved/forced-build-deferred.md))
        for (group, (through, generation, checkpoint, purged, taking)) in to_force {
            let Some(raft) = replication.groups.get(&group).and_then(|slot| slot.raft.clone())
            else {
                continue;
            };
            if !holds.force(group) {
                continue;
            }
            forced += 1;
            event!(
                Level::WARN,
                msg = "the retention budget is passed; forcing a group past a sealed segment",
                group = %group,
                generation,
                checkpoint,
                purged,
                through,
                lag = checkpoint.saturating_sub(purged),
                held_bytes = total,
                budget,
                taking,
            );
            let holds = holds.clone();
            glommio::spawn_local(async move {
                // the snapshot first, so the purge has one to stop at; the holds let it through
                let _ = raft.trigger().snapshot().await;
                let _ = raft.trigger().purge_log(through).await;
                // the build and the purge are queued behind whatever the group is doing, so the
                // force stays in flight for a moment after them before the sweep may ask again
                glommio::timer::sleep(std::time::Duration::from_secs(1)).await;
                holds.forced_done(group);
            })
            .detach();
        }
        replication.snapshots.forced += forced;
        replication.snapshots.forced_held += passed;
    }

    /// Note that a table's compactor finished a segment
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `generation` - The segment
    pub(super) fn handle_segment_compacted(&mut self, table: D::TableNames, generation: u64) {
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        if let Some(tables) = replication.compacting.get_mut(&generation) {
            tables.remove(&table);
        }
        self.advance_in_order(generation, table);
    }

    /// Mark a chunk of a compacted segment's partitions evictable, and queue the rest a chunk a
    /// step of the second inbox
    ///
    /// A segment of the cell's held about 8,800 partitions, and marked in one message they held a
    /// Zen1 shard's loop about 4 ms (O159). A chunk is [`super::idle::MARK_STEP`] partitions, so a
    /// small segment is marked at once and a large one between the loop's messages. Each partition
    /// is judged evictable against the generation when its step runs, as one marked a message later
    /// always was, so a partition written again meanwhile is left resident.
    ///
    /// # Arguments
    ///
    /// * `table` - The table the partitions belong to
    /// * `generation` - The newest generation compacted
    /// * `partitions` - The partitions still to mark
    pub(super) fn mark_evictable_step(
        &mut self,
        table: D::TableNames,
        generation: u64,
        mut partitions: Vec<u64>,
    ) {
        // the chunk this step marks, and the rest for a later one
        let rest = if partitions.len() > super::idle::MARK_STEP {
            partitions.split_off(super::idle::MARK_STEP)
        } else {
            Vec::new()
        };
        // counted for a test of the steps a large segment takes
        crate::server::faults::count_marking_step(partitions.len());
        self.tables.mark_evictable(table, generation, partitions);
        // the rest wait behind whatever the second inbox already holds
        if !rest.is_empty() {
            self.idle.push(super::idle::IdleStep::MarkEvictable {
                table,
                generation,
                partitions: rest,
            });
        }
    }

    /// Move a table's checkpoints for a segment it is done with, once it is done with every one before it
    ///
    /// The shard learns a table is done with a segment from its compactor, or at the hand-off
    /// when the table has nothing to merge there. The second comes while an earlier segment's
    /// merge may still be queued or waiting to be tried again, and a checkpoint moved past that
    /// segment names frames the archives do not hold: a crash then loses them, since the start
    /// skips every frame at or below the checkpoint as merged, and a cut names a boundary past
    /// them ([Resolved #260](../../../../docs/src/appendix/resolved/checkpoint-in-segment-order.md)).
    /// So a segment's advance waits while any earlier segment of the table is compacting, and
    /// the advances that waited go in segment order once it is not.
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    /// * `table` - The table that is done with it
    fn advance_in_order(&mut self, generation: u64, table: D::TableNames) {
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        // queued behind whatever the table still waits on
        replication
            .done_with
            .entry(table)
            .or_default()
            .insert(generation);
        loop {
            let Some(replication) = self.replication.as_mut() else {
                return;
            };
            // the oldest segment the table is done with, if no earlier one is still compacting
            let next = replication
                .done_with
                .get(&table)
                .and_then(BTreeSet::first)
                .copied();
            let Some(next) = next else {
                replication.done_with.remove(&table);
                return;
            };
            let behind = replication
                .compacting
                .iter()
                .any(|(earlier, tables)| *earlier < next && tables.contains(&table));
            if behind {
                return;
            }
            // taken off the queue, then its checkpoints moved
            if let Some(waiting) = replication.done_with.get_mut(&table) {
                waiting.remove(&next);
            }
            self.advance_checkpoints(next, table);
        }
    }

    /// Move the checkpoint of every group of a table with frames in a segment to its last entry there
    ///
    /// Only [`Self::advance_in_order`] calls this: a table's checkpoints move in segment order.
    ///
    /// # Arguments
    ///
    /// * `generation` - The segment
    /// * `table` - The table that is done with it
    fn advance_checkpoints(&mut self, generation: u64, table: D::TableNames) {
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        // an attribution build times each part of a compacted segment's hold (O159)
        #[cfg(feature = "loop-profile")]
        let started = std::time::Instant::now();
        let Some(segment) = replication
            .wal
            .segments()
            .into_iter()
            .find(|segment| segment.generation == generation)
        else {
            return;
        };
        #[cfg(feature = "loop-profile")]
        let started = {
            self.loop_profile.count("compacted:segment", started.elapsed());
            std::time::Instant::now()
        };
        let mut moved = false;
        for (group, last) in &segment.last {
            let Some(slot) = replication.groups.get(group) else {
                continue;
            };
            if slot.table != table {
                continue;
            }
            let mut state = slot.state.borrow_mut();
            // a checkpoint held for a repair stream stays where the stream was judged against
            // ([F44](../../../../docs/src/features/repair.md))
            if state.checkpoint_held() {
                continue;
            }
            // a declared table's index is kept at apply, so its group never checkpoints past what it
            // applied: a segment re-handed after an install merges before its replay puts the entry,
            // and a checkpoint past the replay would lose the entry to a crash (F164)
            let last = if table.declares_order() && state.applied_index() < last.index {
                match state.applied.clone() {
                    Some(applied) => applied,
                    None => continue,
                }
            } else {
                last.clone()
            };
            if state.checkpoint_index() < last.index {
                state.checkpoint = Some(last.clone());
                // the membership as of the checkpoint, not the one applied since it
                // ([F45](../../../../docs/src/features/replica-migration.md))
                state.checkpoint_membership = state.membership_at(last.index);
                // and the placement state as of it, which its sidecar carries (F88)
                state.fold_placement();
                state.checkpoint_durable = false;
                moved = true;
            }
        }
        #[cfg(feature = "loop-profile")]
        {
            self.loop_profile.count("compacted:move", started.elapsed());
            self.loop_profile.count_value("count:segment-groups", segment.last.len() as u64);
        }
        if moved {
            replication.checkpoint_dirty = true;
            self.write_checkpoint();
        }
        if let Some(replication) = self.replication.as_mut() {
            replication.sweep_due = true;
        }
    }

    /// Capture every persistent group's checkpoint and retry entries, stage the retry sidecar, write
    /// the checkpoint file and promote the sidecar, on a task of its own
    ///
    /// The staged sidecar goes first and replaces `retries.bin` only once the checkpoint file
    /// landed: a crash before the checkpoint leaves `retries.bin` describing the checkpoint on
    /// disk, and one after it leaves the staged file describing it, which the open settles.
    /// Writing the sidecar in place first left nothing describing the checkpoint on disk after
    /// a crash between the two, and the group opened remembering nothing below it
    /// ([Resolved #115](../../../../docs/src/appendix/resolved/retry-sidecar-crash-window.md)).
    /// The checkpoint counts as durable once the checkpoint file landed and its sidecar was
    /// promoted, which is when the loop hears of it.
    ///
    /// The capture and the sidecar's encoding are the task's, a group a step with the loop let
    /// run between, since a write takes up to 4,096 identities of every group: taken whole on the
    /// loop, with the encoding inside the message by `spawn_local`'s first poll, they held a Zen1
    /// shard's loop 16 ms at every compacted segment (O159). A group's checkpoint and its entries
    /// are read in one borrow, so each pair in the file is one moment's; a move after the write
    /// began marks the checkpoint dirty, so no group is called durable until a write that began
    /// after it lands.
    ///
    /// Returns whether a write was started now; if not, a dirty checkpoint is written by the
    /// next write, which is the version after the one in flight.
    pub(super) fn write_checkpoint(&mut self) -> bool {
        let Some(replication) = self.replication.as_mut() else {
            return false;
        };
        if replication.checkpoint_writing || !replication.checkpoint_dirty {
            return false;
        }
        replication.checkpoint_writing = true;
        replication.checkpoint_dirty = false;
        replication.checkpoint_version += 1;
        let version = replication.checkpoint_version;
        // every persistent group's state, read a group at a time by the write's task
        let sources: Vec<(String, Rc<RefCell<MachineState>>)> = replication
            .groups
            .iter()
            .filter(|(_, slot)| !slot.store.is_volatile())
            .map(|(id, slot)| (id.to_string(), slot.state.clone()))
            .collect();
        let kept = replication.kept.clone();
        let dir = replication.wal.dir();
        let tx = self.shard_local_tx.clone();
        glommio::spawn_local(async move {
            // `spawn_local` polls a task before it returns, inside the message that began the
            // write, so nothing is taken until the loop has gone on
            glommio::executor().yield_now().await;
            // each step's time, for an attribution build's loop profile
            #[cfg(feature = "loop-profile")]
            let mut steps = Vec::new();
            // what every persistent group says its checkpoint is, and what it remembers as of it
            let (file, retries, entries) = capture_checkpoints(
                sources,
                #[cfg(feature = "loop-profile")]
                &mut steps,
            )
            .await;
            let (file, retries) = (Rc::new(file), Rc::new(retries));
            // the capture whole is what a group started from now reads, as it was before the
            // write is on disk
            *kept.borrow_mut() = KeptCheckpoint {
                checkpoint: file.clone(),
                retries: retries.clone(),
            };
            // the sidecar's bytes, a group a step, then staged, the checkpoint that names it
            // written, and the sidecar promoted
            let outcome = match encode_sidecar(
                &retries,
                entries,
                #[cfg(feature = "loop-profile")]
                &mut steps,
            )
            .await
            {
                Ok(bytes) => match Retries::stage_encoded(&dir, bytes).await {
                    Ok(()) => {
                        // the fixture's point between the staged sidecar and the checkpoint
                        crash_point::hit(CrashPoint::SidecarWritten);
                        match file.write(&dir).await {
                            Ok(()) => Retries::promote(&dir).await.map_err(|error| {
                                format!("the retry sidecar could not be promoted: {error}")
                            }),
                            Err(error) => Err(error.to_string()),
                        }
                    }
                    Err(error) => Err(format!("the retry sidecar could not be staged: {error}")),
                },
                Err(error) => Err(format!("the retry sidecar could not be encoded: {error}")),
            };
            let _ = tx
                .send(ServerMsg::CheckpointWritten {
                    version,
                    outcome,
                    #[cfg(feature = "loop-profile")]
                    steps,
                })
                .await;
        })
        .detach();
        true
    }

    /// Note that a checkpoint write landed, so the groups it covered may snapshot
    ///
    /// # Arguments
    ///
    /// * `version` - Which write
    /// * `outcome` - Whether it landed
    pub(super) fn handle_checkpoint_written(
        &mut self,
        version: u64,
        outcome: Result<(), String>,
        #[cfg(feature = "loop-profile")] steps: Vec<Duration>,
    ) -> Result<(), ServerError> {
        // each step the write's task took on this shard's thread, in an attribution build (O159)
        #[cfg(feature = "loop-profile")]
        for step in steps {
            self.loop_profile.count("checkpoint:step", step);
        }
        let Some(replication) = self.replication.as_mut() else {
            return Ok(());
        };
        replication.checkpoint_writing = false;
        if let Err(error) = outcome {
            return Err(ServerError::GlommioGeneric(format!(
                "the checkpoint file could not be written: {error}"
            )));
        }
        if version == replication.checkpoint_version && !replication.checkpoint_dirty {
            // every group's checkpoint is on disk as it stands, and a group whose checkpoint
            // moved past its last snapshot is asked to build one now: openraft's own policy
            // is judged as entries commit, and a checkpoint that becomes durable after the
            // writes stopped would otherwise never be snapshotted or purged behind
            // ([F43](../../../../docs/src/features/node-recovery.md))
            for slot in replication.groups.values() {
                let moved = {
                    let mut state = slot.state.borrow_mut();
                    state.checkpoint_durable = true;
                    state.checkpoint.is_some() && state.checkpoint != state.snapshot_at
                };
                if moved {
                    if let Some(raft) = slot.raft.clone() {
                        glommio::spawn_local(async move {
                            let _ = raft.trigger().snapshot().await;
                        })
                        .detach();
                    }
                }
            }
        }
        // an install whose state this write carried is durable now, and can be cleaned up
        self.checkpoint_carried_installs(version);
        // a move that happened meanwhile is written next
        self.write_checkpoint();
        Ok(())
    }

    /// What this shard's loop was held by and what waited for it, in a `loop-profile` build alone
    /// ([O140](../../../../docs/src/appendix/optimizations.md))
    fn loop_figures(&self) -> Option<crate::shared::protocol::stats::ShardLoopProfile> {
        #[cfg(feature = "loop-profile")]
        {
            Some(self.loop_profile.figures(self.shard_id))
        }
        #[cfg(not(feature = "loop-profile"))]
        {
            None
        }
    }

    /// What this shard's groups look like, for readiness and the fixture, with what the appends
    /// to each member came to, which no tick's report carries
    /// ([O221](../../../../docs/src/appendix/optimizations.md#o221-a-failing-members-append-reads-its-batch-of-entries-at-every-retry))
    pub(super) fn replication_report(&self) -> ShardReplication {
        // asked for, so timed by no part
        let mut report = self.build_replication_report(&mut ReportParts::default());
        // and the appends each member was sent, summed over the groups, on a cluster node alone
        if let Some(replication) = self.replication.as_ref() {
            report.appends = replication.network.appends_by_member();
        }
        report
    }

    /// What this shard's groups look like, each part of the build marked on `parts`
    ///
    /// A tick's report is timed by its parts in a `loop-profile` build
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
    ///
    /// # Arguments
    ///
    /// * `parts` - Where each part of the build is marked
    fn build_replication_report(&self, parts: &mut ReportParts) -> ShardReplication {
        let Some(replication) = self.replication.as_ref() else {
            return ShardReplication {
                shard: self.shard_id,
                // what it holds of each table, which no group says for it (F182)
                tables: self.table_holdings(),
                // and what each bucket's last reclamation pass found here
                buckets: self.meta_client.buckets(),
                reads: self.read_stats,
                memory_bytes: u64::try_from(*self.memory_usage.borrow()).unwrap_or(u64::MAX),
                archive_map_bytes: u64::try_from(self.table_map.index_bytes()).unwrap_or(u64::MAX),
                table_index_bytes: u64::try_from(self.tables.index_bytes()).unwrap_or(u64::MAX),
                lru_bytes: u64::try_from(self.lru_bytes()).unwrap_or(u64::MAX),
                order: self.table_map.order_stats(),
                key_collisions: crate::server::tables::key_collisions(),
                memory_budget: u64::try_from(self.memory_budget).unwrap_or(u64::MAX),
                // what this shard's clients were answered, which a shard counts whatever it hosts
                queries: self.meter.counters(),
                // and what they cancelled (F75)
                cancels: self.meter.cancels(),
                // and what the node's object executors did with the erasure code (F90)
                codec: self
                    .object_store
                    .get()
                    .map(crate::server::objects::ObjectStore::codec_figures)
                    .unwrap_or_default(),
                // the rows this shard evicted, by what began each pass, and the node's caches of
                // read units (F104)
                evictions: self.evictions,
                // and the writes it shed, by cause, as its thread counted them (item 357)
                write_sheds: crate::server::sheds::figures(),
                // and what its walk pages did, by class (M23)
                scans: self.scan_figures(),
                // and its requests by latency level (F180)
                levels: self.level_figures(),
                cpu: self.walks.cpu(),
                // and what held its loop, in a `loop-profile` build (O140)
                loop_profile: self.loop_figures(),
                object_cache: self
                    .object_store
                    .get()
                    .map(crate::server::objects::ObjectStore::cache_figures)
                    .unwrap_or_default(),
                ..ShardReplication::default()
            };
        };
        // every group's report, then the shard's own figures over them
        let mut groups = Vec::with_capacity(replication.groups.len());
        self.build_group_reports(None, usize::MAX, &mut groups, parts);
        self.finish_replication_report(groups, parts)
    }

    /// What this shard holds of each table, for one that hosts no groups to say it by
    /// ([F182](../../../../docs/src/features/standalone-stats.md))
    ///
    /// Nothing on a cluster node, whose shard has groups to come: these would count it as leading
    /// what it only holds a copy of.
    fn table_holdings(&self) -> Vec<TableHolding> {
        if self.control.is_some() {
            return Vec::new();
        }
        // the hosting deals every table's tablets alike
        let hosted = self.hosting.tablets_per_executor();
        let tablets = hosted.get(self.shard_id).map_or(0, |tablets| *tablets as u64);
        <D::ClientType as QuerySupport>::table_names()
            .iter()
            .filter_map(|name| {
                // a table kept in memory alone has no archives, and holds nothing in them
                let usage = self.table_map.table_usage(D::table_of_id(TableId::of(name))?);
                Some(TableHolding {
                    table: (*name).to_string(),
                    tablets,
                    bytes: usage.bytes,
                    partitions: usage.partitions,
                    chained: usage.chained,
                })
            })
            .collect()
    }

    /// What a group's tablets hold in its table's archives, summed again only once the table's map
    /// changed since the group's last sum
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    ///
    /// # Arguments
    ///
    /// * `slot` - The group
    fn group_usage_of(&self, slot: &Group<D>) -> GroupUsage {
        // the table's counters as they stand, which a group summed before may have summed already
        let version = self.table_map.usage_version(slot.table);
        if let (Some(version), Some((at, usage))) = (version, slot.usage_cache.get()) {
            if at == version {
                return usage;
            }
        }
        // summed in place from the map's counters, and kept against the version summed
        let usage = self.table_map.group_usage(slot.table, &slot.spec.tablets);
        slot.usage_cache.set(version.map(|version| (version, usage)));
        usage
    }

    /// Build the reports of the groups after a cursor, in id order and so many at most, onto a list
    ///
    /// A tick's report is built a step at a time on the loop's second inbox, so many groups a step,
    /// and a report asked for is built whole
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
    /// Returns the last group built when a group is left after it, and nothing once none is.
    ///
    /// # Arguments
    ///
    /// * `after` - The last group built before, or none to start from the first
    /// * `most` - How many groups to build at most
    /// * `groups` - The reports built so far, which these go after
    /// * `parts` - Where each part of the build is marked
    fn build_group_reports(
        &self,
        after: Option<GroupId>,
        most: usize,
        groups: &mut Vec<GroupReport>,
        parts: &mut ReportParts,
    ) -> Option<GroupId> {
        let replication = self.replication.as_ref()?;
        let node = self.node_id();
        // the groups after the cursor, so many at most
        let from = after.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        let chunk: Vec<&Group<D>> = replication
            .groups
            .range((from, std::ops::Bound::Unbounded))
            .map(|(_, slot)| slot)
            .take(most)
            .collect();
        // the bytes, partitions and chains each group's tablets hold in its table's archives,
        // summed in place from the map's counters and again only once they changed (O199)
        let usages: Vec<GroupUsage> = chunk.iter().map(|slot| self.group_usage_of(slot)).collect();
        parts.mark("report:usage");
        groups.extend(chunk.iter().zip(&usages).map(|(slot, usage)| {
                let state = slot.state.borrow();
                // openraft's metrics read where they are, never cloned (O199)
                let receiver = slot.raft.as_ref().map(|raft| raft.metrics());
                let metrics = receiver.as_ref().map(|receiver| receiver.borrow_watched());
                let leader = metrics
                    .as_ref()
                    .and_then(|metrics| metrics.current_leader.clone());
                GroupReport {
                    group: slot.spec.id,
                    table: slot.spec.table,
                    table_name: slot.table_name.clone(),
                    tablets: u32::try_from(slot.spec.tablets.len()).unwrap_or(u32::MAX),
                    tablet_ids: slot.spec.tablets.clone(),
                    members: slot.spec.members.clone(),
                    leader: leader.clone(),
                    is_leader: leader == Some(slot.spec.me(node)),
                    applied: state.applied_index(),
                    committed: metrics
                        .as_ref()
                        .and_then(|metrics| {
                            metrics
                                .cluster_committed
                                .as_ref()
                                .map(|log_id| log_id.index)
                        })
                        .unwrap_or(0),
                    last_log: metrics
                        .as_ref()
                        .and_then(|metrics| metrics.last_log_index)
                        .unwrap_or(0),
                    checkpoint: state.checkpoint_index(),
                    checkpoint_durable: state.checkpoint_durable,
                    purged: slot.store.purged_index().unwrap_or(0),
                    pending_bytes: slot.pending_bytes,
                    volatile: slot.store.is_volatile(),
                    up: slot.raft.is_some() && slot.core_dead.is_none() && state.stalled.is_none(),
                    installing: state.installing,
                    voters: metrics
                        .as_ref()
                        .map(|metrics| metrics.committed_membership_config.voter_ids().collect())
                        .unwrap_or_default(),
                    learner: slot.spec.learner,
                    quarantined: state.quarantined.map(|quarantine| quarantine.reason),
                    bytes: usage.bytes,
                    core_dead: slot.core_dead.clone(),
                    stalled: state.stalled.is_some(),
                    floor: replication
                        .floors
                        .get(&slot.spec.id)
                        .map(|floor| floor.floor.index),
                    term: metrics
                        .as_ref()
                        .map(|metrics| metrics.current_term)
                        .unwrap_or(0),
                    partitions: usage.partitions,
                    chained: usage.chained,
                    writes: replication
                        .writes
                        .get(&slot.spec.id)
                        .copied()
                        .unwrap_or_default(),
                }
            }));
        parts.mark("report:groups");
        // the last group built, if any is left after it
        let last = chunk.last()?.spec.id;
        replication
            .groups
            .range((std::ops::Bound::Excluded(last), std::ops::Bound::Unbounded))
            .next()
            .map(|_| last)
    }

    /// The shard's report over its groups' reports, built: its own figures beside them
    ///
    /// The last part of a tick's report, a step of its own on the loop's second inbox, and of a
    /// report asked for
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
    ///
    /// # Arguments
    ///
    /// * `groups` - Every group's report, in id order
    /// * `parts` - Where each part of the build is marked
    fn finish_replication_report(
        &self,
        groups: Vec<GroupReport>,
        parts: &mut ReportParts,
    ) -> ShardReplication {
        // a shard whose replication closed while its report was built reports its groups alone
        let Some(replication) = self.replication.as_ref() else {
            return ShardReplication {
                shard: self.shard_id,
                groups,
                ..ShardReplication::default()
            };
        };
        // what the records of the stripe groups this shard leads name, and what its drivers did,
        // by pool (F88)
        let mut recovery = self.meta_client.recovered();
        {
            let map = self.map.get();
            // each bucket's stripe table, and the pool it is bound to (F89)
            let stripe_tables: HashMap<TableId, String> = map
                .objects
                .bindings
                .iter()
                .filter_map(|(name, binding)| {
                    let ops = <D::ClientType as QuerySupport>::object_queries(crate::shared::identity::BucketId::of(name))?;
                    Some((TableId::of(ops.stripe_table()), binding.pool.clone()))
                })
                .collect();
            // each group led as its report read it, looked up by its id, since the groups a stepped
            // report built may since have moved (O199)
            for report in groups.iter().filter(|report| report.is_leader) {
                let Some(slot) = replication.groups.get(&report.group) else {
                    continue;
                };
                let state = slot.state.borrow();
                for ((consumer, _), group) in &state.placement.groups {
                    let Some((pool, _)) = map.objects.pool_of_consumer(*consumer) else {
                        continue;
                    };
                    let figures = recovery.entry(pool.to_string()).or_default();
                    for part in &group.record {
                        figures.stale += part.stripes.len() as u64;
                        figures.overflowed += u64::from(part.overflowed);
                    }
                }
                // where its scrubs are, against its pool's requests (F89), under the group's id, so
                // a pool's answer can tell a group no member counts from one counted (item 491)
                if let Some(pool) = stripe_tables.get(&slot.spec.table) {
                    let requests = map.pool_map.scrub_requests_of(pool);
                    recovery
                        .entry(pool.clone())
                        .or_default()
                        .scrub
                        .note_group(report.group, &state.placement.scrub, &requests);
                }
            }
        }
        parts.mark("report:recovery");
        // the bytes the archive maps', the tables' and the WAL's indexes hold
        let archive_map_bytes = u64::try_from(self.table_map.index_bytes()).unwrap_or(u64::MAX);
        let table_index_bytes = u64::try_from(self.tables.index_bytes()).unwrap_or(u64::MAX);
        let wal_index_bytes = u64::try_from(replication.wal.index_bytes()).unwrap_or(u64::MAX);
        parts.mark("report:index");
        // what held its loop, in a `loop-profile` build (O140)
        let loop_profile = self.loop_figures();
        parts.mark("report:profile");
        let report = ShardReplication {
            shard: self.shard_id,
            // each group says what it holds of its table
            tables: Vec::new(),
            recovery,
            // what each bucket holds in the groups this shard leads, and its operations (F93)
            buckets: self.meta_client.buckets(),
            // the node's erasure code figures, as its object store counts them (F90)
            codec: self
                .object_store
                .get()
                .map(crate::server::objects::ObjectStore::codec_figures)
                .unwrap_or_default(),
            // the rows this shard evicted, by what began each pass, and the node's caches of read
            // units (F104)
            evictions: self.evictions,
            // and the writes it shed, by cause, as its thread counted them (item 357)
            write_sheds: crate::server::sheds::figures(),
            // and what its walk pages did, by class (M23)
            scans: self.scan_figures(),
            // and its requests by latency level (F180)
            levels: self.level_figures(),
            cpu: self.walks.cpu(),
            object_cache: self
                .object_store
                .get()
                .map(crate::server::objects::ObjectStore::cache_figures)
                .unwrap_or_default(),
            // the node's object work in flight, read from the store's atomics, and this shard's own
            // object tasks beside it (F108)
            objects: {
                let mut work = self
                    .object_store
                    .get()
                    .map(crate::server::objects::ObjectStore::work)
                    .unwrap_or_default();
                self.meta_client.add_to(&mut work);
                work
            },
            // the rows this shard holds in memory and the budget its eviction holds them to
            memory_bytes: u64::try_from(*self.memory_usage.borrow()).unwrap_or(u64::MAX),
            archive_map_bytes,
            table_index_bytes,
            wal_index_bytes,
            lru_bytes: u64::try_from(self.lru_bytes()).unwrap_or(u64::MAX),
            order: self.table_map.order_stats(),
                key_collisions: crate::server::tables::key_collisions(),
            driving_moves: u32::try_from(replication.driving_moves.len()).unwrap_or(u32::MAX),
            stands: replication.stands,
            memory_budget: u64::try_from(self.memory_budget).unwrap_or(u64::MAX),
            pending_bytes: groups.iter().map(|group| group.pending_bytes).sum(),
            volatile_bytes: replication.volatile.bytes(),
            segments: replication.wal.segment_count(),
            // what the WAL has synced, for a node's sync and byte rates
            wal_syncs: replication.wal.synced_batches(),
            wal_bytes: replication.wal.synced_bytes(),
            // and what each sync carried and cost, which tell a slow device from small batches
            wal_appends: replication.wal.synced_appends(),
            wal_sync_micros: replication.wal.sync_micros(),
            wal_sync_sizes: replication.wal.sync_sizes().to_vec(),
            compacting: replication
                .compacting
                .iter()
                .filter(|(_, tables)| !tables.is_empty())
                .map(|(generation, _)| *generation)
                .collect(),
            unknown_outcomes: replication.stats.unknown,
            rejected: replication.stats.rejected,
            reads: self.read_stats,
            // how long its strong reads waited for their barriers, and its rounds' appends took (F99)
            rounds: replication.network.round_stats(),
            // how long its committed writes waited for its own copies to apply them (item 291)
            apply_waits: replication.network.apply_waits(),
            // how often it probed its groups' cores, and what that held its loop for (item 352)
            core_probes: replication.core_probes,
            handoffs: replication.handoffs,
            loop_profile,
            // the hops this shard took for its clients, barriers among them (F74)
            hops: crate::shared::protocol::stats::HopCounters {
                barriers_hopped: self.read_stats.barrier_hops,
                ..self.hops
            },
            // what this shard's clients were answered and how long they waited (F65)
            queries: self.meter.counters(),
            // what its clients cancelled, and the work and bytes that saved (F75)
            cancels: self.meter.cancels(),
            // where its replication lanes were read (F84)
            lanes: self.replication_lanes.view(),
            // the appends each member was sent, which only an asked-for report sums (O221)
            appends: Vec::new(),
            snapshots: {
                // what the loop counted, what the partials counted, what the sender counted
                let mut stats = replication.snapshots;
                stats.absorb(&replication.installs.stats());
                stats.absorb(&replication.network.snapshot_stats());
                stats
            },
            integrity: {
                // what the loop found at open, and what the archive maps counted since
                let mut stats = replication.integrity;
                stats.absorb(&self.table_map.integrity());
                stats
            },
            groups,
        };
        parts.mark("report:shard");
        report
    }

    /// Read the storage's free bytes against the append reserve, and hand on the leads this
    /// shard holds while they are under it
    ///
    /// A WAL write that fails for want of space stops the node, which is right for a disk that
    /// is full and wrong for one that is nearly so: a node that stops serves no reads either.
    /// Under the reserve the shard leads nothing - the writes it would append as a leader are
    /// refused, its leads go to other members and it refuses to take one - so the space left
    /// is spent on following, which the cluster's reaction, or an operator's, has until it is
    /// gone. Back over the reserve by an eighth, it leads again
    /// ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md)).
    pub(super) fn check_disk(&mut self) {
        let reserve = self
            .conf
            .cluster
            .as_ref()
            .map_or(0, |cluster| cluster.replication.append_reserve);
        let root = self
            .conf
            .storage
            .default
            .filesystem
            .latency_sensitive
            .path
            .clone();
        let shard = self.shard_id;
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        // a node whose links the control thread judges slow hands its leads on as well
        // ([Resolved #182](../../../../docs/src/appendix/resolved/slow-link-leadership.md))
        let impaired = crate::server::control::links::impaired();
        if impaired != replication.links_impaired {
            replication.links_impaired = impaired;
            replication.disk_handoff = None;
        }
        if impaired
            && !replication.stopping
            && replication
                .disk_handoff
                .is_none_or(|handed| handed.elapsed() >= DISK_HANDOFF_INTERVAL)
        {
            replication.disk_handoff = Some(Instant::now());
            let rafts: Vec<Raft<DataConfig, GroupMachine<D>>> = replication
                .groups
                .values()
                .filter_map(|slot| slot.raft.clone())
                .collect();
            glommio::spawn_local(async move {
                let (led, handed) = hand_off_leadership(&rafts).await;
                if led > 0 {
                    event!(Level::WARN, msg = "handed on the leads of a shard whose links are slow", shard, led, handed);
                }
            })
            .detach();
        }
        // a reserve of zero is off, and the disk is read once an interval
        if reserve == 0
            || replication
                .disk_checked
                .is_some_and(|checked| checked.elapsed() < DISK_CHECK_INTERVAL)
        {
            return;
        }
        replication.disk_checked = Some(Instant::now());
        let Some(free) = crate::server::control::capacity::free_bytes(&root) else {
            return;
        };
        // under the reserve it is low; it is well again only an eighth over it, so a disk
        // hovering at the line does not hand leads back and forth
        let low = match replication.disk_low {
            None => free < reserve,
            Some(_) => free < reserve.saturating_add(reserve / 8),
        };
        match (low, replication.disk_low.is_some()) {
            (true, false) => {
                event!(Level::WARN, msg = "this node's storage is under the append reserve; it takes no new write as a leader and hands its leads on", shard, free, reserve);
            }
            (false, true) => {
                event!(Level::INFO, msg = "this node's storage is back over the append reserve; it leads again", shard, free, reserve);
                replication.disk_handoff = None;
            }
            _ => {}
        }
        replication.disk_low = low.then_some((free, reserve));
        // while low, whatever this shard still leads is handed on, again every interval for a
        // lead an election gave back to it
        if low
            && !replication.stopping
            && replication
                .disk_handoff
                .is_none_or(|handed| handed.elapsed() >= DISK_HANDOFF_INTERVAL)
        {
            replication.disk_handoff = Some(Instant::now());
            let rafts: Vec<Raft<DataConfig, GroupMachine<D>>> = replication
                .groups
                .values()
                .filter_map(|slot| slot.raft.clone())
                .collect();
            glommio::spawn_local(async move {
                let (led, handed) = hand_off_leadership(&rafts).await;
                if led > 0 {
                    event!(Level::WARN, msg = "handed on the leads of a shard under the append reserve", shard, led, handed);
                }
            })
            .detach();
        }
    }

    /// Build the snapshots a member's hold deferred, for every group whose holds are over
    ///
    /// openraft asks for a build only as entries apply, so a group that went quiet while a
    /// member held its builds would otherwise build nothing, and purge nothing, until its next
    /// write ([#185](../../../../docs/src/appendix/resolved/snapshot-outrun-by-purge.md)).
    pub(super) fn build_deferred_snapshots(&mut self) {
        let Some(replication) = self.replication.as_ref() else {
            return;
        };
        // a member that has gone silent holds nothing
        replication.network.release_silent_holds();
        // each group whose deferred build is due, on a task of its own: the trigger waits on
        // the group's core, which the loop never does
        for group in replication.network.snapshot_holds().due() {
            let Some(raft) = replication
                .groups
                .get(&group)
                .and_then(|slot| slot.raft.clone())
            else {
                continue;
            };
            glommio::spawn_local(async move {
                if let Err(error) = raft.trigger().snapshot().await {
                    event!(Level::WARN, msg = "a snapshot a hold deferred could not be built", group = %group, %error);
                }
            })
            .detach();
        }
    }

    /// Hand one group this shard leads to the voter its lead belongs with, if one is due
    ///
    /// That voter is the placement primary unless the members set lead weights
    /// ([F58](../../../../docs/src/features/weighted-leadership.md)).
    ///
    /// The placement spreads primaries evenly over the members, and a group's lead starts there.
    /// An election, a crash or a planned stop moves it, and nothing moved it back, so after a
    /// few restarts one node could lead every group and propose every write
    /// ([O63](../../../../docs/src/appendix/optimizations.md#o63-leadership-never-returns-to-a-groups-placement-primary)).
    /// Every `BALANCE_INTERVAL` a shard hands at most one group back, and only one it has led
    /// for `BALANCE_SETTLE` whose primary is an up voter and whose every voter is within
    /// `BALANCE_LAG` of its log, so no member's catch-up is restarted by the move. The primary
    /// is asked first, and takes the lead only once its copy has applied within `BALANCE_LAG` of
    /// what it was told committed; one that says no, or does not answer, is asked again after
    /// `MAY_LEAD_RETRY` ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md)).
    pub(super) fn balance_leadership(&mut self) {
        let node = self.node_id();
        let map = self.map.get();
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        // nothing moves while the groups stop, while this node has no space to lead, or more
        // often than the interval
        if replication.stopping
            || replication.disk_low.is_some()
            || replication.links_impaired
            || replication.last_balance.elapsed() < BALANCE_INTERVAL
        {
            return;
        }
        replication.last_balance = Instant::now();
        let now = Instant::now();
        // a group a repair, a move, a backup or a restore is working on keeps its lead where
        // that operation put it: a repair hands the lead to a verified copy on purpose
        let mut busy: HashSet<GroupId> = replication
            .driving
            .iter()
            .chain(&replication.driving_moves)
            .chain(&replication.driving_backups)
            .chain(&replication.driving_restores)
            .map(|(_, group)| *group)
            .collect();
        busy.extend(
            map.repairs
                .iter()
                .filter(|record| !record.is_done())
                .flat_map(|record| record.groups.keys().copied()),
        );
        busy.extend(
            map.moves
                .iter()
                .filter(|record| record.outcome.is_none())
                .flat_map(|record| record.groups.keys().copied()),
        );
        let mut target = None;
        let mut leading = HashSet::new();
        for (id, group) in &replication.groups {
            let Some(raft) = &group.raft else { continue };
            let metrics = raft.metrics().borrow_watched().clone();
            // only a group this shard leads
            if metrics.current_leader != Some(metrics.id) {
                continue;
            }
            leading.insert(*id);
            let since = *replication.led_since.entry(*id).or_insert(now);
            // one handback a round, and only for a lead that has settled, of a group no
            // operation is working on and none of whose copies here is quarantined
            if target.is_some()
                || now.duration_since(since) < BALANCE_SETTLE
                || busy.contains(id)
                || group.state.borrow().quarantined.is_some()
                || replication
                    .handed_back
                    .borrow()
                    .get(id)
                    .is_some_and(|next| now < *next)
            {
                continue;
            }
            // the voter the lead belongs with - the placement primary unless the members'
            // lead weights say otherwise - when it is not this member
            // ([F58](../../../../docs/src/features/weighted-leadership.md))
            let Some(primary) = map.preferred_leader(&group.spec) else {
                continue;
            };
            if primary == metrics.id || !map.is_up(primary.node) || primary.node == node {
                continue;
            }
            // and every voter close enough to this log that nothing is being fed: a new
            // leader would start a member's snapshot or catch-up stream over again, so a group
            // with a member still catching up keeps its lead where it is
            let last = metrics.last_log_index.unwrap_or(0);
            let Some(progress) = metrics.replication.as_ref() else {
                continue;
            };
            // a voter the leader has no progress for is behind, not at index zero: a group
            // with a short log would otherwise read a member mid-install as caught up, and the
            // transfer to it would fail, elect someone else, and restart its install
            let behind = group
                .spec
                .voters
                .iter()
                .filter(|voter| **voter != metrics.id)
                .any(|voter| match progress.get(voter).cloned().flatten() {
                    Some(matched) => matched.index + BALANCE_LAG < last,
                    None => true,
                });
            if behind {
                continue;
            }
            target = Some((*id, raft.clone(), primary));
        }
        // a lead this shard no longer holds is forgotten, so it settles afresh next time
        replication.led_since.retain(|id, _| leading.contains(id));
        let Some((group, raft, primary)) = target else {
            return;
        };
        replication.led_since.remove(&group);
        // not tried again for the retry, or sooner once the ask's task says its primary refused;
        // the borrow ends here, before the task is spawned
        {
            let mut next_tries = replication.handed_back.borrow_mut();
            next_tries.insert(group, now + BALANCE_RETRY);
            next_tries.retain(|_, next| *next > now);
        }
        event!(Level::INFO, msg = "handing a group to the voter its lead belongs with", group = %group, to = %primary);
        let network = replication.network.clone();
        let next_tries = replication.handed_back.clone();
        glommio::spawn_local(async move {
            // the primary is asked first: a transfer once started cannot be taken back, and one
            // to a member that cannot lead leaves the group leaderless until an election
            // ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md)),
            // or, to a member still applying its backlog, holds every write to the group behind it.
            // A refusal is a yes, since a member on an older build does not know the question; no
            // answer is a no ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md))
            let asked = ShardPeer::new(primary, network)
                .may_lead(group, MAY_LEAD_TIMEOUT)
                .await;
            if !takes_lead(&asked) {
                event!(Level::INFO, msg = "the voter a lead belongs with may not lead now, or did not answer; its group stays here", group = %group, to = %primary, ?asked);
                // tried again sooner than a handback is, since a refusal moved no lead
                next_tries
                    .borrow_mut()
                    .insert(group, Instant::now() + MAY_LEAD_RETRY);
                return;
            }
            if let Err(error) = raft.trigger().transfer_leader(primary).await {
                event!(Level::WARN, msg = "a lead could not be handed back", group = %group, ?error);
            }
        })
        .detach();
    }

    /// Start a replication report for the control thread on every deadline tick, built a step at a
    /// time on the loop's second inbox ([`Shard::report_step`]) unless the last tick's is still
    /// being built
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    pub(super) fn maybe_report_replication(&mut self) {
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        replication.ticks += 1;
        // a shard whose every replication link is down stops its groups standing for
        // elections they cannot win, and lets them stand again once a link is back
        // ([Resolved #106](../../../../docs/src/appendix/resolved/isolated-member-term-inflation.md))
        let isolated = replication.network.is_isolated();
        // a shard under the append reserve stands for no election either: it would take a lead
        // it has to hand on ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md))
        let stands = !isolated && replication.disk_low.is_none();
        // on every change; and on every tick while the reserve holds, since a handle built or
        // started since would stand when its own head start ends. Never every tick for
        // isolation alone: an isolated shard sends nothing, and it is a head start ending, or a
        // peer's pre-vote, that dials the links which end the isolation. Held off every tick,
        // a node restarted alone never stood again (`an_idle_cluster_elects_again_after_restarts_with_a_voter_gone`)
        if stands != replication.stands || replication.disk_low.is_some() {
            replication.stands = stands;
            for (id, slot) in &replication.groups {
                if let Some(raft) = &slot.raft {
                    // a copy a test holds from standing stays held (item 142)
                    raft.runtime_config()
                        .elect(stands && !crate::server::faults::elections_held(id.0));
                }
            }
        }
        if isolated != replication.isolated {
            replication.isolated = isolated;
            if isolated {
                event!(Level::WARN, msg = "every replication link is down; this shard's groups stop standing for election until one comes back", shard = self.shard_id);
            } else {
                event!(Level::INFO, msg = "a replication link is up again; this shard's groups may stand for election", shard = self.shard_id);
            }
        }
        // a segment sweep every so many ticks; a report on every tick something moved, so the
        // view an admin read folds is at most a tick behind the shard
        if replication.ticks >= REPORT_EVERY_TICKS {
            replication.ticks = 0;
            replication.sweep_due = true;
        }
        // the groups' cores probed at most once a second, and never while a probe still asks
        // (item 352)
        if !replication.probe_in_flight
            && replication.last_probe.is_none_or(|at| at.elapsed() >= CORE_PROBE_EVERY)
        {
            replication.probe_due = true;
        }
        // the report built a step at a time on the loop's second inbox, so no one step holds the
        // loop long; one still being built when the next tick comes is left to finish (O199)
        if replication.building.is_none() {
            replication.building = Some(ReportBuild::default());
            self.idle.push(super::idle::IdleStep::Report);
        }
    }

    /// Take one step of a tick's replication report on the loop's second inbox
    ///
    /// A step builds the next [`REPORT_STEP`](super::idle::REPORT_STEP) groups' reports and queues
    /// the next step behind whatever the second inbox holds; once every group's is built, a last
    /// step builds the shard's own figures over them, holds the report against the last one sent,
    /// and sends it when anything in it moved, so the view an admin read folds is a tick and its
    /// steps behind the shard
    /// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
    pub(super) fn report_step(&mut self) {
        // each part of the step timed, and the step whole, in a `loop-profile` build
        #[cfg(feature = "loop-profile")]
        let started = Instant::now();
        let mut parts = ReportParts::timed();
        // a shard whose replication closed since the tick has no report to finish
        let Some(mut build) = self
            .replication
            .as_mut()
            .and_then(|replication| replication.building.take())
        else {
            return;
        };
        if build.built {
            // the shard's own figures over every group's report
            let report = self.finish_replication_report(std::mem::take(&mut build.groups), &mut parts);
            // sent only when something in it moved since the last one the control thread took
            if let (Some(replication), Some(control)) = (self.replication.as_mut(), &self.control) {
                let sent = send_report(control, &mut replication.last_report, report, &mut parts);
                // one not taken is sent again by the next round, which finds it moved (item 489)
                if let ReportSent::NotTaken(why) = sent {
                    event!(Level::DEBUG, msg = "a replication report was not taken; the next round sends it again", shard = self.shard_id, %why);
                }
            }
        } else {
            // the next groups' reports, and the step after this one behind whatever waits
            let after = self.build_group_reports(
                build.after,
                super::idle::REPORT_STEP,
                &mut build.groups,
                &mut parts,
            );
            build.after = after;
            build.built = after.is_none();
            if let Some(replication) = self.replication.as_mut() {
                replication.building = Some(build);
                self.idle.push(super::idle::IdleStep::Report);
            }
        }
        // every part counted, and the step's whole hold
        #[cfg(feature = "loop-profile")]
        {
            for (part, took) in parts.parts {
                self.loop_profile.count(part, took);
            }
            self.loop_profile.count("step:report", started.elapsed());
        }
    }

    /// Drive a replication verb, for the fixture, answering on the reply channel
    ///
    /// Every verb but the snapshot cut answers before returning; the cut answers from a task
    /// once the file is built.
    ///
    /// # Arguments
    ///
    /// * `verb` - What to do
    /// * `reply` - Where the answer goes
    pub(super) async fn handle_replication_verb(
        &mut self,
        verb: ReplicationVerb,
        reply: std::sync::mpsc::Sender<Result<serde_json::Value, String>>,
    ) -> Result<(), ServerError> {
        let answer = self.replication_verb(verb, &reply).await;
        // a deferred answer is sent from its task; everything else is answered now
        if let Some(answer) = answer {
            let _ = reply.send(answer);
        }
        Ok(())
    }

    /// The verb itself: an answer, or none for one answered later from a task
    ///
    /// # Arguments
    ///
    /// * `verb` - What to do
    /// * `reply` - Where a deferred answer goes
    async fn replication_verb(
        &mut self,
        verb: ReplicationVerb,
        reply: &std::sync::mpsc::Sender<Result<serde_json::Value, String>>,
    ) -> Option<Result<serde_json::Value, String>> {
        let node = self.node_id();
        // a digest is of the table, which a standalone node has too: what an import is
        // judged by against the cluster that received it
        // ([F49](../../../../docs/src/features/backup-and-recovery.md))
        if let ReplicationVerb::Digest { table } = verb {
            let Some(name) = D::table_of_id(table) else {
                return Some(Err(format!("no table has identity {table}")));
            };
            let (rows, hash) = match self.tables.digest_table(name).await {
                Ok(digest) => digest,
                Err(error) => return Some(Err(format!("{error:?}"))),
            };
            let groups: BTreeMap<String, u64> = self
                .replication
                .as_ref()
                .map(|replication| {
                    replication
                        .groups
                        .values()
                        .filter(|slot| slot.spec.table == table)
                        .map(|slot| {
                            (
                                slot.spec.id.to_string(),
                                slot.state.borrow().applied_index(),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
            return Some(Ok(
                serde_json::json!({ "rows": rows, "hash": hash, "groups": groups }),
            ));
        }
        // an order check is of a table's index on this shard, which a standalone node keeps too (F164)
        if let ReplicationVerb::OrderCheck { table } = verb {
            let Some(name) = D::table_of_id(table) else {
                return Some(Err(format!("no table has identity {table}")));
            };
            return Some(match self.tables.check_order(name).await {
                Ok(check) => serde_json::to_value(check).map_err(|error| error.to_string()),
                Err(error) => Err(format!("{error:?}")),
            });
        }
        // a stray entry and an index's figures are of a table's index on this shard (F165)
        if let ReplicationVerb::OrderStray { table, .. } | ReplicationVerb::OrderStats { table } = verb {
            let Some(name) = D::table_of_id(table) else {
                return Some(Err(format!("no table has identity {table}")));
            };
            let Some(index) = self.tables.order_index(name) else {
                return Some(Err(format!("table {table} keeps no order index")));
            };
            if let ReplicationVerb::OrderStray { tablet, .. } = verb {
                // an encoding in the tablet past any its rows make, an identity in the tablet, committed
                let mut key = tablet.to_be_bytes().to_vec();
                key.extend_from_slice(&[0xff; 8]);
                let id = u64::from(tablet) << (64 - crate::shared::placement::TABLET_BITS) | 0x5_7a7;
                if let Err(error) = index.put(&key, id, &[], 0) {
                    return Some(Err(format!("{error:?}")));
                }
                if let Err(error) = index.commit(crate::storage::fs::order_index::Through::All).await {
                    return Some(Err(format!("{error:?}")));
                }
            }
            return Some(serde_json::to_value(index.stats()).map_err(|error| error.to_string()));
        }
        // a canonical cut is of a table's tablets, which a standalone node has too: taken on the
        // loop and read on a task of its own, as a scrub's apply takes and reads one
        // ([item 241](../../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md))
        if let ReplicationVerb::Cut { table, tablets } = verb {
            let Some(name) = D::table_of_id(table) else {
                return Some(Err(format!("no table has identity {table}")));
            };
            // the table's own fingerprint, as a scrub folds its report under
            let table_fingerprint =
                <D::ClientType as QuerySupport>::table_fingerprint_of(table).unwrap_or(0);
            // the resident pass, on the loop
            let cut = match self.tables.canonical_cut(name, &tablets).await {
                Ok(cut) => cut,
                Err(error) => return Some(Err(format!("{error:?}"))),
            };
            // what the loop took, said beside the report
            let (resident, overlays, archived) =
                (cut.resident.len(), cut.overlays.len(), cut.archived.len());
            // the archived half read off the loop, and answered from there
            let reply = reply.clone();
            glommio::spawn_local(async move {
                let answer = cut
                    .finish(table_fingerprint, &tablets, 0)
                    .await
                    .map(|report| {
                        serde_json::json!({
                            "rows": report.rows,
                            "partitions": report.partitions,
                            "digest": report.digest,
                            "integrity": serde_json::to_value(report.integrity).unwrap_or_default(),
                            "resident": resident,
                            "overlays": overlays,
                            "archived": archived,
                        })
                    })
                    .map_err(|error| format!("{error:?}"));
                let _ = reply.send(answer);
            })
            .detach();
            return None;
        }
        // a count of a table's fields records, read from its map off the loop, on any node (F155),
        // and the most records any of its partitions' rows are written in (O164)
        if let ReplicationVerb::FieldsRecords { table } = verb {
            let Some(name) = D::table_of_id(table) else {
                return Some(Err(format!("no table has identity {table}")));
            };
            let Some(map) = self.table_map.archive_map(name) else {
                return Some(Ok(serde_json::json!({
                    "partitions": 0, "fields": 0, "most_records": 0, "most_runs": 0, "counted": 0, "counted_rows": 0
                })));
            };
            let reply = reply.clone();
            glommio::spawn_local(async move {
                // every partition the map names, those with a fields record beside their base, the
                // most records a base and its pieces are, and the most runs they lie in, each run records
                // written back to back in one archive, which a merge that kept some pieces where they lay
                // leaves past one (O167), and those that keep the live rows of their base and pieces with the
                // rows they keep (O203)
                let mut counts = (0u64, 0u64, 0u64, 0u64);
                let mut counted = (0u64, 0u64);
                let mut scan = map.scan_all();
                let scanned = loop {
                    match scan.next().await {
                        Ok(Some((_, chain))) => {
                            counts.0 += 1;
                            counts.1 += u64::from(chain.fields.is_some());
                            counts.2 = counts.2.max(1 + chain.pieces.len() as u64);
                            let records: Vec<_> = chain.base_records().collect();
                            let breaks = records
                                .windows(2)
                                .filter(|pair| {
                                    pair[1].archive != pair[0].archive
                                        || pair[1].offset
                                            != crate::server::tables::storage::fs::index::page::next_offset(
                                                pair[0].offset,
                                                pair[0].size,
                                            )
                                })
                                .count();
                            counts.3 = counts.3.max(1 + breaks as u64);
                            if let Some(rows) = chain.rows {
                                counted.0 += 1;
                                counted.1 += u64::from(rows);
                            }
                        }
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(format!("{error:?}")),
                    }
                };
                drop(scan);
                let answer = scanned.map(|()| {
                    serde_json::json!({
                        "partitions": counts.0,
                        "fields": counts.1,
                        "most_records": counts.2,
                        "most_runs": counts.3,
                        "counted": counted.0,
                        "counted_rows": counted.1,
                    })
                });
                let _ = reply.send(answer);
            })
            .detach();
            return None;
        }
        let Some(replication) = self.replication.as_mut() else {
            return Some(Err("this node hosts no tablet groups".to_string()));
        };
        let reply = reply.clone();
        let answer: Result<serde_json::Value, String> = match verb {
            // answered above, before the groups were needed
            ReplicationVerb::Digest { .. } => {
                unreachable!("a digest is answered before the groups are looked up")
            }
            ReplicationVerb::Cut { .. } => {
                unreachable!("a cut is answered before the groups are looked up")
            }
            ReplicationVerb::FieldsRecords { .. } => {
                unreachable!("a count of fields records is answered before the groups are looked up")
            }
            ReplicationVerb::OrderCheck { .. } => {
                unreachable!("an order check is answered before the groups are looked up")
            }
            ReplicationVerb::OrderStray { .. } | ReplicationVerb::OrderStats { .. } => {
                unreachable!("an order index's stray entry and figures are answered before the groups are looked up")
            }
            ReplicationVerb::Rotate => {
                replication.wal.rotate();
                let _ = replication.wal.flush().await;
                Ok(serde_json::json!({ "generation": replication.wal.active_generation() }))
            }
            ReplicationVerb::Compact => {
                if let Err(error) = self
                    .sweep_segments(
                        #[cfg(feature = "loop-profile")]
                        SweepKinds::BETWEEN,
                    )
                    .await
                {
                    return Some(Err(format!("{error:?}")));
                }
                // a hand-off still walking, and every resolved segment after it, handed whole, so
                // the answer says what one sweep handing everything at once would (O200)
                match self.hand_off_segments(
                    usize::MAX,
                    #[cfg(feature = "loop-profile")]
                    false,
                ) {
                    Ok(handed) => {
                        for (generation, table) in handed.merged_now {
                            self.advance_in_order(generation, table);
                        }
                    }
                    Err(error) => return Some(Err(format!("{error:?}"))),
                }
                let replication = self.replication.as_ref().expect("still here");
                let handed = replication
                    .wal
                    .segments()
                    .iter()
                    .filter(|segment| segment.handed)
                    .count();
                Ok(
                    serde_json::json!({ "handed": handed, "segments": replication.wal.segments().len() }),
                )
            }
            ReplicationVerb::Stall { group } => {
                replication.wal.stall(group);
                Ok(serde_json::json!({ "stalled": group.to_string() }))
            }
            ReplicationVerb::Release { group } => {
                replication.wal.release(group);
                Ok(serde_json::json!({ "released": group.to_string() }))
            }
            ReplicationVerb::Slow { group, delay_ms } => {
                replication
                    .wal
                    .slow(group, Duration::from_millis(delay_ms));
                Ok(serde_json::json!({ "slowed": group.to_string(), "delay_ms": delay_ms }))
            }
            ReplicationVerb::Elect { group, enabled } => match replication.groups.get(&group) {
                // openraft's own switch for a member's campaigns, which a stopped one never makes,
                // and the hold the shard's own rule for standing reads before it sets the switch
                // again, so the copy stays held until it is let go (item 142)
                Some(slot) => match &slot.raft {
                    Some(raft) => {
                        crate::server::faults::hold_elections(group.0, !enabled);
                        raft.runtime_config().elect(enabled && replication.stands);
                        Ok(serde_json::json!({ "group": group.to_string(), "elect": enabled }))
                    }
                    None => Err(format!("group {group} has no handle on this shard yet")),
                },
                // every shard is asked, and the ones not hosting it say so
                None => Ok(serde_json::json!({ "group": group.to_string(), "hosted": false })),
            },
            ReplicationVerb::DropReplies { n } => {
                replication.drop_replies = n;
                Ok(serde_json::json!({ "dropping": n }))
            }
            ReplicationVerb::HoldCompaction { hold } => {
                replication.hold_handoffs = hold;
                Ok(serde_json::json!({ "holding": hold }))
            }
            ReplicationVerb::HandoffStep { entries } => {
                // at least one entry a step, so every step moves the walk on
                replication.handoff_step = entries.max(1);
                Ok(serde_json::json!({ "handoff_step": replication.handoff_step }))
            }
            ReplicationVerb::PlacementState => {
                // every group with a placement state, or one it cannot know
                let mut groups = serde_json::Map::new();
                for (id, slot) in &replication.groups {
                    let state = slot.state.borrow();
                    if state.placement.groups.is_empty()
                        && state.placement_history.base.groups.is_empty()
                        && state.placement.scrub == crate::shared::scrub::ScrubState::default()
                        && !state.placement_unknown
                        && state.placement_refusals == 0
                    {
                        continue;
                    }
                    groups.insert(
                        id.to_string(),
                        serde_json::json!({
                            "table": slot.table.to_string(),
                            "tablets": slot.spec.tablets.len(),
                            "leads": slot.raft.as_ref().is_some_and(|raft| {
                                raft.metrics().borrow_watched().current_leader == Some(slot.spec.me(node))
                            }),
                            "applied": state.applied_index(),
                            "checkpoint": state.checkpoint_index(),
                            "placement": placement_json(&state.placement),
                            "at_checkpoint": placement_json(&state.placement_history.base),
                            "unknown": state.placement_unknown,
                            "refusals": state.placement_refusals,
                        }),
                    );
                }
                Ok(serde_json::Value::Object(groups))
            }
            ReplicationVerb::Placement { table, command } => {
                // the group of the table that holds the placement group's tablet, led here
                let tablet = command.key().1.tablet;
                let Some(slot) = replication
                    .groups
                    .values()
                    .find(|slot| slot.spec.table == table && slot.spec.tablets.contains(&tablet))
                else {
                    return Some(Err(format!("no group of {table} holding tablet {tablet} is hosted on this shard")));
                };
                let Some(raft) = slot.raft.clone() else {
                    return Some(Err(format!("group {} is still starting", slot.spec.id)));
                };
                let group = slot.spec.id;
                // proposed on a task: the loop has to apply the entry it proposes
                glommio::spawn_local(async move {
                    let request = RequestId {
                        bundle: Uuid::now_v7().into_bytes(),
                        index: 0,
                    };
                    let answer = match raft.client_write(Command::placement(table, request, &command)).await {
                        Ok(response) => Ok(serde_json::json!({
                            "group": group.to_string(),
                            "index": response.log_id.index,
                            "outcome": format!("{:?}", response.data),
                        })),
                        Err(error) => Err(format!("proposing {command:?} through group {group}: {error}")),
                    };
                    let _ = reply.send(answer);
                })
                .detach();
                return None;
            }
            ReplicationVerb::Scrub { group } => {
                // the scrub runs on a task: the loop has to apply the entry it proposes
                let Some(slot) = replication.groups.get(&group) else {
                    return Some(Err(format!("group {group} is not hosted on this shard")));
                };
                let Some(raft) = slot.raft.clone() else {
                    return Some(Err(format!("group {group} is still starting")));
                };
                let network = replication.network.clone();
                let state = slot.state.clone();
                let members = slot.spec.members.clone();
                let table = slot.spec.table;
                let me = slot.spec.me(node);
                let op = Uuid::new_v4();
                glommio::spawn_local(async move {
                    let outcome = super::repair::scrub_group(&raft, &network, me, state, table, group, &members, op, FIXTURE_SCRUB_TIMEOUT).await;
                    let answer = outcome.map(|scrub| {
                        let reports: serde_json::Map<String, serde_json::Value> = scrub
                            .reports
                            .iter()
                            .map(|(member, report)| {
                                let value = match report {
                                    Ok(report) => serde_json::to_value(report).unwrap_or_default(),
                                    Err(error) => serde_json::json!({ "error": error }),
                                };
                                (member.to_string(), value)
                            })
                            .collect();
                        serde_json::json!({ "op": scrub.op.to_string(), "boundary": scrub.boundary, "reports": reports })
                    });
                    let _ = reply.send(answer);
                })
                .detach();
                return None;
            }
            ReplicationVerb::Fault {
                table,
                fault,
                key,
                keep_resident,
            } => {
                // the compactor owns the archives, so it does the fault and answers from there;
                // the resident copy goes first, so the next read meets the archive, unless the
                // test keeps it so only a merge that reads the archived copy meets the fault
                let Some(name) = D::table_of_id(table) else {
                    return Some(Err(format!("no table has identity {table}")));
                };
                if !keep_resident {
                    // truncation cannot happen: a tablet id is twelve bits
                    #[allow(clippy::cast_possible_truncation)]
                    let tablet = Ring::tablet_of(key) as u16;
                    self.tables.evict_tablets(name, &[tablet]);
                }
                let sink = self
                    .tables
                    .compaction_sinks()
                    .into_iter()
                    .find(|(sink_name, _)| *sink_name == name)
                    .map(|(_, sink)| sink);
                let Some(sink) = sink else {
                    return Some(Err(format!("{name} has no archives to fault")));
                };
                if let Err(error) = sink.send(CompactionJob::Fault { fault, key, reply }).await {
                    return Some(Err(format!("{error:?}")));
                }
                return None;
            }
            ReplicationVerb::Snapshot { group } => {
                // cut now, on the loop's own request; the manifest is answered from a task once
                // the cut lands, since the loop hears about it as a message
                let Some(slot) = replication.groups.get(&group) else {
                    return Some(Err(format!("group {group} is not hosted on this shard")));
                };
                // at the checkpoint at least, so a test's cut is never an older held file
                let at_least = slot.state.borrow().checkpoint_index();
                let (built_tx, built) = oneshot::channel();
                if let Err(error) = self.handle_build_snapshot(group, at_least, built_tx).await {
                    return Some(Err(format!("{error:?}")));
                }
                glommio::spawn_local(async move {
                    let outcome = match built.await {
                        Ok(Ok(built)) => Ok(serde_json::json!({
                            "boundary": built.manifest.boundary.index,
                            "records": built.manifest.records,
                            "total": built.manifest.total,
                            "checksum": built.manifest.checksum,
                            "retries": built.manifest.retries,
                            "path": built.path.display().to_string(),
                        })),
                        Ok(Err(error)) => Err(error),
                        Err(_) => Err("the cut was dropped".to_string()),
                    };
                    let _ = reply.send(outcome);
                })
                .detach();
                return None;
            }
        };
        Some(answer)
    }

    /// Hand a transfer a snapshot file of a group, cutting one if none is held
    ///
    /// A held file at or past the group's checkpoint is answered at once; otherwise a cut is
    /// asked for - of the compactor for a persistent group, of the loop's own task for a
    /// volatile one - and the reply waits with any other transfer wanting the same cut
    /// ([F43](../../../../docs/src/features/node-recovery.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `at_least` - The lowest boundary the asker can use, or zero for any
    /// * `reply` - Where the file goes
    pub(super) async fn handle_build_snapshot(
        &mut self,
        group: GroupId,
        at_least: u64,
        reply: oneshot::Sender<Result<Rc<BuiltSnapshot>, String>>,
    ) -> Result<(), ServerError> {
        let node = self.node_id();
        let Some(replication) = self.replication.as_mut() else {
            let _ = reply.send(Err("this node hosts no tablet groups".to_string()));
            return Ok(());
        };
        let Some(slot) = replication.groups.get_mut(&group) else {
            let _ = reply.send(Err(format!("group {group} is not hosted on this shard")));
            return Ok(());
        };
        // the table's own fingerprint, which a receiver on another build of the schema shares
        let table_fingerprint =
            <D::ClientType as QuerySupport>::table_fingerprint_of(slot.spec.table).unwrap_or(0);
        // a held file is the answer while the log still holds every entry above its boundary,
        // which is all a receiver needs to go on from it; one at the checkpoint or past it
        // always is. Cutting again whenever the checkpoint had moved cut a 125 MB group every
        // few seconds on the lab, for a member that could not take any of them
        // ([O71](../../../../docs/src/appendix/optimizations.md#o71-a-held-snapshot-is-cut-again-whenever-the-checkpoint-moves))
        let checkpoint = slot.state.borrow().checkpoint_index();
        let purged = slot.store.purged_index();
        if let Some(built) = &slot.snapshot {
            let boundary = built.manifest.boundary.index;
            let follows = boundary >= checkpoint || purged.is_none_or(|purged| purged <= boundary);
            if boundary >= at_least && boundary >= slot.installed_at && follows {
                let _ = reply.send(Ok(built.clone()));
                return Ok(());
            }
        }
        slot.snapshot_waiting.push(reply);
        if slot.snapshot_building {
            return Ok(());
        }
        slot.snapshot_building = true;
        let (at_least, memberships, retries, expired_before, placement) = {
            let state = slot.state.borrow();
            // every membership a cut between the checkpoint and here could be as of, the
            // checkpoint's first; the compactor picks the one at its boundary
            let mut memberships = vec![state.checkpoint_membership.clone()];
            memberships.extend(state.memberships.iter().cloned());
            (
                state.checkpoint.clone(),
                memberships,
                state
                    .dedup
                    .iter()
                    .rev()
                    .map(|(request, remembered)| (*request, *remembered))
                    .collect::<Vec<_>>(),
                state.expired_before,
                // the placement state as of the checkpoint and every change since, which the cut
                // folds to its boundary (F88)
                state.placement_history.clone(),
            )
        };
        let tablets = slot.spec.tablets.clone();
        let table = slot.table;
        let dir = replication.wal.dir().join(SNAPSHOTS_DIR);
        // where the cut is made, and which file format the activated wire version allows
        // ([F48](../../../../docs/src/features/rolling-compatibility.md))
        let provenance = {
            let map = self.map.get();
            SnapshotProvenance::at(map.cluster.unwrap_or_default(), node, map.activated_wire)
        };
        if slot.store.is_volatile() {
            // a volatile group's rows are the ephemeral table's resident partitions, cut here
            // where they are all visible, and written on a task of its own
            let Some(boundary) = at_least else {
                self.handle_snapshot_built(
                    group,
                    Err(format!("group {group} has applied nothing to cut")),
                )
                .await?;
                return Ok(());
            };
            let records = self.tables.snapshot_partitions(table, &tablets);
            let remembered: Vec<_> = retries
                .into_iter()
                .filter(|(_, remembered)| remembered.applied <= boundary.index)
                .collect();
            let membership = membership_as_of(&memberships, boundary.index);
            let boundary_index = boundary.index;
            let tx = self.shard_local_tx.clone();
            let table_id = table.table_id();
            glommio::spawn_local(async move {
                let outcome = write_volatile_snapshot(
                    &dir,
                    group,
                    table_id,
                    table_fingerprint,
                    boundary,
                    membership,
                    tablets,
                    records,
                    SnapshotTrailer::new(remembered, placement.at(boundary_index)),
                    expired_before,
                    provenance,
                )
                .await
                .map_err(|error| format!("{error:?}"));
                let _ = tx.send(ServerMsg::SnapshotBuilt { group, outcome }).await;
            })
            .detach();
            return Ok(());
        }
        // a persistent group's rows are its archives, and the compactor cuts them between jobs
        let sink = self
            .tables
            .compaction_sinks()
            .into_iter()
            .find(|(name, _)| *name == table)
            .map(|(_, sink)| sink);
        let Some(sink) = sink else {
            self.handle_snapshot_built(
                group,
                Err(format!("{table} has no compactor to cut a snapshot with")),
            )
            .await?;
            return Ok(());
        };
        sink.send(CompactionJob::Snapshot {
            group,
            table_fingerprint,
            tablets,
            at_least,
            memberships,
            retries,
            placement,
            expired_before,
            provenance,
            dir,
            requested: std::time::Instant::now(),
        })
        .await?;
        Ok(())
    }

    /// Forget the log of a group the map stopped naming here, now its handle has shut down
    ///
    /// The segments its entries are in are reclaimed as soon as no group this shard hosts
    /// needs them, so the log is forgotten with the copy; a copy the map names here again
    /// starts with none and is fed by its leader
    /// ([Resolved #175](../../../../docs/src/appendix/resolved/stopped-group-log.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    pub(super) async fn handle_group_stopped(&mut self, group: GroupId) -> Result<(), ServerError> {
        let Some(replication) = self.replication.as_mut() else {
            return Ok(());
        };
        // only a group this shard stopped, and has not built again, is forgotten
        if !replication.stopping_groups.remove(&group) || replication.groups.contains_key(&group) {
            return Ok(());
        }
        // both logs are asked: a group's log is in one of them, and the other knows nothing
        replication.volatile.forget(group);
        if let Err(error) = replication.wal.forget(group) {
            event!(Level::WARN, msg = "could not forget a stopped group's log", group = %group, %error);
        }
        replication.sweep_due = true;
        event!(Level::INFO, msg = "a stopped group's log is forgotten", group = %group);
        // the map may have named the group here again meanwhile
        self.rebuild_groups().await
    }

    /// Take a cut that landed, answer everybody waiting for it, and retire the file it replaces
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `outcome` - The file and its manifest, or why there is none
    pub(super) async fn handle_snapshot_built(
        &mut self,
        group: GroupId,
        outcome: Result<(PathBuf, SnapshotManifest), String>,
    ) -> Result<(), ServerError> {
        let Some(replication) = self.replication.as_mut() else {
            return Ok(());
        };
        let Some(slot) = replication.groups.get_mut(&group) else {
            // a cut for a group the map dropped meanwhile: the file is nobody's
            if let Ok((path, _)) = outcome {
                let _ = glommio::io::remove(&path).await;
            }
            return Ok(());
        };
        slot.snapshot_building = false;
        let waiting = std::mem::take(&mut slot.snapshot_waiting);
        // a cut taken before an install that landed while it was being cut holds the rows the
        // install replaced, and is nobody's source
        let outcome = match outcome {
            Ok((path, manifest)) if manifest.boundary.index < slot.installed_at => {
                let _ = glommio::io::remove(&path).await;
                Err(format!(
                    "the cut at {} was taken before an install at {}; ask again",
                    manifest.boundary.index, slot.installed_at
                ))
            }
            other => other,
        };
        match outcome {
            Ok((path, manifest)) => {
                replication.snapshots.built += 1;
                let built = Rc::new(BuiltSnapshot { path, manifest });
                // the file it replaces goes once no transfer holds it
                if let Some(old) = slot.snapshot.replace(built.clone()) {
                    slot.retired.push(old);
                }
                for reply in waiting {
                    let _ = reply.send(Ok(built.clone()));
                }
            }
            Err(error) => {
                event!(Level::WARN, msg = "a snapshot could not be cut", group = %group, error);
                for reply in waiting {
                    let _ = reply.send(Err(error.clone()));
                }
            }
        }
        self.sweep_retired_snapshots().await;
        Ok(())
    }

    /// Delete every retired snapshot file no transfer holds any more
    pub(super) async fn sweep_retired_snapshots(&mut self) {
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        let mut gone = Vec::new();
        for slot in replication.groups.values_mut() {
            // a strong count of one is this registry's own handle
            let (free, held): (Vec<_>, Vec<_>) = slot
                .retired
                .drain(..)
                .partition(|built| Rc::strong_count(built) == 1);
            slot.retired = held;
            gone.extend(free);
        }
        for built in gone {
            if let Err(error) = glommio::io::remove(&built.path).await {
                event!(Level::DEBUG, msg = "a retired snapshot file could not be removed", path = %built.path.display(), ?error);
            }
        }
    }

    /// Begin stopping the groups: refuse new writes, hand off what this shard leads, then stop
    ///
    /// Returns whether there is anything to wait for; the shard loop keeps running until
    /// `GroupsDown`. The groups keep their handles while they hand off, so the new leaders'
    /// messages still reach them and each can see it no longer leads; they are taken and shut
    /// down once `HandedOff` arrives ([Resolved #139](../../../../docs/src/appendix/resolved/leadership-handoff-on-stop.md)).
    pub(super) fn stop_groups(&mut self) -> bool {
        let Some(replication) = self.replication.as_mut() else {
            return false;
        };
        // no write is proposed through this shard from here on
        replication.stopping = true;
        replication.parked.clear();
        // the handles stay where they are; the handoff works on clones of them
        let rafts: Vec<Raft<DataConfig, GroupMachine<D>>> = replication
            .groups
            .values()
            .filter_map(|slot| slot.raft.clone())
            .collect();
        let tx = self.shard_local_tx.clone();
        glommio::spawn_local(async move {
            // a planned stop hands every group this shard leads to another member first, so
            // its writes wait for one transfer rather than for the lease and an election
            let (led, handed) = hand_off_leadership(&rafts).await;
            if led > 0 {
                event!(
                    Level::INFO,
                    msg = "handed off the groups this shard led before stopping",
                    led,
                    handed
                );
            }
            let _ = tx.send(ServerMsg::HandedOff).await;
        })
        .detach();
        true
    }

    /// Stop every group once their leads are handed off, on a task that posts `GroupsDown`
    pub(super) fn stop_groups_now(&mut self) {
        let Some(replication) = self.replication.as_mut() else {
            return;
        };
        let rafts: Vec<Raft<DataConfig, GroupMachine<D>>> = replication
            .groups
            .values_mut()
            .filter_map(|slot| slot.raft.take())
            .collect();
        let tx = self.shard_local_tx.clone();
        glommio::spawn_local(async move {
            for raft in rafts {
                let _ = raft.shutdown().await;
            }
            let _ = tx.send(ServerMsg::GroupsDown).await;
        })
        .detach();
    }

    /// Close the WAL once the groups are down
    pub(super) async fn close_replication(&mut self) {
        if let Some(replication) = self.replication.as_mut() {
            if let Err(error) = replication.wal.close().await {
                event!(Level::WARN, msg = "the wal did not close cleanly", ?error);
            }
        }
    }
}

/// How long a stopping shard waits for the groups it leads to take another leader
///
/// All of them at once, so this is the whole wait however many groups the shard led. Past it
/// the shard stops anyway, and a group that did not move waits for its lease and an election
/// as it would have without the handoff.
const HANDOFF_TIMEOUT: Duration = Duration::from_secs(3);

/// Hand every group a stopping shard leads to its most caught-up voter, and wait until it moved
///
/// Returns how many groups the shard led, and how many of them took another leader within
/// [`HANDOFF_TIMEOUT`].
///
/// # Arguments
///
/// * `rafts` - The shard's groups
async fn hand_off_leadership<D: ShoalDatabase>(
    rafts: &[Raft<DataConfig, GroupMachine<D>>],
) -> (usize, usize) {
    // one transfer per group this shard leads, to the voter whose log matches furthest
    let transfers: Vec<_> = rafts
        .iter()
        .filter_map(|raft| {
            let metrics = raft.metrics().borrow_watched().clone();
            // only a group this shard leads has anything to hand off
            if metrics.current_leader != Some(metrics.id) {
                return None;
            }
            let voters: HashSet<ShardAddr> =
                metrics.membership_config.membership().voter_ids().collect();
            let target = metrics
                .replication
                .as_ref()?
                .iter()
                .filter(|(member, _)| **member != metrics.id && voters.contains(member))
                .max_by_key(|(_, matched)| matched.as_ref().map(|log_id| log_id.index))
                .map(|(member, _)| *member)?;
            Some(async move {
                // ask the target to take over, then wait until this member no longer leads
                if raft.trigger().transfer_leader(target).await.is_err() {
                    return false;
                }
                raft.wait(Some(HANDOFF_TIMEOUT))
                    .metrics(
                        |metrics| metrics.current_leader != Some(metrics.id),
                        "the lead moved to another member",
                    )
                    .await
                    .is_ok()
            })
        })
        .collect();
    let led = transfers.len();
    // every group at once, bounded by the one timeout each wait carries
    let handed = futures::future::join_all(transfers)
        .await
        .into_iter()
        .filter(|moved| *moved)
        .count();
    (led, handed)
}

/// Write a volatile group's snapshot from its resident partitions, on a task of its own
///
/// # Arguments
///
/// * `dir` - The directory the file goes in
/// * `group` - The group
/// * `table` - Its table
/// * `table_fingerprint` - The table's own fingerprint
/// * `boundary` - The applied position the rows are cut at
/// * `membership` - The membership as of it
/// * `tablets` - The tablets the group serves
/// * `records` - Every resident partition of those tablets, as its key and archived bytes
/// * `trailer` - The remembered requests at or below the boundary and the placement state as of it
/// * `expired_before` - The newest time-ordered identity the group has forgotten
/// * `provenance` - Where the cut is made and which file format it is written in
#[allow(clippy::too_many_arguments)]
async fn write_volatile_snapshot(
    dir: &std::path::Path,
    group: GroupId,
    table: TableId,
    table_fingerprint: u64,
    boundary: crate::server::wal::WalLogId,
    membership: openraft::type_config::alias::StoredMembershipOf<DataConfig>,
    tablets: Vec<u16>,
    records: Vec<(u64, Vec<u8>)>,
    trailer: SnapshotTrailer,
    expired_before: u64,
    provenance: SnapshotProvenance,
) -> std::io::Result<(PathBuf, SnapshotManifest)> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join(snapshot::snapshot_name(group, boundary.index));
    let header = provenance.header(
        table,
        group,
        boundary.index,
        records.len() as u64,
        table_fingerprint,
    );
    let mut writer = SnapshotWriter::create(&path, header).await?;
    for (key, bytes) in &records {
        writer.record(*key, bytes).await?;
    }
    let (total, checksum) = writer.finish(&trailer).await?;
    snapshot::sync_dir(dir).await?;
    let manifest = SnapshotManifest {
        group,
        table,
        table_fingerprint,
        boundary,
        membership,
        tablets,
        records: records.len() as u64,
        total,
        checksum,
        retries: u32::try_from(trailer.retries.len()).unwrap_or(u32::MAX),
        expired_before,
        cluster: ClusterId::default(),
        origin: NodeId::default(),
        created_ms: 0,
    };
    // stamped with where and when it was cut
    Ok((path, provenance.stamp(manifest, &header)))
}

/// A group's placement state as the fixture reads it, every object id in hex
///
/// JSON numbers stop short of an object's 128 bits, so the state is written out here rather than
/// through its serde form, which the sidecar and the trailer write in postcard (F88).
///
/// # Arguments
///
/// * `placement` - The state
fn placement_json(placement: &PlacementState) -> serde_json::Value {
    let groups: Vec<serde_json::Value> = placement
        .groups
        .iter()
        .map(|((consumer, pg), state)| {
            let record: Vec<serde_json::Value> = state
                .record
                .iter()
                .map(|part| {
                    let stripes: Vec<serde_json::Value> = part
                        .stripes
                        .iter()
                        .map(|((object, stripe), missed)| {
                            serde_json::json!([format!("{object:032x}"), stripe, format!("{missed:?}")])
                        })
                        .collect();
                    serde_json::json!({
                        "stripes": stripes,
                        "overflowed": part.overflowed,
                        "drops": part.drops,
                    })
                })
                .collect();
            serde_json::json!([
                [consumer, { "tablet": pg.tablet, "sub": pg.sub }],
                {
                    "epoch": state.epoch,
                    "generation": state.generation,
                    "positions": state.positions,
                    "moving": state.moving.as_ref().map(|moving| serde_json::json!({
                        "id": moving.id,
                        "generation": moving.generation,
                        "positions": moving.positions,
                    })),
                    "record": record,
                }
            ])
        })
        .collect();
    // and where each kind of scrub is in the group's passes (F89), and what its passes judged
    // without a holder, which the cursor's serde leaves out for the sidecar's postcard (F172)
    serde_json::json!({
        "groups": groups,
        "scrub": serde_json::to_value(placement.scrub).unwrap_or_default(),
        "shortfall": {
            "light": serde_json::to_value(placement.scrub.light.shortfall).unwrap_or_default(),
            "deep": serde_json::to_value(placement.scrub.deep.shortfall).unwrap_or_default(),
        },
    })
}

/// Where a group this shard hosts stands, as a sealed segment's hand-off reads it, or none for a
/// group it does not host
/// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step))
///
/// # Arguments
///
/// * `groups` - The shard's groups
/// * `group` - The group
fn hosted_group<D: ShoalDatabase>(
    groups: &BTreeMap<GroupId, Group<D>>,
    group: GroupId,
) -> Option<super::handoff::HostedGroup<D::TableNames>> {
    // the group's table, and its state read once
    let slot = groups.get(&group)?;
    let state = slot.state.borrow();
    Some(super::handoff::HostedGroup {
        table: slot.table,
        checkpoint: state.checkpoint_index(),
        applied: state.applied_index(),
    })
}

/// Send a job to a table's compactor without waiting
///
/// A compactor's channel is unbounded, so a job is refused only once its compactor is gone, which
/// stops the shard as an awaited send's failure did
/// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)).
///
/// # Arguments
///
/// * `sink` - The compactor's channel
/// * `table` - The table, which a refusal names
/// * `job` - The job
///
/// # Errors
///
/// Fails if the channel is closed or, which an unbounded channel never is, full.
fn send_job<T: std::fmt::Display>(
    sink: &AsyncSender<CompactionJob>,
    table: T,
    job: CompactionJob,
) -> Result<(), ServerError> {
    // kanal answers a full channel `Ok(false)` and drops the job, so that is a refusal too
    match sink.try_send(job) {
        Ok(true) => Ok(()),
        Ok(false) => Err(ServerError::GlommioGeneric(format!(
            "{table}'s compactor's channel is full"
        ))),
        Err(error) => Err(error.into()),
    }
}

/// Say which group holds a sealed WAL segment from the compactors, once it has for a while
///
/// A segment is handed on only once every group with frames in it applied past them, and every
/// later segment and every group's checkpoint on the shard wait behind it. The fixture's
/// lost-response test saw a restarted node's checkpoint stay at zero for a minute with nothing
/// logged (item 142); this names the group, where it applied to and what it waits for.
///
/// # Arguments
///
/// * `replication` - The shard's replication state
/// * `generation` - The segment
/// * `group` - The group it waits on
/// * `last` - The index of the group's last frame in it
fn note_unresolved<D: ShoalDatabase>(
    replication: &mut Replication<D>,
    generation: u64,
    group: GroupId,
    last: u64,
) {
    let now = Instant::now();
    // a new wait starts its clock; the same one keeps it
    let (since, said) = match replication.unresolved {
        Some((at, waiting, since, said)) if at == generation && waiting == group => (since, said),
        _ => (now, now),
    };
    replication.unresolved = Some((generation, group, since, said));
    if now.duration_since(since) < UNRESOLVED_AFTER || now.duration_since(said) < UNRESOLVED_AFTER
    {
        return;
    }
    replication.unresolved = Some((generation, group, since, now));
    let (applied, committed, installing, core) = replication.groups.get(&group).map_or(
        (0, None, false, None),
        |slot| {
            let state = slot.state.borrow();
            (
                state.applied_index(),
                slot.raft
                    .as_ref()
                    .and_then(|raft| raft.metrics().borrow_watched().committed.as_ref().map(|id| id.index)),
                state.installing,
                slot.core_dead.clone(),
            )
        },
    );
    event!(Level::WARN, msg = "a sealed wal segment waits on a group that has not applied past it", generation, group = %group, applied, last, ?committed, installing, ?core, waited_secs = now.duration_since(since).as_secs());
}

/// How long a sealed segment waits on one group before the wait is said, and how often again
const UNRESOLVED_AFTER: Duration = Duration::from_secs(30);

/// The membership as of a boundary: the newest of the candidates applied at or below it
///
/// The candidates are the checkpoint's membership first and every one applied since, so a cut
/// carries what the receiver's log will continue from rather than a membership whose entry
/// arrives after the install ([F45](../../../../docs/src/features/replica-migration.md)).
///
/// # Arguments
///
/// * `memberships` - The candidates, oldest first
/// * `boundary` - The cut's boundary
#[must_use]
pub fn membership_as_of(
    memberships: &[openraft::type_config::alias::StoredMembershipOf<DataConfig>],
    boundary: u64,
) -> openraft::type_config::alias::StoredMembershipOf<DataConfig> {
    memberships
        .iter()
        .rev()
        .find(|membership| {
            membership
                .log_id()
                .as_ref()
                .is_none_or(|log_id| log_id.index <= boundary)
        })
        .cloned()
        .unwrap_or_default()
}

/// The openraft configuration a group runs under
///
/// The heartbeat is a tenth of the failover base and the election timeout is one to two of
/// it, so the policy every node agreed about is what decides how fast a leader is missed. A
/// volatile group's members lose their log on every restart by design, so its leader is told
/// to take a follower that comes back empty as a follower to feed from the start rather than
/// as the bug openraft otherwise stops on; a durable group's log survives, and a member of one
/// that comes back short has lost what it acknowledged, which the leader refuses to paper over.
///
/// # Arguments
///
/// * `cluster` - The cluster block
/// * `failover_ms` - The failover base, in milliseconds: the map's, or the block's until a map carries one
/// * `group` - The group
fn group_config(
    cluster: &crate::server::conf::Cluster,
    failover_ms: u64,
    group: GroupId,
) -> Arc<Config> {
    let base = failover_ms.max(100);
    let config = Config {
        cluster_name: format!("group-{group}"),
        heartbeat_interval: (base / 10).max(10),
        // a follower that acknowledged replication within a heartbeat interval is not sent a
        // heartbeat as well: the acknowledgement proves the same liveness and moves the lease
        // the same way ([O65](../../../../docs/src/appendix/optimizations.md#o65-heartbeats-to-followers-that-just-acknowledged-replication)).
        // openraft needs interval + this + a tick under the election timeout, and a tenth, a
        // tenth and a fifth of a tenth are
        heartbeat_min_interval: Some((base / 10).max(10)),
        // openraft's follower lease is `election_timeout_max`, and a follower stands only once
        // the lease and then a randomized timeout have both passed, so a dead leader is
        // replaced within [max + min, 2 × max) of its last heartbeat. With max at twice the
        // base that was three to four times the base, 15 to 20 s at the default. The base is
        // now the lease itself, and the election follows within half of it to the whole: a
        // window of one and a half to two bases, with a lease of ten heartbeats and a
        // candidate standing after fifteen to twenty
        // ([F62](../../../../docs/src/features/failover-window.md))
        election_timeout_min: (base / 2).max(50),
        election_timeout_max: base,
        // a member asks whether it would be granted before it stands, so one that nobody
        // answers, or whose group still has a leader its peers hear from, never raises its
        // term: a node cut off by dropped packets keeps its links up and is not isolated as
        // #106 judges it, and its return at a higher term unseated healthy leaders
        // ([Resolved #144](../../../../docs/src/appendix/resolved/post-heal-elections.md))
        enable_pre_vote: Some(true),
        enable_leader_restore: Some(false),
        snapshot_policy: SnapshotPolicy::LogsSinceLast(cluster.replication.checkpoint_entries),
        max_in_snapshot_log_to_keep: cluster.replication.retained_entries,
        // a whole transfer's budget: openraft's default is a fifth of a second, which no
        // snapshot of any size completes in ([F43](../../../../docs/src/features/node-recovery.md))
        // truncation cannot happen: a transfer's budget is minutes, not weeks
        #[allow(clippy::cast_possible_truncation)]
        install_snapshot_timeout: cluster.replication.snapshot_timeout.duration().as_millis()
            as u64,
        // a follower whose log is shorter than what it acknowledged lost its disk: the
        // follower is the one that is wrong, and the leader resets its progress and feeds it
        // again - from the log, or past the purge point from a snapshot - rather than stopping
        // the process every group on this shard shares
        // ([Resolved #99](../../../../docs/src/appendix/resolved/durable-log-reversion.md)).
        // a volatile group's members lose their log on every restart by design
        allow_log_reversion: Some(true),
        // openraft keeps a log of each entry's stages only with its `runtime-stats` feature, which
        // Shoal leaves off, and still sized six ranges of 1,024 a group for it; one is the least
        // it accepts (O158)
        log_stage_capacity: Some(1),
        ..Config::default()
    };
    // the defaults validate, and every field set above is within what validate accepts
    Arc::new(config.validate().unwrap_or_default())
}

/// How long the fixture's scrub verb waits for every member's report
const FIXTURE_SCRUB_TIMEOUT: Duration = Duration::from_secs(60);

/// Build a group's handle on a task of its own, after shutting an old one down if there is one
///
/// # Arguments
///
/// * `tx` - The loop, which hears `GroupUp`
/// * `me` - This node
/// * `spec` - The group
/// * `config` - Its timers
/// * `network` - Its network
/// * `store` - Its log
/// * `machine` - Its state machine
/// * `previous` - The handle to shut down first, for a restart
/// * `held_before` - Whether this is a volatile copy that held the group in a run that is over
#[allow(clippy::too_many_arguments)]
fn spawn_group_start<D: ShoalDatabase>(
    tx: AsyncSender<ServerMsg<D>>,
    me: NodeId,
    spec: GroupSpec,
    config: Arc<Config>,
    network: GroupNetwork,
    store: GroupStore,
    machine: GroupMachine<D>,
    previous: Option<Raft<DataConfig, GroupMachine<D>>>,
    held_before: bool,
) {
    let addr = ShardAddr::new(me, spec.mine);
    // a learner is never the primary, whatever slot the target puts it in
    let primary = spec.is_primary(me) && !spec.learner;
    glommio::spawn_local(async move {
        // the old handle first, whole, so two cores never share one log
        if let Some(previous) = previous {
            let _ = previous.shutdown().await;
        }
        let outcome = start_group(
            addr,
            spec,
            config,
            network,
            store,
            machine,
            primary,
            held_before,
        )
        .await;
        let _ = tx
            .send(ServerMsg::GroupUp {
                group: network_group(&outcome),
                raft: outcome.map(|(_, raft)| raft).map_err(|(_, error)| error),
            })
            .await;
    })
    .detach();
}

/// The group a start outcome is for
///
/// # Arguments
///
/// * `outcome` - What starting the group came to
fn network_group<D: ShoalDatabase>(
    outcome: &Result<(GroupId, Raft<DataConfig, GroupMachine<D>>), (GroupId, String)>,
) -> GroupId {
    match outcome {
        Ok((group, _)) => *group,
        Err((group, _)) => *group,
    }
}

/// Build a group's handle, initialize it if it is fresh, and elect the primary
///
/// # Arguments
///
/// * `me` - This shard's address
/// * `spec` - The group
/// * `config` - The openraft configuration
/// * `network` - The group's network
/// * `store` - Its log store
/// * `machine` - Its state machine
/// * `primary` - Whether this shard is the placement primary, which elects first
#[allow(clippy::too_many_arguments)]
async fn start_group<D: ShoalDatabase>(
    me: ShardAddr,
    spec: GroupSpec,
    config: Arc<Config>,
    network: GroupNetwork,
    store: GroupStore,
    machine: GroupMachine<D>,
    primary: bool,
    held_before: bool,
) -> Result<(GroupId, Raft<DataConfig, GroupMachine<D>>), (GroupId, String)> {
    let group = spec.id;
    let raft = Raft::<DataConfig, GroupMachine<D>>::new(me, config, network, store, machine)
        .await
        .map_err(|error| (group, format!("building the group: {error}")))?;
    // a copy a test holds from standing is built held, and its head start below ends held too
    // (item 142)
    if crate::server::faults::elections_held(group.0) {
        raft.runtime_config().elect(false);
    }
    // a fresh group is initialized by its placement primary alone: openraft's initialize writes
    // a membership entry whose log id names the node that wrote it, so two members initializing
    // the same group would each hold a different entry at index zero and refuse each other's
    // votes until the greater address won. The others start with no membership at all, which
    // is what accepts the primary's first append; initialize elects, so the primary asks for the
    // lead at once and the timer retries until its peers have the group up
    let initialized = match raft.is_initialized().await {
        Ok(initialized) => initialized,
        Err(error) => {
            return Err((
                group,
                format!("asking whether the group is initialized: {error}"),
            ))
        }
    };
    // the membership a fresh group starts with: the members that can vote, since one the
    // cluster tombstoned would be waited on forever
    let members: BTreeMap<ShardAddr, ShardAddr> = spec
        .voters
        .iter()
        .map(|member| (*member, *member))
        .collect();
    // a learner initializes nothing and elects nobody: the group exists on its members, and
    // the leader's replication is what brings this copy up
    // ([F45](../../../../docs/src/features/replica-migration.md))
    if spec.learner {
        event!(Level::INFO, msg = "built a tablet group as its learner", group = %group, members = spec.members.len());
        return Ok((group, raft));
    }
    // a volatile copy that held the group before and is empty now lost its memory, and does
    // not initialize the group again as though it were new: the members that kept theirs
    // lead and feed it, and if none did the head start below initializes it after the grace
    // ([Resolved #109](../../../../docs/src/appendix/resolved/volatile-majority-loss.md))
    let lost_memory = held_before && !initialized;
    if lost_memory {
        event!(Level::WARN, msg = "a volatile copy came back empty; it waits to be fed rather than initializing the group again", group = %group);
    }
    // a group of one voter has nobody to be fed by, and initializes itself either way
    if !initialized && (spec.voters.len() == 1 || (primary && !lost_memory)) {
        if let Err(error) = raft.initialize(members.clone()).await {
            // said where it is read: a refusal is a copy whose vote or log is past a fresh start, and
            // one whose vote moved with no membership in its log can never be initialized (item 329)
            event!(Level::INFO, msg = "a group's initialize was refused", group = %group, %error);
        }
    }
    // the others grant the primary a head start: they do not stand for election themselves
    // until two election timeouts have passed, so the first leader of a healthy group is the
    // placement primary. After that any member may win, which is what a failover needs - and
    // a group the primary never brought up is initialized by whichever member notices first
    // and a member restarted with a vote that names itself as the leader - a leader that died
    // and came back - does not stand for one lease length: its followers refuse it while their
    // lease of it has not lapsed, and every ask would bump the term for nothing while the
    // survivors' own election waits on the same lease
    // ([Resolved #103](../../../../docs/src/appendix/resolved/returning-leader.md))
    //
    // the loaded vote is read rather than `current_leader`: with leader restore off openraft
    // demotes a self-vote to an uncommitted one at startup, so the metrics name no leader
    // while the vote still says who it was
    let returning_leader = initialized && spec.voters.len() > 1 && {
        let metrics = raft.metrics();
        let vote = metrics.borrow_watched().vote.clone();
        vote.leader_id().node_id == me && vote.leader_id().term > 0
    };
    if returning_leader {
        raft.runtime_config().elect(false);
        let lease = Duration::from_millis(raft.config().election_timeout_max);
        let handle = raft.clone();
        glommio::spawn_local(async move {
            glommio::timer::sleep(lease).await;
            handle
                .runtime_config()
                .elect(!crate::server::faults::elections_held(group.0));
        })
        .detach();
        event!(Level::INFO, msg = "a returning leader waits out its old lease before standing", group = %group, lease_ms = lease.as_millis() as u64);
    }
    if spec.voters.len() > 1 && (!primary || lost_memory) && !returning_leader {
        raft.runtime_config().elect(false);
        // four leases, twice a failover's window: the primary has had every chance to
        // initialize the group and lead it before anybody else stands. two of the old double
        // leases, the same four bases ([F62](../../../../docs/src/features/failover-window.md))
        let head_start = Duration::from_millis(raft.config().election_timeout_max * 4);
        let handle = raft.clone();
        glommio::spawn_local(async move {
            glommio::timer::sleep(head_start).await;
            if let Ok(false) = handle.is_initialized().await {
                event!(Level::WARN, msg = "a group's primary never initialized it; initializing", group = %group);
                if let Err(error) = handle.initialize(members).await {
                    // said where it is read, as the primary's is (item 329)
                    event!(Level::INFO, msg = "a group's initialize after its head start was refused", group = %group, %error);
                }
            }
            handle
                .runtime_config()
                .elect(!crate::server::faults::elections_held(group.0));
        })
        .detach();
    }
    Ok((group, raft))
}

/// Propose a command through a group, following the leader one hop if it is elsewhere
///
/// # Arguments
///
/// * `raft` - This shard's handle on the group, if it is up
/// * `network` - The shard's network, for the hop
/// * `state` - This copy's state, which says whether it is installing a snapshot
/// * `group` - The group
/// * `me` - This shard's address
/// * `command` - The command
/// * `deadline` - How long to wait in all
/// * `may_hop` - Whether a leader elsewhere may be asked; a proposal that already hopped may not
/// * `all` - Whether every voter has to have the entry durable before it is answered
/// * `hop` - Set to the leader the proposal hopped to, if it did
///   ([F74](../../../../docs/src/features/client-routing.md))
#[allow(clippy::too_many_arguments)]
async fn propose_through<D: ShoalDatabase>(
    raft: Option<&Raft<DataConfig, GroupMachine<D>>>,
    network: &ShardNetwork,
    state: &Rc<RefCell<MachineState>>,
    gate: &ProposalGate,
    disk_low: Option<(u64, u64)>,
    group: GroupId,
    me: ShardAddr,
    command: Command,
    deadline: Duration,
    may_hop: bool,
    all: bool,
    hop: &std::cell::Cell<Option<ShardAddr>>,
) -> ProposalOutcome {
    let Some(raft) = raft else {
        return ProposalOutcome::NotLeader(format!(
            "group {group} is still starting on this shard"
        ));
    };
    let started = Instant::now();
    // the write's place in openraft, taken only where it is about to be appended and let go
    // whenever it turns out not to be
    let mut permit: Option<ProposalPermit> = None;
    let outcome = loop {
        let remaining = deadline.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return ProposalOutcome::NotLeader(format!(
                "no leader of group {group} took the write within the deadline"
            ));
        }
        // one look at the handle's metrics for every judgement below, under the watch's lock
        // and without a copy: this runs for every write a leader takes
        let (lease, quiet) = {
            let metrics = raft.metrics();
            let metrics = metrics.borrow_watched();
            (
                Lease::judge(&metrics, me, Lease::length(raft)),
                Lease::quiet_of(&metrics, network),
            )
        };
        let leads = matches!(lease, Lease::Leads | Lease::NotStarted);
        // a lease that lapsed is a definite refusal before anything is appended: openraft would
        // refuse the write with an empty hint, and waiting for "a leader" on a handle that
        // names itself is satisfied at once ([F42](../../../../docs/src/features/primary-failover.md))
        if lease == Lease::Lapsed {
            return ProposalOutcome::NotLeader(format!(
                "the lease of {me} on group {group} lapsed: no quorum acknowledged it within {:?}",
                Lease::length(raft)
            ));
        }
        // a leader on a node under the append reserve appends nothing more: the write is refused
        // before it is appended, and the lead is being handed to a member with the space
        // ([Resolved #156](../../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md))
        if let Some((free, reserve)) = disk_low {
            if leads {
                return ProposalOutcome::NotLeader(format!(
                    "{me} leads group {group} but its storage has {free} bytes free, under the {reserve} byte append reserve; its lead is being handed on"
                ));
            }
        }
        // a leader no quorum has answered for as long as a silent peer is judged by cannot
        // commit, whatever openraft's longer lease says: refused before anything is appended
        // ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md))
        if let Some(quiet) = quiet {
            return ProposalOutcome::NotLeader(format!(
                "{me} leads group {group} but no quorum of its members' nodes has been heard from for {quiet:?}; the write was not appended"
            ));
        }
        // a leader lets the write into openraft only through the gate: past the bound it waits
        // there, where nothing is appended, and a write whose turn does not come within a quarter
        // of its budget is refused `Shedding` - definite - rather than queued to an unknown outcome
        // ([Resolved #129](../../../../docs/src/appendix/resolved/overload-sheds.md)). Counted
        // here, where it is decided, so a write hopped to this leader is counted once, on it
        // ([item 357](../../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
        if permit.is_none() && leads {
            match gate.enter(remaining).await {
                Ok(entered) => permit = Some(entered),
                Err(waited) => {
                    let why = format!(
                        "group {group} has {} writes in its log queue on {me}, and this one waited {waited:?} for a place",
                        gate.in_flight()
                    );
                    crate::server::sheds::note(WriteShedCause::Gate, &why);
                    return ProposalOutcome::Shed(why);
                }
            }
        }
        let remaining = deadline.saturating_sub(started.elapsed());
        // the write in openraft, watched as it waits: a leader that falls quiet after taking it
        // cannot commit it, and holding the client for the rest of the deadline is what held
        // every pipelined client through a silent partition's first seconds. Given up on then,
        // it is unknown, since it was appended
        // ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md))
        let waiting = Instant::now();
        let mut write = std::pin::pin!(raft.client_write(command.clone()));
        let written = loop {
            let left = remaining.saturating_sub(waiting.elapsed());
            if left.is_zero() {
                break Err(());
            }
            match glommio::timer::timeout(left.min(QUIET_POLL), async {
                Ok((&mut write).await)
            })
            .await
            {
                Ok(written) => break Ok(written),
                Err(_) => {
                    if let Some(quiet) = Lease::quorum_quiet(raft, network) {
                        return ProposalOutcome::Unknown(format!(
                            "{me} took the write for group {group} and then no quorum of its members' nodes was heard from for {quiet:?}; it may yet commit"
                        ));
                    }
                }
            }
        };
        match written {
            // the leader took it and did not commit it in time: it may yet
            Err(_) => {
                return ProposalOutcome::Unknown(format!(
                    "group {group} did not commit the write within the deadline"
                ))
            }
            Ok(Ok(response)) => {
                let index = response.log_id.index;
                // `All` waits, after the commit, until every voter's matched index covers
                // the entry: a follower acknowledges an append only once its own sync
                // completed, so a matched index is a durable one
                // ([C5](../../../../docs/src/distributed/replication.md), "the quorum gate")
                if all {
                    let remaining = deadline.saturating_sub(started.elapsed());
                    let voters: Vec<ShardAddr> = raft.voter_ids().collect();
                    let covered = raft
                        .wait(Some(remaining))
                        .metrics(
                            |metrics| {
                                metrics.replication.as_ref().is_some_and(|matched| {
                                    voters.iter().all(|voter| {
                                        *voter == me
                                            || matched
                                                .get(voter)
                                                .and_then(|log_id| log_id.as_ref())
                                                .is_some_and(|log_id| log_id.index >= index)
                                    })
                                })
                            },
                            "every voter durable",
                        )
                        .await;
                    if covered.is_err() {
                        return ProposalOutcome::Unknown(format!(
                            "group {group} committed the write but not every voter made it durable within the deadline"
                        ));
                    }
                }
                break ProposalOutcome::Answered {
                    outcome: response.data,
                    index,
                };
            }
            Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(forward)))) => {
                // nothing was appended, so the place in openraft goes back to the next write
                permit = None;
                match forward.leader_node.or(forward.leader_id) {
                    // a hint naming this shard is a lease that has not started: wait for it
                    Some(leader) if leader == me => {
                        glommio::timer::sleep(LEASE_POLL).await;
                    }
                    // the leader is elsewhere: one hop, and no more
                    Some(leader) => {
                        if !may_hop {
                            return ProposalOutcome::NotLeader(format!(
                                "group {group} is led by {leader}, not here"
                            ));
                        }
                        let remaining = deadline.saturating_sub(started.elapsed());
                        // the hop a client that sent this write to its leader would not need
                        hop.set(Some(leader));
                        let peer = ShardPeer::new(leader, network.clone());
                        break match peer.propose(group, command.encode(), remaining).await {
                            Ok(bytes) => postcard::from_bytes::<ProposalOutcome>(&bytes)
                                .unwrap_or_else(|error| {
                                    ProposalOutcome::Failed(format!(
                                        "decoding the leader's answer: {error}"
                                    ))
                                }),
                            Err(RpcFailure::NotSent(msg)) => ProposalOutcome::NotLeader(msg),
                            Err(RpcFailure::Remote(msg)) => ProposalOutcome::Failed(msg),
                            Err(RpcFailure::Unreachable(msg)) => ProposalOutcome::Unknown(msg),
                        };
                    }
                    // an empty hint: this shard's own lease has not started or has lapsed, or
                    // nobody leads - judged from the handle rather than waited on, since a
                    // wait for "a leader" on a handle that names itself returns at once
                    None => match Lease::of(raft, me) {
                        Lease::Lapsed => {
                            return ProposalOutcome::NotLeader(format!(
                                "the lease of {me} on group {group} lapsed: no quorum acknowledged it within {:?}",
                                Lease::length(raft)
                            ));
                        }
                        Lease::NotStarted | Lease::Leads | Lease::Elsewhere(_) => {
                            glommio::timer::sleep(LEASE_POLL).await
                        }
                        // a hop that landed here while nobody leads is refused at once: the
                        // node that hopped named this member from a stale hint, and waiting
                        // the election out would hold its client for the whole forwarded
                        // deadline when a refusal lets it ask again elsewhere. A group that
                        // has never voted is starting, not failing over, and a hop waits for
                        // its first leader as it always did
                        // ([Resolved #103](../../../../docs/src/appendix/resolved/returning-leader.md))
                        Lease::Electing if !may_hop && has_voted(raft) => {
                            return ProposalOutcome::NotLeader(format!(
                                "group {group} is electing on {me}; nobody leads it here yet"
                            ));
                        }
                        // a client's own proposal waits for the election, since the client is
                        // already at the only node it knows
                        Lease::Electing => {
                            let remaining = deadline.saturating_sub(started.elapsed());
                            let elected = raft
                                .wait(Some(remaining))
                                .metrics(|metrics| metrics.current_leader.is_some(), "a leader")
                                .await;
                            if elected.is_err() {
                                return ProposalOutcome::NotLeader(format!(
                                    "group {group} elected no leader within the deadline"
                                ));
                            }
                        }
                    },
                }
            }
            Ok(Err(error)) => {
                return ProposalOutcome::Failed(format!("writing to group {group}: {error}"))
            }
        }
    };
    // a write is acknowledged once this shard's own replica has applied it, so a read that
    // follows on the node that accepted the write sees it; a leader has by the time it
    // answers, a follower once the commit reaches it, which is what the wait is for
    if let ProposalOutcome::Answered { index, .. } = &outcome {
        let remaining = deadline.saturating_sub(started.elapsed());
        let committed = Instant::now();
        let end = wait_applied_here(raft, state, *index, remaining).await;
        // counted, so what this copy cost an answer is told from the commit (item 291)
        network.note_apply_wait(committed.elapsed(), end);
    }
    outcome
}

/// Wait for this copy to apply a committed write, for at most two heartbeat intervals
///
/// A copy that is installing a snapshot applies nothing until the install ends, one waiting for
/// a snapshot to begin applies nothing at all, and one catching up from the log applies the
/// whole backlog before this write. Waiting on any of them held a committed write for up to the
/// whole write timeout and then answered it anyway. A follower that is keeping up hears a
/// commit within one heartbeat, so the wait ends when the index is applied, when the copy is
/// installing, or two heartbeat intervals after it began. The write's session token is what a
/// later read is served past either way
/// ([Resolved #145](../../../../docs/src/appendix/resolved/apply-wait-on-a-stalled-copy.md),
/// [Resolved #146](../../../../docs/src/appendix/resolved/apply-wait-on-a-lagging-copy.md)).
///
/// # Arguments
///
/// * `raft` - This copy's handle
/// * `state` - This copy's state, which says whether it is installing
/// * `index` - The index the write committed at
/// * `remaining` - What is left of the write's deadline
async fn wait_applied_here<D: ShoalDatabase>(
    raft: &Raft<DataConfig, GroupMachine<D>>,
    state: &Rc<RefCell<MachineState>>,
    index: u64,
    remaining: Duration,
) -> ApplyWaitEnd {
    // two heartbeats, or one poll for a copy whose last wait ran out, or what is left of the
    // deadline if that is less ([O76](../../../../docs/src/appendix/optimizations.md#o76-a-write-through-a-lagging-copy-waits-its-whole-apply-bound))
    let bound = if state.borrow().apply_lagging {
        APPLY_POLL
    } else {
        Duration::from_millis(raft.config().heartbeat_interval.saturating_mul(2))
    };
    let until = Instant::now() + bound.min(remaining);
    loop {
        // applied here: the answer can go, and the copy is keeping up
        if applied_of(raft) >= index {
            state.borrow_mut().apply_lagging = false;
            return ApplyWaitEnd::Applied;
        }
        // an install applies nothing until it ends
        if state.borrow().installing {
            return ApplyWaitEnd::Installing;
        }
        // out of time: answered unapplied, and the next write through this copy waits a poll
        let now = Instant::now();
        if now >= until {
            state.borrow_mut().apply_lagging = true;
            return ApplyWaitEnd::RanOut;
        }
        // wait a little for the apply, then look again
        let step = APPLY_POLL.min(until - now);
        let _ = raft
            .wait(Some(step))
            .applied_index_at_least(Some(index), "the write applied on this replica")
            .await;
    }
}

/// The last index a copy applied, or zero
///
/// # Arguments
///
/// * `raft` - The copy's handle
fn applied_of<D: ShoalDatabase>(raft: &Raft<DataConfig, GroupMachine<D>>) -> u64 {
    // the metrics hold what the state machine last reported
    let metrics = raft.metrics();
    let applied = metrics
        .borrow_watched()
        .last_applied
        .as_ref()
        .map_or(0, |log_id| log_id.index);
    applied
}

/// How often a wait for a write's apply here looks again at whether the copy is applying
const APPLY_POLL: Duration = Duration::from_millis(50);

/// Whether a group has ever voted, as this copy knows it
///
/// A copy whose vote is at term zero is in a group electing its first leader; one past it is
/// in a group that had a leader and is choosing another.
///
/// # Arguments
///
/// * `raft` - This copy's handle
fn has_voted<D: ShoalDatabase>(raft: &Raft<DataConfig, GroupMachine<D>>) -> bool {
    // the vote's term, which the first election moves off zero
    let metrics = raft.metrics();
    let voted = metrics.borrow_watched().vote.leader_id().term > 0;
    voted
}

/// Encode an answer for the replication lane
///
/// # Arguments
///
/// * `id` - The request's correlation id
/// * `value` - The answer
fn encode_reply<T: serde::Serialize>(id: u64, value: &T) -> ReplicateReply {
    match postcard::to_allocvec(value) {
        Ok(bytes) => ReplicateReply::ok(id, bytes),
        Err(error) => ReplicateReply::error(id, format!("encoding an answer: {error}")),
    }
}

/// The client id a peer connection's proposal answers under, which is the correlation id
#[allow(dead_code)]
fn peer_client(id: u64) -> Uuid {
    Uuid::from_u64_pair(id, 0)
}

#[cfg(test)]
mod tests {
    use super::{
        grants_above_floor, grants_to_empty_candidate, may_lead, send_report, takes_lead, ReportParts, ReportSent,
        RpcFailure, WalLogId, BALANCE_LAG,
    };
    use crate::server::control::{offer, ControlRequest, NotTaken};
    use crate::server::replication::ShardReplication;
    use crate::shared::identity::ShardAddr;
    use std::time::Duration;

    /// A report the control thread's full channel refused is sent again on the next round
    ///
    /// It used to be held as the last one sent though the channel dropped it, so nothing sent it
    /// again until something in it moved, which on an idle shard can be never
    /// ([Resolved #489](../../../../docs/src/appendix/resolved/full-control-channel-read-as-sent.md)).
    #[test]
    fn a_report_the_full_control_channel_refused_is_sent_on_the_next_round() {
        let (control, requests) = kanal::bounded::<ControlRequest>(1);
        let mut last = None;
        let first = ShardReplication {
            shard: 3,
            ..ShardReplication::default()
        };
        let second = ShardReplication {
            shard: 3,
            pending_bytes: 1,
            ..ShardReplication::default()
        };
        // the first round's report is taken
        let sent = send_report(&control, &mut last, first.clone(), &mut ReportParts::timed());
        assert_eq!(sent, ReportSent::Sent);
        assert!(matches!(requests.try_recv(), Ok(Some(ControlRequest::Replication(report))) if *report == first));
        // the channel full when the next round's report moved
        offer(&control, ControlRequest::Shutdown).expect("a drained channel takes a request");
        let refused = send_report(&control, &mut last, second.clone(), &mut ReportParts::timed());
        assert_eq!(refused, ReportSent::NotTaken(NotTaken::Busy));
        assert_eq!(last.as_deref(), Some(&first), "a report not taken is not the last one sent");
        // drained, the next round's report, the same as the one refused, is sent again
        assert!(matches!(requests.try_recv(), Ok(Some(ControlRequest::Shutdown))));
        let again = send_report(&control, &mut last, second.clone(), &mut ReportParts::timed());
        assert_eq!(again, ReportSent::Sent);
        assert!(matches!(requests.try_recv(), Ok(Some(ControlRequest::Replication(report))) if *report == second));
        // and once it is taken, a round that finds nothing moved sends nothing
        let after = send_report(&control, &mut last, second, &mut ReportParts::timed());
        assert_eq!(after, ReportSent::Unchanged);
        assert!(matches!(requests.try_recv(), Ok(None)));
    }

    /// An empty volatile copy that lost its memory grants no vote at all for the grace
    ///
    /// The rule of [Resolved #142](../../../../docs/src/appendix/resolved/volatile-amnesiac-vote.md)
    /// and [Resolved #109](../../../../docs/src/appendix/resolved/volatile-majority-loss.md),
    /// judged case by case: a durable copy grants as openraft would, a copy that never held the
    /// group grants, a copy holding a log grants; an empty copy that lost its memory grants
    /// nothing for the grace, then to a candidate with a real log, then to any.
    #[test]
    fn an_empty_volatile_copy_grants_no_vote_for_the_grace() {
        let grace = Duration::from_secs(4);
        let fresh = Duration::from_millis(100);
        let after = grace + Duration::from_millis(100);
        let later = grace + grace / 2;
        // a durable copy never judges: openraft does
        assert!(grants_to_empty_candidate(false, true, None, None, fresh, grace));
        // a copy that never held the group is a fresh group's copy, and grants
        assert!(grants_to_empty_candidate(true, false, None, None, fresh, grace));
        assert!(grants_to_empty_candidate(true, false, None, Some(0), fresh, grace));
        // a copy that holds a log again judges the candidate the way openraft does
        assert!(grants_to_empty_candidate(true, true, Some(8), None, fresh, grace));
        assert!(grants_to_empty_candidate(true, true, Some(8), Some(0), fresh, grace));
        // an empty copy that lost its memory grants nothing for the grace, not even to a
        // candidate with a real log: that candidate may be missing what this copy acknowledged
        assert!(!grants_to_empty_candidate(true, true, None, Some(8), fresh, grace));
        assert!(!grants_to_empty_candidate(true, true, Some(0), Some(1), fresh, grace));
        assert!(!grants_to_empty_candidate(true, true, None, None, fresh, grace));
        assert!(!grants_to_empty_candidate(true, true, Some(0), Some(0), fresh, grace));
        // after the grace, the survivor with a real log is granted
        assert!(grants_to_empty_candidate(true, true, None, Some(8), after, grace));
        assert!(grants_to_empty_candidate(true, true, Some(0), Some(1), after, grace));
        // and not another empty, whether it has nothing or the bootstrap entry alone
        assert!(!grants_to_empty_candidate(true, true, None, None, after, grace));
        assert!(!grants_to_empty_candidate(true, true, None, Some(0), after, grace));
        assert!(!grants_to_empty_candidate(true, true, Some(0), Some(0), after, grace));
        // until half a grace more: the whole group lost its memory
        assert!(grants_to_empty_candidate(true, true, None, Some(0), later, grace));
        assert!(grants_to_empty_candidate(true, true, None, None, grace * 2, grace));
    }

    /// The rule of [Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md),
    /// judged case by case: a copy under no floor grants as openraft would, one fed past its floor
    /// grants, and one below it grants only to a candidate at or past the floor, compared by term
    /// before index, with no grace.
    #[test]
    fn a_copy_below_its_floor_grants_only_to_a_candidate_past_it() {
        use openraft::vote::RaftLeaderId as _;
        let at = |term: u64, index: u64| -> WalLogId {
            openraft::LogId::new(
                crate::server::wal::LeaderId::new(term, ShardAddr::from(1)),
                index,
            )
        };
        let floor = at(3, 40);
        // no floor: openraft judges
        assert!(grants_above_floor(None, None, None));
        // fed past the floor: openraft judges
        assert!(grants_above_floor(Some(&floor), Some(40), None));
        assert!(grants_above_floor(Some(&floor), Some(41), Some(&at(1, 2))));
        // below it: an empty candidate, or one behind the floor, is refused
        assert!(!grants_above_floor(Some(&floor), None, None));
        assert!(!grants_above_floor(Some(&floor), Some(12), Some(&at(3, 39))));
        // a candidate at a later index of an older term is behind it
        assert!(!grants_above_floor(Some(&floor), None, Some(&at(2, 90))));
        // a candidate at or past it holds what this copy held
        assert!(grants_above_floor(Some(&floor), None, Some(&at(3, 40))));
        assert!(grants_above_floor(Some(&floor), None, Some(&at(4, 10))));
    }

    /// A copy still applying more than the lag of what it was told committed may not lead, and
    /// one within it may, as the disk and the links allow (item 494)
    ///
    /// The answer looked at the disk and the links alone, so a member restarted behind was handed
    /// its leads while it still applied tens of thousands of entries, and every write to those
    /// groups waited behind its backlog
    /// ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md)).
    #[test]
    fn a_copy_still_applying_may_not_lead() {
        // caught up, or within the lag: yes
        assert!(may_lead(false, false, 100, 100));
        assert!(may_lead(false, false, 100, 100 + BALANCE_LAG));
        // applied past a commit it heard of before it was fed, or nothing either way: yes
        assert!(may_lead(false, false, 120, 100));
        assert!(may_lead(false, false, 0, 0));
        // one past the lag behind, or a backlog of thousands: no
        assert!(!may_lead(false, false, 100, 101 + BALANCE_LAG));
        assert!(!may_lead(false, false, 7, 40_000));
        // the disk and the links still decide for a copy that is caught up
        assert!(!may_lead(true, false, 100, 100));
        assert!(!may_lead(false, true, 100, 100));
        assert!(!may_lead(true, true, 7, 40_000));
    }

    /// A `MayLead` ask never sent or never answered keeps the lead where it is, and a refusal, an
    /// older build's, hands it back (item 494)
    ///
    /// Any failed ask counted as a yes, so a member too busy to answer within the timeout was
    /// handed the lead all the same
    /// ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md)).
    #[test]
    fn an_unanswered_may_lead_keeps_the_lead() {
        // the primary's own answer
        assert!(takes_lead(&Ok(true)));
        assert!(!takes_lead(&Ok(false)));
        // a refusal: a member on an older build that does not know the question
        assert!(takes_lead(&Err(RpcFailure::Remote("unknown kind".to_string()))));
        // never sent, or not answered in time: a member too busy or too far to lead
        assert!(!takes_lead(&Err(RpcFailure::NotSent("queue full".to_string()))));
        assert!(!takes_lead(&Err(RpcFailure::Unreachable("deadline passed".to_string()))));
    }
    /// The timers a group runs with are the ones derived from the base, not openraft's defaults (O65)
    ///
    /// `group_config` falls back to openraft's defaults if its config does not validate, which
    /// would silently drop every timer derived from the failover base; heartbeat suppression
    /// adds a constraint (interval + minimum interval + a tick under the election timeout) that
    /// could be the one that fails ([O65](../../../../docs/src/appendix/optimizations.md#o65-heartbeats-to-followers-that-just-acknowledged-replication)).
    #[test]
    fn a_group_config_keeps_the_timers_its_base_derives() {
        let cluster = crate::server::conf::Cluster::default();
        for base in [100u64, 1_000, 5_000, 30_000] {
            let config = super::group_config(&cluster, base, crate::shared::identity::GroupId(7));
            assert_eq!(config.election_timeout_min, base / 2, "base {base}");
            assert_eq!(config.election_timeout_max, base, "base {base}");
            assert_eq!(config.heartbeat_interval, base / 10, "base {base}");
            assert_eq!(
                config.heartbeat_min_interval,
                Some(base / 10),
                "base {base}: heartbeat suppression was not applied"
            );
            // and pre-vote is on (item 144)
            assert_eq!(config.enable_pre_vote, Some(true), "base {base}");
        }
    }
}


/// The checkpoint file and its retry sidecar as a write captured them, or the open read them
pub(super) struct KeptCheckpoint {
    /// The checkpoint file
    pub(super) checkpoint: Rc<Checkpoint>,
    /// The retry sidecar
    pub(super) retries: Rc<Retries>,
}

/// Every persistent group's checkpoint and the retry entries as of it, a group a step with the
/// loop let run between (O159)
///
/// Returns the checkpoint file, the sidecar and how many entries the sidecar holds.
///
/// # Arguments
///
/// * `sources` - Each group's identity, as the files name it, and its state
/// * `steps` - Where each step's time goes, in an attribution build
async fn capture_checkpoints(
    sources: Vec<(String, Rc<RefCell<MachineState>>)>,
    #[cfg(feature = "loop-profile")] steps: &mut Vec<Duration>,
) -> (Checkpoint, Retries, usize) {
    let mut file = Checkpoint::default();
    let mut retries = Retries::default();
    let mut entries_total = 0;
    for (id, state) in sources {
        // a group the loop has borrowed at this moment is read once it has not; no borrow is
        // held across an await, here or anywhere a shard runs
        let state = loop {
            if let Ok(state) = state.try_borrow() {
                break state;
            }
            glommio::executor().yield_now().await;
        };
        #[cfg(feature = "loop-profile")]
        let started = Instant::now();
        if let Some(applied) = &state.checkpoint {
            // the entries at or below the checkpoint and the floor, from one walk of the table;
            // the entries above it the log replay re-derives
            let (entries, floor) = state.remembered_and_floor(applied.index);
            entries_total += entries.len();
            retries.groups.insert(
                id.clone(),
                GroupRetries {
                    retries_at: applied.index,
                    entries,
                    // the placement state as of the checkpoint, never the applied position's
                    placement: state.placement_history.base.clone(),
                },
            );
            file.groups.insert(
                id,
                GroupCheckpoint::new(Some(applied.clone()), &state.checkpoint_membership)
                    .retries(applied.index, floor)
                    .expired_before(state.expired_before),
            );
        }
        // the borrow ends before the loop runs again
        drop(state);
        #[cfg(feature = "loop-profile")]
        steps.push(started.elapsed());
        glommio::executor().yield_now().await;
    }
    (file, retries, entries_total)
}

/// A captured sidecar's bytes, encoded a group a step with the loop let run between (O159)
///
/// # Arguments
///
/// * `retries` - The sidecar
/// * `entries` - How many entries it holds, which sizes its bytes at once
/// * `steps` - Where each step's time goes, in an attribution build
///
/// # Errors
///
/// Fails if postcard cannot encode the sidecar, which it always can.
async fn encode_sidecar(
    retries: &Retries,
    entries: usize,
    #[cfg(feature = "loop-profile")] steps: &mut Vec<Duration>,
) -> std::io::Result<Vec<u8>> {
    // about forty bytes an entry and a few hundred a group, so the bytes are seldom moved
    let mut encoder = RetriesEncoder::new(retries, entries * 40 + retries.groups.len() * 256)?;
    loop {
        #[cfg(feature = "loop-profile")]
        let started = Instant::now();
        // one group, then the loop
        let more = encoder.step()?;
        #[cfg(feature = "loop-profile")]
        steps.push(started.elapsed());
        if !more {
            break;
        }
        glommio::executor().yield_now().await;
    }
    encoder.finish()
}
