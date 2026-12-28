//! The state machine of a tablet group: committed entries handed to the shard loop
//!
//! openraft applies committed entries through a state machine it owns on a worker task of its
//! own. The tables an entry mutates are owned by the shard loop, and only that loop may touch
//! them, so the machine here holds no table: `apply` collects a batch of entries and their
//! responders, posts them to the loop as [`ServerMsg::Apply`], and waits until the loop says the
//! batch is through ([F40](../../../../docs/src/features/replication.md)). The loop applies each
//! command to the table it names in committed order, derives the result there, answers the
//! responder, and moves the machine's record of what is applied - which lives in a cell shared
//! with the loop for exactly that reason.
//!
//! # Invariants
//!
//! **Never await `apply` on the loop's own task.** `Raft::new` re-applies the checkpoint up to
//! the committed log id on the caller's task before the core exists, and `apply` posts to the
//! loop and waits; awaited on the loop, that is a deadlock on every restart. A group is started
//! from a spawned task, and the loop only ever receives.
//!
//! **The checkpoint is what a snapshot names, and it moves only when the compactor says so.**
//! `applied_state` at open answers the checkpoint - the last log id whose effect the table's
//! archives hold - so openraft re-applies everything after it; a snapshot is metadata at the
//! checkpoint and carries no rows, since the archives are the rows. Installing one is M7's.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::rc::Rc;

use futures::{Stream, StreamExt as _};
use futures_channel::oneshot;
use kanal::AsyncSender;

use super::network::SnapshotHolds;
use lru::LruCache;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{OptionalSend, Snapshot, SnapshotMeta, StoredMembership};

use super::digest::{DigestAnswer, KEPT_REPORTS};
use super::snapshot::SnapshotManifest;
use super::types::{DataConfig, Remembered};
use crate::server::control::repair::Quarantine;
use crate::server::database::ShoalDatabase;
use crate::server::messages::ServerMsg;
use crate::server::wal::WalLogId;
use crate::shared::identity::GroupId;
use crate::shared::placement_state::{
    PgKey, PlacementChange, PlacementCommand, PlacementHistory, PlacementRefusal, PlacementState,
    RecordInput, StripeKey,
};
use crate::shared::protocol::peer::RequestId;
use uuid::Uuid;

/// How many request identities a group remembers the result of
///
/// A retry of a remembered write is answered as it was the first time. Bounded so the table
/// stays small however long a group runs. The table is persisted beside the checkpoint and
/// seeded from there at open ([F42](../../../../docs/src/features/primary-failover.md)), so
/// the bound is a count and not a restart; the low-water mark below which an identity is
/// forgotten is recorded with the checkpoint for M9a's expiry check to read.
pub const REMEMBERED_REQUESTS: usize = 4096;

/// The room a group's retry table is made with: it doubles each time it fills, up to
/// [`REMEMBERED_REQUESTS`], and forgets only past that bound
///
/// A table made at its bound sized its map for 4,096 identities in every group whether it ever
/// remembered one, megabytes a node of room no write used
/// ([O158](../../../../docs/src/appendix/optimizations.md#o158-what-openraft-holds-of-every-nodes-floor)).
const REMEMBERED_INITIAL: usize = 64;

/// How often a batch held by a test's apply hold looks again whether it may go to the loop
/// ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md))
const APPLY_HOLD_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// A fresh retry table, at its initial room
fn fresh_retries() -> LruCache<RequestId, Remembered> {
    LruCache::new(NonZeroUsize::new(REMEMBERED_INITIAL).expect("a positive room"))
}

/// Make room for one more identity in a retry table that is full but under its bound, doubling it
///
/// So a table forgets an identity only once it holds [`REMEMBERED_REQUESTS`], exactly as one made at
/// its bound did.
///
/// # Arguments
///
/// * `table` - The retry table
fn grow_for_one(table: &mut LruCache<RequestId, Remembered>) {
    let room = table.cap().get();
    if table.len() >= room && room < REMEMBERED_REQUESTS {
        let doubled = (room * 2).min(REMEMBERED_REQUESTS);
        table.resize(NonZeroUsize::new(doubled).expect("a positive room"));
    }
}

/// How soon after its identity was minted a write must reach a server to count as a first try
///
/// A write whose identity its group has forgotten is refused either way, since the group cannot
/// tell a first try from a late retry. But one that arrived within this of being minted cannot
/// be a retry of a write that was applied and then forgotten long enough ago to matter, so it
/// is refused retriably (`Shedding`) and a client sends it again as a new write, rather than
/// being refused `IdentityExpired`, which no client retries
/// ([#180](../../../../docs/src/appendix/resolved/first-write-past-identity-memory.md)). A
/// genuine retry sent this soon is refused retriably for at most this long, then as expired.
pub const FRESH_AT_RECEIPT_MS: u64 = 5_000;

/// A snapshot's data: a lazy handle at this group's checkpoint, or a file received from a peer
///
/// The rows are never in memory. This group's own snapshot is the promise of a file the loop
/// cuts when a transfer asks for it ([`ServerMsg::BuildSnapshot`]); one received from a leader
/// is a verified file on disk with the manifest that describes it, which the loop installs
/// ([F43](../../../../docs/src/features/node-recovery.md)).
#[derive(Debug, Clone)]
pub enum SnapshotData {
    /// This group's own, at its checkpoint: the file is cut when a transfer asks
    Own {
        /// The checkpoint
        checkpoint: Option<WalLogId>,
    },
    /// A file received from a leader, verified, waiting to be installed
    Received {
        /// The file
        path: PathBuf,
        /// What it is
        manifest: SnapshotManifest,
    },
}

/// What the loop and the machine share about one group
pub struct MachineState {
    /// The last log id the loop applied
    pub applied: Option<WalLogId>,
    /// The membership as of the last applied entry
    pub membership: StoredMembershipOf<DataConfig>,
    /// The last log id whose effect the table's archives hold
    pub checkpoint: Option<WalLogId>,
    /// The membership as of the checkpoint
    pub checkpoint_membership: StoredMembershipOf<DataConfig>,
    /// The log id the last snapshot was built at, if one was
    pub snapshot_at: Option<WalLogId>,
    /// What each remembered request produced, with its payload's digest and its applied index
    pub dedup: LruCache<RequestId, Remembered>,
    /// Whether the checkpoint has been written to disk since it last moved
    pub checkpoint_durable: bool,
    /// Whether a snapshot is being installed, during which the group's tablets serve no `One`
    /// read ([F43](../../../../docs/src/features/node-recovery.md))
    pub installing: bool,
    /// A received snapshot verified at open and not yet installed, which openraft installs
    /// when it builds the group and finds it past the checkpoint
    pub pending_install: Option<(PathBuf, SnapshotManifest)>,
    /// The last few scrubs this replica applied, by operation, with the index each was
    /// applied at, and what each came to
    ///
    /// `Pending` from the apply until the cut's task posts, then the report; the leader polls
    /// these over the lane ([F44](../../../../docs/src/features/repair.md)). One operation
    /// can be applied at two indexes - a repair scrubs before and after its install, and a
    /// copy restarted from a snapshot below the first replays it - so a report is kept only
    /// for the index its operation was last applied at
    /// ([Resolved #162](../../../../docs/src/appendix/resolved/stale-scrub-digest.md)).
    pub digests: VecDeque<(Uuid, u64, DigestAnswer)>,
    /// Why this replica's copy is quarantined, if it is
    ///
    /// While set the group's tablets serve no read through this shard; writes still propose,
    /// since the log is checksummed and independent of the archives
    /// ([F44](../../../../docs/src/features/repair.md)).
    pub quarantined: Option<Quarantine>,
    /// Until when the checkpoint stays where it is, while a repair stream is accepted
    ///
    /// The stream's boundary has to stay past the checkpoint until the group is restarted
    /// from it, so `advance_checkpoints` leaves this group alone until then, or until the
    /// transfer's deadline if it never lands ([F44](../../../../docs/src/features/repair.md)).
    pub hold_checkpoint_until: Option<std::time::Instant>,
    /// Whether the pending install is a repair's, whose merged tail has to be merged again
    /// once it lands ([F44](../../../../docs/src/features/repair.md))
    pub repair_pending: bool,
    /// Every membership applied since the checkpoint, oldest first, so a snapshot cut between
    /// the checkpoint and the applied position carries the membership as of its boundary
    ///
    /// A cut's manifest with a membership newer than its boundary makes the receiver install a
    /// membership the entry for which arrives next, which openraft refuses as going backward
    /// ([F45](../../../../docs/src/features/replica-migration.md)).
    pub memberships: VecDeque<StoredMembershipOf<DataConfig>>,
    /// The newest time-ordered identity this replica has forgotten, in milliseconds since the
    /// epoch; zero while nothing time-ordered was ever evicted
    ///
    /// An unknown identity minted before it might be one whose first result is gone, so the
    /// proposer refuses it by name rather than applying it as new. Carried by the checkpoint
    /// and by a snapshot's manifest, so a copy built from either refuses what its source
    /// would ([F45](../../../../docs/src/features/replica-migration.md)).
    pub expired_before: u64,
    /// Where this copy stopped applying, if a replicated apply could not read a partition
    ///
    /// A stalled copy applies nothing more: its log and its vote are intact, but what it would
    /// compute without the read would diverge from its leader's. It is quarantined as
    /// unreadable, and a restart from a repair snapshot is what clears this
    /// ([Resolved #160](../../../../docs/src/appendix/resolved/unreadable-partition-stalls-one-copy.md)).
    pub stalled: Option<Stall>,
    /// Whether the last write this copy waited to apply ran out its wait
    ///
    /// A copy behind a slow disk applies every write late, and each write through its node
    /// waited the whole bound, a second at the default base, to be answered unapplied anyway.
    /// While this is set the wait is one short poll; the first write that sees its own apply in
    /// time clears it ([O76](../../../../docs/src/appendix/optimizations.md#o76-a-write-through-a-lagging-copy-waits-its-whole-apply-bound)).
    pub apply_lagging: bool,
    /// Every placement group's state as of the applied position: what a stripe commit's claim is
    /// judged against, and the missed record a rebuild reads (M16)
    pub placement: PlacementState,
    /// The placement groups' state as of the checkpoint, and every change applied since it
    ///
    /// What the checkpoint's sidecar and a snapshot cut at a boundary carry: the log above the
    /// checkpoint is replayed at open, so the state kept with it has to be its own, and a claim
    /// accepted above it would be refused on the replay otherwise
    /// ([F88](../../../../docs/src/features/recovery-and-moves.md)).
    pub placement_history: PlacementHistory,
    /// Whether this copy cannot know its placement state: its checkpoint's sidecar did not
    /// describe the checkpoint, so it applies nothing until a snapshot repairs it, rather than
    /// judging claims against a base its peers have moved past
    pub placement_unknown: bool,
    /// How many stripe commits this copy refused for claiming another epoch since it started
    pub placement_refusals: u64,
}

/// Where a copy stopped applying, and on what
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stall {
    /// The log index of the entry that could not be applied
    pub index: u64,
    /// The partition its apply could not read
    pub partition: u64,
}

/// The millisecond a time-ordered identity was minted at, or none for one that is not
///
/// # Arguments
///
/// * `request` - The identity
#[must_use]
pub fn identity_ms(request: &RequestId) -> Option<u64> {
    let uuid = uuid::Uuid::from_bytes(request.bundle);
    if uuid.get_version_num() != 7 {
        return None;
    }
    // a version 7 identity's first forty-eight bits are the millisecond it was minted at,
    // read as they are rather than through a conversion that rounds its sub-millisecond bits
    let bytes = request.bundle;
    Some(u64::from_be_bytes([
        0, 0, bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5],
    ]))
}

impl MachineState {
    /// A state that starts at a checkpoint
    ///
    /// # Arguments
    ///
    /// * `checkpoint` - The checkpoint, or none for a group with nothing compacted
    /// * `membership` - The membership as of it
    /// * `seed` - The remembered requests as of the checkpoint, oldest first
    #[must_use]
    pub fn at(
        checkpoint: Option<WalLogId>,
        membership: StoredMembershipOf<DataConfig>,
        seed: Vec<(RequestId, Remembered)>,
    ) -> Self {
        // the seed is put oldest first, so the newest is what the bound keeps longest; the table
        // grows to hold it, never forgetting one under the bound (O158)
        let mut dedup = fresh_retries();
        for (request, remembered) in seed {
            grow_for_one(&mut dedup);
            dedup.put(request, remembered);
        }
        MachineState {
            applied: checkpoint.clone(),
            membership: membership.clone(),
            // a checkpoint read back at open counts as snapshotted: nothing moved since
            snapshot_at: checkpoint.clone(),
            checkpoint,
            checkpoint_membership: membership,
            dedup,
            checkpoint_durable: true,
            installing: false,
            pending_install: None,
            digests: VecDeque::new(),
            quarantined: None,
            hold_checkpoint_until: None,
            repair_pending: false,
            memberships: VecDeque::new(),
            expired_before: 0,
            stalled: None,
            apply_lagging: false,
            placement: PlacementState::default(),
            placement_history: PlacementHistory::default(),
            placement_unknown: false,
            placement_refusals: 0,
        }
    }

    /// Start from the placement state a checkpoint's sidecar or a snapshot's trailer carried
    ///
    /// # Arguments
    ///
    /// * `placement` - The state as of the checkpoint
    pub fn seed_placement(&mut self, placement: PlacementState) {
        self.placement = placement.clone();
        self.placement_history = PlacementHistory {
            base: placement,
            changes: Vec::new(),
        };
    }

    /// Derive the missed record from a stripe commit applied at an index
    ///
    /// # Arguments
    ///
    /// * `index` - The entry's log index
    /// * `key` - The stripe's placement group
    /// * `stripe` - The stripe
    /// * `row` - What the committed row says
    /// * `bound` - How many stripes one position's part of the record may hold
    pub fn derive_placement(
        &mut self,
        index: u64,
        key: PgKey,
        stripe: StripeKey,
        row: RecordInput,
        bound: usize,
    ) {
        let change = PlacementChange::Derive {
            key,
            stripe,
            row,
            bound,
        };
        // kept only when it may have changed something, which is never while nothing is stale
        if self.placement.replay(&change) {
            self.placement_history.changes.push((index, change));
        }
    }

    /// Apply a placement command at an index, judging its condition against the applied state
    ///
    /// # Arguments
    ///
    /// * `index` - The entry's log index
    /// * `cmd` - The command
    ///
    /// # Errors
    ///
    /// What the command was refused for; nothing changed then.
    pub fn apply_placement(
        &mut self,
        index: u64,
        cmd: &PlacementCommand,
    ) -> Result<(), PlacementRefusal> {
        self.placement.apply(cmd)?;
        self.placement_history
            .changes
            .push((index, PlacementChange::Command(cmd.clone())));
        Ok(())
    }

    /// The placement state as of an index between the checkpoint and the applied position
    ///
    /// # Arguments
    ///
    /// * `index` - The boundary
    #[must_use]
    pub fn placement_at(&self, index: u64) -> PlacementState {
        self.placement_history.at(index)
    }

    /// Fold every placement change at or below the checkpoint into the state kept with it
    pub fn fold_placement(&mut self) {
        let checkpoint = self.checkpoint_index();
        let history = &mut self.placement_history;
        let folded = history
            .changes
            .iter()
            .take_while(|(index, _)| *index <= checkpoint)
            .count();
        for (_, change) in history.changes.drain(..folded) {
            history.base.replay(&change);
        }
    }

    /// Note a membership applied, keeping the ones a cut between the checkpoint and here may need
    ///
    /// # Arguments
    ///
    /// * `membership` - The membership, at the entry it was applied from
    pub fn note_membership(&mut self, membership: StoredMembershipOf<DataConfig>) {
        self.membership = membership.clone();
        self.memberships.push_back(membership);
        // what the checkpoint already covers is never asked for again
        let checkpoint = self.checkpoint_index();
        while self.memberships.len() > 1
            && self.memberships.front().is_some_and(|kept| {
                kept.log_id()
                    .as_ref()
                    .is_some_and(|log_id| log_id.index <= checkpoint)
            })
        {
            self.memberships.pop_front();
        }
    }

    /// The membership as of an index: the newest applied at or below it
    ///
    /// The checkpoint's membership when nothing newer applied at or below the index; a snapshot
    /// cut at a boundary carries this, never the membership applied since
    /// ([F45](../../../../docs/src/features/replica-migration.md)).
    ///
    /// # Arguments
    ///
    /// * `index` - The boundary
    #[must_use]
    pub fn membership_at(&self, index: u64) -> StoredMembershipOf<DataConfig> {
        self.memberships
            .iter()
            .rev()
            .find(|membership| {
                membership
                    .log_id()
                    .as_ref()
                    .is_none_or(|log_id| log_id.index <= index)
            })
            .cloned()
            .unwrap_or_else(|| self.checkpoint_membership.clone())
    }

    /// Remember a request's result, forgetting the oldest once the bound is passed
    ///
    /// The one way into the retry table: an eviction of a time-ordered identity moves
    /// `expired_before` to its timestamp, so a retry of anything at least that old is refused
    /// rather than applied twice ([F45](../../../../docs/src/features/replica-migration.md)).
    ///
    /// # Arguments
    ///
    /// * `request` - The identity
    /// * `remembered` - What applying it produced
    pub fn remember(&mut self, request: RequestId, remembered: Remembered) {
        // room for it first while the table is under its bound, so only past the bound is an
        // identity forgotten (O158)
        grow_for_one(&mut self.dedup);
        if let Some((evicted, _)) = self.dedup.push(request, remembered) {
            if let Some(minted) = identity_ms(&evicted) {
                self.expired_before = self.expired_before.max(minted);
            }
        }
    }

    /// Replace the retry table with what a snapshot carried, oldest first
    ///
    /// The table starts again at its initial room and grows to hold the snapshot's identities, as
    /// a table seeded at open does (O158).
    ///
    /// # Arguments
    ///
    /// * `retries` - The snapshot's remembered requests, oldest first
    pub fn reseed_retries(&mut self, retries: Vec<(RequestId, Remembered)>) {
        self.dedup = fresh_retries();
        for (request, remembered) in retries {
            grow_for_one(&mut self.dedup);
            self.dedup.put(request, remembered);
        }
    }

    /// Whether an identity is older than the group promises to remember
    ///
    /// A time-ordered identity minted before the window, or before the newest identity this
    /// replica forgot; an identity that is not time-ordered expires never, and is applied as
    /// new once forgotten, as before ([F45](../../../../docs/src/features/replica-migration.md)).
    ///
    /// # Arguments
    ///
    /// * `request` - The identity
    /// * `now_ms` - The proposer's clock, in milliseconds since the epoch
    /// * `window_ms` - The retry window, in milliseconds
    #[must_use]
    pub fn is_expired(&self, request: &RequestId, now_ms: u64, window_ms: u64) -> bool {
        let Some(minted) = identity_ms(request) else {
            return false;
        };
        minted < now_ms.saturating_sub(window_ms) || minted < self.expired_before
    }

    /// Whether an identity is one this replica has forgotten, as opposed to one past the window
    ///
    /// # Arguments
    ///
    /// * `request` - The identity
    #[must_use]
    pub fn forgotten(&self, request: &RequestId) -> bool {
        identity_ms(request).is_some_and(|minted| minted < self.expired_before)
    }

    /// Whether the checkpoint is held where it is for a repair stream
    #[must_use]
    pub fn checkpoint_held(&self) -> bool {
        self.hold_checkpoint_until
            .is_some_and(|until| std::time::Instant::now() < until)
    }

    /// Note that a scrub was applied and its digest is on its way
    ///
    /// # Arguments
    ///
    /// * `op` - The operation
    /// * `index` - The index it was applied at
    pub fn note_scrub(&mut self, op: Uuid, index: u64) {
        // the newest goes last, and only so many are kept
        self.digests.retain(|(known, _, _)| *known != op);
        self.digests.push_back((op, index, DigestAnswer::Pending));
        while self.digests.len() > KEPT_REPORTS {
            self.digests.pop_front();
        }
    }

    /// Record what a scrub's cut came to
    ///
    /// # Arguments
    ///
    /// * `op` - The operation
    /// * `index` - The index the cut was taken at
    /// * `answer` - The report, or that the cut failed
    pub fn record_digest(&mut self, op: Uuid, index: u64, answer: DigestAnswer) {
        // replace the pending entry of this index, or add one for a report that outlived it; a
        // cut of an earlier application of the same operation is late, and says nothing
        match self.digests.iter_mut().find(|(known, _, _)| *known == op) {
            Some((_, at, slot)) if *at == index => *slot = answer,
            Some(_) => {}
            None => {
                self.digests.push_back((op, index, answer));
                while self.digests.len() > KEPT_REPORTS {
                    self.digests.pop_front();
                }
            }
        }
    }

    /// What this replica has for a scrub
    ///
    /// # Arguments
    ///
    /// * `op` - The operation
    #[must_use]
    pub fn digest_of(&self, op: Uuid) -> DigestAnswer {
        // a stalled copy will never apply the scrub, and says so rather than making the
        // leader poll it until the scrub's deadline
        if self.stalled.is_some() {
            return DigestAnswer::Stalled;
        }
        // a scrub this replica never applied, or forgot, is unknown
        self.digests
            .iter()
            .find(|(known, _, _)| *known == op)
            .map_or(DigestAnswer::Unknown, |(_, _, answer)| *answer)
    }

    /// The remembered requests applied at or below an index, oldest first
    ///
    /// What the retry sidecar records for a checkpoint at that index: everything above it is
    /// re-derived from the log the checkpoint leaves behind.
    ///
    /// # Arguments
    ///
    /// * `through` - The index the checkpoint stands at
    #[must_use]
    pub fn remembered_through(&self, through: u64) -> Vec<(RequestId, Remembered)> {
        // the cache iterates newest first, and the sidecar is written oldest first
        self.dedup
            .iter()
            .rev()
            .filter(|(_, remembered)| remembered.applied <= through)
            .map(|(request, remembered)| (*request, *remembered))
            .collect()
    }

    /// The remembered requests applied at or below an index, oldest first, and the retry floor,
    /// both from one walk of the table
    ///
    /// What a checkpoint write captures of a group: [`Self::remembered_through`] and
    /// [`Self::retry_floor`] each walk every identity the table holds, a heap node each, and a
    /// write took both for every group on its shard's thread, two walks of up to 4,096 nodes a
    /// group (O159). The floor is the lowest applied index of every identity, not only those at
    /// or below the index, as [`Self::retry_floor`]'s is.
    ///
    /// # Arguments
    ///
    /// * `through` - The index the checkpoint stands at
    #[must_use]
    pub fn remembered_and_floor(&self, through: u64) -> (Vec<(RequestId, Remembered)>, u64) {
        // room for every identity, so the vector never grows while the table is walked
        let mut entries = Vec::with_capacity(self.dedup.len());
        let mut floor = u64::MAX;
        // the cache iterates newest first, and the sidecar is written oldest first
        for (request, remembered) in self.dedup.iter().rev() {
            // every identity counts toward the floor
            floor = floor.min(remembered.applied);
            // and only those at or below the index are the checkpoint's
            if remembered.applied <= through {
                entries.push((*request, *remembered));
            }
        }
        // a table that remembers nothing has a floor of zero, as retry_floor says
        (entries, if floor == u64::MAX { 0 } else { floor })
    }

    /// The lowest applied index still remembered, or zero when nothing is
    ///
    /// The low-water mark: an identity applied below it has been forgotten, and a retry of it
    /// would be applied as new. Recorded with the checkpoint for M9a's expiry check.
    #[must_use]
    pub fn retry_floor(&self) -> u64 {
        self.dedup
            .iter()
            .map(|(_, remembered)| remembered.applied)
            .min()
            .unwrap_or(0)
    }

    /// The index the loop has applied, or zero
    #[must_use]
    pub fn applied_index(&self) -> u64 {
        self.applied.as_ref().map_or(0, |log_id| log_id.index)
    }

    /// The checkpoint's index, or zero
    #[must_use]
    pub fn checkpoint_index(&self) -> u64 {
        self.checkpoint.as_ref().map_or(0, |log_id| log_id.index)
    }
}

/// A tablet group's state machine, which hands every committed batch to the shard loop
pub struct GroupMachine<D: ShoalDatabase> {
    /// The group
    group: GroupId,
    /// What the loop and this machine share
    state: Rc<RefCell<MachineState>>,
    /// The loop's channel
    tx: AsyncSender<ServerMsg<D>>,
    /// The holds on this shard's groups' snapshot builds while members take snapshots
    /// ([#185](../../../../docs/src/appendix/resolved/snapshot-outrun-by-purge.md))
    holds: Rc<SnapshotHolds>,
}

impl<D: ShoalDatabase> Clone for GroupMachine<D> {
    /// Another handle on the same state
    fn clone(&self) -> Self {
        GroupMachine {
            group: self.group,
            state: self.state.clone(),
            tx: self.tx.clone(),
            holds: self.holds.clone(),
        }
    }
}

impl<D: ShoalDatabase> GroupMachine<D> {
    /// A machine for a group, starting at a checkpoint
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `state` - The state the loop shares
    /// * `tx` - The loop's channel
    /// * `holds` - The holds on the shard's groups' snapshot builds
    #[must_use]
    pub fn new(
        group: GroupId,
        state: Rc<RefCell<MachineState>>,
        tx: AsyncSender<ServerMsg<D>>,
        holds: Rc<SnapshotHolds>,
    ) -> Self {
        GroupMachine {
            group,
            state,
            tx,
            holds,
        }
    }

    /// The state the loop shares
    #[must_use]
    pub fn state(&self) -> Rc<RefCell<MachineState>> {
        self.state.clone()
    }

    /// The snapshot at the checkpoint, or the received one waiting to be installed past it
    fn snapshot(&self) -> SnapshotOf<DataConfig, SnapshotData> {
        let state = self.state.borrow();
        // a received file past the checkpoint is what openraft installs at open
        if let Some((path, manifest)) = &state.pending_install {
            if manifest.boundary.index > state.checkpoint_index() {
                return Snapshot {
                    meta: SnapshotMeta {
                        last_log_id: Some(manifest.boundary.clone()),
                        last_membership: manifest.membership.clone(),
                    },
                    snapshot: SnapshotData::Received {
                        path: path.clone(),
                        manifest: manifest.clone(),
                    },
                };
            }
        }
        Snapshot {
            meta: SnapshotMeta {
                last_log_id: state.checkpoint.clone(),
                last_membership: state.checkpoint_membership.clone(),
            },
            snapshot: SnapshotData::Own {
                checkpoint: state.checkpoint.clone(),
            },
        }
    }
}

impl<D: ShoalDatabase> RaftSnapshotBuilder<DataConfig> for GroupMachine<D> {
    type SnapshotData = SnapshotData;

    /// Build the metadata-only snapshot at the checkpoint
    async fn build_snapshot(&mut self) -> Result<SnapshotOf<DataConfig, SnapshotData>, io::Error> {
        {
            let mut state = self.state.borrow_mut();
            state.snapshot_at = state.checkpoint.clone();
        }
        Ok(self.snapshot())
    }
}

impl<D: ShoalDatabase> RaftStateMachine<DataConfig> for GroupMachine<D> {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = GroupMachine<D>;

    /// What the loop has applied, and the membership as of then
    async fn applied_state(
        &mut self,
    ) -> Result<(Option<WalLogId>, StoredMembershipOf<DataConfig>), io::Error> {
        let state = self.state.borrow();
        Ok((state.applied.clone(), state.membership.clone()))
    }

    /// Hand the batch to the loop and wait until it is through
    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<DataConfig>, io::Error>> + Unpin + OptionalSend,
    {
        // the whole batch, so the loop applies it between two of its other messages
        let mut batch = Vec::new();
        while let Some(next) = entries.next().await {
            batch.push(next?);
        }
        if batch.is_empty() {
            return Ok(());
        }
        // a test may hold this node's applies, here on openraft's state machine task and never on
        // the loop, so the copy goes on being fed and matched while it applies nothing
        // ([Resolved #494](../../../../docs/src/appendix/resolved/handback-waits-for-apply.md))
        while crate::server::faults::applies_held() {
            glommio::timer::sleep(APPLY_HOLD_POLL).await;
        }
        let (done, through) = oneshot::channel();
        self.tx
            .send(ServerMsg::Apply {
                group: self.group,
                entries: batch,
                done,
            })
            .await
            .map_err(|_| io::Error::other("the shard loop is gone"))?;
        // through, or let go with why, or dropped with the loop
        match through.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(why)) => Err(io::Error::other(why)),
            Err(_) => Err(io::Error::other("the shard loop dropped an apply batch")),
        }
    }

    /// A builder, when a durable checkpoint has moved past the last snapshot or one is forced
    ///
    /// Refusing here is what a checkpoint that is not on disk yet does: a refusal is a snapshot
    /// deferred, where a builder that failed would be a storage error the group stops on.
    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self::SnapshotBuilder> {
        // a member taking a snapshot of this group holds the builds that would purge the
        // entries it needs next; a forced build, the disk's bound, is never held
        // ([#185](../../../../docs/src/appendix/resolved/snapshot-outrun-by-purge.md)). openraft
        // passes `force` false for every build it asks for, so the retention sweep's force
        // arrives through the holds ([#192](../../../../docs/src/appendix/resolved/forced-build-deferred.md))
        if !self.holds.allow_build(self.group, force) {
            return None;
        }
        let state = self.state.borrow();
        let moved = state.checkpoint.is_some() && state.checkpoint != state.snapshot_at;
        (force || (moved && state.checkpoint_durable)).then(|| self.clone())
    }

    /// The builder, which is this machine
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    /// Install a received snapshot through the loop, or take this group's own as already there
    ///
    /// Posts the install to the loop and waits until it is durable - never on the loop's own
    /// task, which is what openraft's worker and its startup restore guarantee. This group's
    /// own snapshot is metadata at a checkpoint the archives already hold, so installing it
    /// is nothing to do ([F43](../../../../docs/src/features/node-recovery.md)).
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<DataConfig>,
        snapshot: SnapshotData,
    ) -> Result<(), io::Error> {
        match snapshot {
            SnapshotData::Own { .. } => Ok(()),
            SnapshotData::Received { path, manifest } => {
                let (done, through) = oneshot::channel();
                self.tx
                    .send(ServerMsg::InstallSnapshot {
                        group: self.group,
                        path,
                        manifest,
                        meta: meta.clone(),
                        done,
                    })
                    .await
                    .map_err(|_| io::Error::other("the shard loop is gone"))?;
                through
                    .await
                    .map_err(|_| io::Error::other("the shard loop dropped a snapshot install"))?
                    .map_err(io::Error::other)
            }
        }
    }

    /// The snapshot at the checkpoint, once there is one, or a received file waiting past it
    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<DataConfig, SnapshotData>>, io::Error> {
        let (built, pending) = {
            let state = self.state.borrow();
            (state.snapshot_at.is_some(), state.pending_install.is_some())
        };
        Ok((built || pending).then(|| self.snapshot()))
    }
}

/// Hold the membership a group starts with when nothing is checkpointed
#[must_use]
pub fn no_membership() -> StoredMembershipOf<DataConfig> {
    StoredMembership::default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::replication::types::{CommandResult, ResultKind};
    use crate::server::wal::GroupCheckpoint;

    /// A time-ordered identity minted at a moment, as a request id
    ///
    /// # Arguments
    ///
    /// * `ms` - Milliseconds since the epoch
    /// * `index` - The write's index in its bundle
    fn minted_at(ms: u64, index: u64) -> RequestId {
        let timestamp = uuid::Timestamp::from_unix(
            uuid::NoContext,
            ms / 1000,
            u32::try_from((ms % 1000) * 1_000_000).unwrap_or(0),
        );
        RequestId {
            bundle: *uuid::Uuid::new_v7(timestamp).as_bytes(),
            index,
        }
    }

    /// A remembered result
    fn remembered(applied: u64) -> Remembered {
        Remembered {
            digest: applied,
            result: CommandResult {
                kind: ResultKind::Insert,
                ok: true,
            },
            applied,
        }
    }

    /// A late cut of an earlier application of an operation never answers for the newer one
    ///
    /// A copy restarted from a repair snapshot below the repair's first scrub replays that
    /// scrub, then applies the verifying one under the same operation. On the lab the first
    /// cut's task posted after the second was noted, overwrote its pending slot, and the
    /// leader read the copy as still divergent (item 162).
    #[test]
    fn a_late_cut_does_not_answer_for_a_newer_scrub() {
        use crate::server::replication::digest::{DigestIntegrity, DigestReport};
        let mut state = MachineState::at(
            None,
            StoredMembershipOf::<DataConfig>::default(),
            Vec::new(),
        );
        let op = Uuid::new_v4();
        let report = |boundary: u64, digest: u64| DigestReport {
            boundary,
            partitions: 1,
            rows: 1,
            digest,
            integrity: DigestIntegrity::Verified,
            unverified: 0,
            bytes: 0,
        };
        // applied at 10, then again at 20 before the first cut was read
        state.note_scrub(op, 10);
        state.note_scrub(op, 20);
        // the first cut's report is late, and changes nothing
        state.record_digest(op, 10, DigestAnswer::Report(report(10, 1)));
        assert_eq!(state.digest_of(op), DigestAnswer::Pending);
        // the second's is the answer
        state.record_digest(op, 20, DigestAnswer::Report(report(20, 2)));
        assert_eq!(state.digest_of(op), DigestAnswer::Report(report(20, 2)));
    }

    /// A retry table starts small and grows as it fills, forgetting nothing until it holds its
    /// bound and the oldest past it after, exactly as one made at its bound did (O158)
    #[test]
    fn the_retry_table_grows_to_its_bound_and_forgets_only_past_it() {
        let now = 1_800_000_000_000u64;
        let mut state = MachineState::at(None, no_membership(), Vec::new());
        // a fresh table holds little room
        assert!(state.dedup.cap().get() <= REMEMBERED_INITIAL);
        // filled to its bound it grows, forgetting nothing, so the watermark stays where it was;
        // an identity's random bits make each minted one its own, so the first is kept to look for
        let first = minted_at(now, 0);
        state.remember(first, remembered(0));
        for at in 1..REMEMBERED_REQUESTS as u64 {
            state.remember(minted_at(now + at, at), remembered(at));
        }
        assert_eq!(state.dedup.len(), REMEMBERED_REQUESTS);
        assert_eq!(state.dedup.cap().get(), REMEMBERED_REQUESTS);
        assert_eq!(state.expired_before, 0, "an identity was forgotten under the bound");
        assert!(state.dedup.peek(&first).is_some(), "the oldest was forgotten under the bound");
        // one past it forgets the oldest, and only it
        state.remember(minted_at(now + REMEMBERED_REQUESTS as u64, 99_999), remembered(1));
        assert_eq!(state.dedup.len(), REMEMBERED_REQUESTS);
        assert!(state.dedup.peek(&first).is_none());
        assert_eq!(state.expired_before, now);
        // a seed of the whole bound is held whole, and a snapshot's retries start the table again
        let seed: Vec<(RequestId, Remembered)> = (0..REMEMBERED_REQUESTS as u64)
            .map(|at| (minted_at(now + at, at), remembered(at)))
            .collect();
        let seeded = MachineState::at(None, no_membership(), seed.clone());
        assert_eq!(seeded.dedup.len(), REMEMBERED_REQUESTS);
        let mut reseeded = MachineState::at(None, no_membership(), seed);
        reseeded.reseed_retries(vec![(minted_at(now, 0), remembered(0))]);
        assert_eq!(reseeded.dedup.len(), 1);
        assert!(reseeded.dedup.cap().get() <= REMEMBERED_INITIAL);
    }

    /// An identity older than the window, or than the newest identity forgotten, is expired;
    /// one that is not time-ordered never is; the checkpoint carries the watermark (F45)
    #[test]
    fn an_identity_past_the_window_is_expired() {
        let now = 1_800_000_000_000u64;
        let window = 300_000u64;
        let mut state = MachineState::at(None, no_membership(), Vec::new());
        // fresh within the window, and old past it
        assert_eq!(identity_ms(&minted_at(now, 0)), Some(now));
        assert!(!state.is_expired(&minted_at(now - 1_000, 0), now, window));
        assert!(!state.is_expired(&minted_at(now - window + 1_000, 0), now, window));
        assert!(state.is_expired(&minted_at(now - window - 1_000, 0), now, window));
        // an identity that is not time-ordered expires never
        let random = RequestId {
            bundle: *uuid::Uuid::new_v4().as_bytes(),
            index: 0,
        };
        assert_eq!(identity_ms(&random), None);
        assert!(!state.is_expired(&random, now, window));
        // nothing forgotten yet: a recent unknown identity is not expired
        assert_eq!(state.expired_before, 0);
        // the table filled past its bound forgets the oldest, which moves the watermark
        for at in 0..=REMEMBERED_REQUESTS as u64 {
            state.remember(minted_at(now - 100_000 + at, at), remembered(at));
        }
        assert_eq!(state.dedup.len(), REMEMBERED_REQUESTS);
        assert_eq!(
            state.expired_before,
            now - 100_000,
            "the oldest identity's time is the watermark"
        );
        // an unknown identity minted before the watermark is expired even inside the window
        assert!(state.is_expired(&minted_at(now - 100_001, 7), now, window));
        assert!(!state.is_expired(&minted_at(now - 99_000, 7), now, window));
        // a forgotten identity that was not time-ordered moves nothing: remembered first, it
        // is the first forgotten once the table fills, and the watermark stays where it was
        let mut mixed = MachineState::at(None, no_membership(), Vec::new());
        mixed.remember(random, remembered(9));
        for at in 0..REMEMBERED_REQUESTS as u64 {
            mixed.remember(minted_at(now + at, at), remembered(at));
        }
        assert_eq!(mixed.dedup.len(), REMEMBERED_REQUESTS);
        assert!(
            mixed.dedup.peek(&random).is_none(),
            "the random identity was kept"
        );
        assert_eq!(mixed.expired_before, 0);
        // the checkpoint carries the watermark, and a file without it seeds zero
        let checkpoint =
            GroupCheckpoint::new(None, &no_membership()).expired_before(state.expired_before);
        assert_eq!(checkpoint.expired_before, now - 100_000);
        let without: GroupCheckpoint = serde_json::from_str(
            "{\"applied\":null,\"membership_at\":null,\"configs\":[],\"members\":[]}",
        )
        .expect("an old file decodes");
        assert_eq!(without.expired_before, 0);
    }
}
