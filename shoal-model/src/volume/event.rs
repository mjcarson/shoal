//! What can happen to the volume model, and the messages its actors send
//!
//! An event is everything a schedule is made of: a host's operation, an operator's attach or
//! takeover, a writer's timer, a message delivered, a partition and its healing, a slice's sync and
//! apply, a node's crash and restart, and the group leader's drivers that rebuild and move. Messages
//! travel whole inside [`VolumeEvent::Deliver`], so a saved schedule replays from itself alone, and
//! a message dropped is one never delivered.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::ids::{NodeId, OpId};
use crate::volume::group::{GroupCommand, GroupState};
use crate::volume::ids::{
    AllocCount, BlockIx, Epoch, GroupIx, Label, PgIx, Place, Pos, SliceId, SnapshotIx, StripeIx,
    VolumeIx, WriteNo, WriterId, WriterNo,
};
use crate::volume::row::{RowCommand, RowState};

/// Who a message is from or to
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Endpoint {
    /// A writer process, on its host
    Writer(WriterId),
    /// A slice, on its node
    Slice(SliceId),
    /// A volume row's tablet group
    Row(VolumeIx),
    /// A tablet group of the stripe table
    Group(GroupIx),
    /// A driver of a placement group's leader: a rebuild or a move
    Driver(OpId),
    /// A read-only attachment reading a snapshot, on a host of its own
    Reader(OpId),
}

/// Why a slice refused a request, by name
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    /// The volume is barred above the asker's writer number on this slice
    Barred,
    /// The asker's writer number is above what the volume row has committed
    Unverified,
    /// The request is stamped with another epoch than the one the slice installed, or the slice
    /// left the placement group
    Placement {
        /// The epoch the slice installed, if any
        installed: Option<Epoch>,
    },
    /// The slice is at a higher allocation count than the request names
    Alloc {
        /// The count it is at
        at: AllocCount,
    },
    /// The slice was told its position is marked missed
    Marked,
    /// The slice restarted and has not fetched its marks yet
    NotReady,
    /// The slice restarted under write-back and has not been told it is marked since
    Restarted {
        /// The label of the last flush it synced
        flushed: Label,
    },
}

/// What a slice answered a lane write
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteResult {
    /// Journalled: synced under write-through, written under write-back
    Journalled,
    /// The slice is past the write's allocation count: a later whole discard superseded it
    Superseded,
    /// Refused, by name
    Refused(Refusal),
}

/// What a slice answered a read of a block
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadResult {
    /// The block's label; absent reads as zeros
    Label(Label),
    /// Refused, by name
    Refused(Refusal),
}

/// A slice's listing of one stripe: every block's label, its snapshot copies, its count, and the
/// snapshot boundaries it knows
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Listing {
    /// The allocation count the slice is at for the stripe
    pub alloc: AllocCount,
    /// Every block's label, absent for one never written
    pub blocks: Vec<Label>,
    /// Each snapshot copy the slice keeps of the stripe
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "crate::volume::pairs")]
    pub copies: BTreeMap<SnapshotIx, Vec<Label>>,
    /// Every snapshot boundary of the volume the slice knows, learned durably or carried by a record
    /// it journalled, so a copier learns a snapshot taken since it read the row
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "crate::volume::pairs")]
    pub boundaries: BTreeMap<SnapshotIx, Label>,
    /// The label of the last flush it synced, if it restarted under write-back and has not been
    /// told it is marked since
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarted: Option<Label>,
}

/// What a slice answered a listing
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ListResult {
    /// The listing
    Listing(Listing),
    /// Refused, by name
    Refused(Refusal),
}

/// What an install tells a slice about its part in a placement group
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// It holds a position, not moving
    Current,
    /// It holds a position that is moving away from it
    Moving,
    /// It is a moving position's arrival
    Arriving,
    /// It left the group at a switch or an abort: it refuses lane writes from here on
    Left,
}

/// A message body
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Body {
    /// Read a volume row at its leader
    RowRead,
    /// The row
    RowAnswer {
        /// The volume
        volume: VolumeIx,
        /// Its latest state
        state: RowState,
    },
    /// Propose a command to a volume row's group
    RowPropose(RowCommand),
    /// What the row's group decided
    RowDecided {
        /// The volume
        volume: VolumeIx,
        /// The command
        cmd: RowCommand,
        /// Whether it committed
        committed: bool,
        /// The row after the decision
        state: RowState,
    },
    /// Read a tablet group of the stripe table at its leader
    GroupRead,
    /// The group's state
    GroupAnswer {
        /// The group
        group: GroupIx,
        /// Its latest state
        state: GroupState,
    },
    /// Propose a command to a tablet group of the stripe table
    GroupPropose(GroupCommand),
    /// What the group decided
    GroupDecided {
        /// The group
        group: GroupIx,
        /// The command
        cmd: GroupCommand,
        /// Whether it committed
        committed: bool,
        /// The group after the decision
        state: GroupState,
    },
    /// A lane write: blocks of one stripe under one label
    LaneWrite {
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
        /// The stripe's placement group
        pg: PgIx,
        /// The allocation count the writer has for the stripe
        alloc: AllocCount,
        /// The write's label: the writer's number and the write's
        label: Label,
        /// The blocks it writes
        blocks: Vec<BlockIx>,
        /// Whether it discards the whole stripe, at a count one past the last
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        discard: bool,
        /// The placement epoch the writer last read
        epoch: Epoch,
        /// Every snapshot boundary the volume's row names, pending and complete, as RADOS's snap
        /// context carries every snapshot: a slice copies a chunk for each one a write crosses
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "crate::volume::pairs")]
        boundaries: BTreeMap<SnapshotIx, Label>,
    },
    /// A slice answers a lane write
    LaneAnswer {
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
        /// The write's label
        label: Label,
        /// What it did
        result: WriteResult,
    },
    /// A writer reads a block
    LaneRead {
        /// The host's read
        op: OpId,
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
        /// The stripe's placement group
        pg: PgIx,
        /// The block
        block: BlockIx,
        /// The allocation count the writer has for the stripe
        alloc: AllocCount,
        /// The writer number of the writer reading
        writer: WriterNo,
    },
    /// A slice answers a read
    ReadAnswer {
        /// The host's read
        op: OpId,
        /// What it answered
        result: ReadResult,
    },
    /// List a stripe's labels, raising the bar to the asker's number first if it names one
    List {
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
        /// The stripe's placement group
        pg: PgIx,
        /// The writer number to raise the bar to, for a first touch; none for a driver
        #[serde(default, skip_serializing_if = "Option::is_none")]
        writer: Option<WriterNo>,
    },
    /// A slice's listing
    Listed {
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
        /// The listing, or why it was refused
        result: ListResult,
    },
    /// Copy a stripe's blocks onto a slice by the one rule
    Copy {
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
        /// The allocation count the source is at
        alloc: AllocCount,
        /// The volume row's current writer number, which the one rule compares against
        current: WriterNo,
        /// The source's label of every block
        blocks: Vec<Label>,
        /// Each snapshot as the sources hold it, one for each boundary the copier knows: their copy, or
        /// their live blocks at or below the boundary where they made none
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "crate::volume::pairs")]
        copies: BTreeMap<SnapshotIx, Vec<Label>>,
        /// Every snapshot boundary the copier knows, the row's and every source's, which the target
        /// learns durably
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "crate::volume::pairs")]
        boundaries: BTreeMap<SnapshotIx, Label>,
    },
    /// A slice laid a copy
    Copied {
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
    },
    /// Sync every write of a volume this slice answered, through a label
    Flush {
        /// The volume
        volume: VolumeIx,
        /// The writer's acknowledged prefix when it issued the flush
        through: Label,
    },
    /// The slice synced
    Flushed {
        /// The volume
        volume: VolumeIx,
        /// The flush's label
        through: Label,
    },
    /// Install an epoch of a placement group, durably, before a copier reads
    Install {
        /// The placement group
        pg: PgIx,
        /// The epoch
        epoch: Epoch,
        /// The slice's part at it
        role: Role,
        /// Each volume's bar in the group as a move's begin left it, carried only to its arrival
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "crate::volume::pairs")]
        bars: BTreeMap<VolumeIx, WriterNo>,
    },
    /// The slice installed it
    Installed {
        /// The placement group
        pg: PgIx,
        /// The epoch
        epoch: Epoch,
    },
    /// The writer that committed a mark tells the marked slice
    TellMark {
        /// The placement group
        pg: PgIx,
    },
    /// A rebuild that committed a position current tells its slice
    TellCurrent {
        /// The placement group
        pg: PgIx,
    },
    /// A read-only attachment reads a block of a complete snapshot
    SnapshotRead {
        /// The reader's operation
        op: OpId,
        /// The volume
        volume: VolumeIx,
        /// The stripe
        stripe: StripeIx,
        /// The stripe's placement group
        pg: PgIx,
        /// The block
        block: BlockIx,
        /// The snapshot
        snapshot: SnapshotIx,
        /// Its boundary
        boundary: Label,
    },
    /// The slice's answer to a snapshot read
    SnapshotAnswer {
        /// The reader's operation
        op: OpId,
        /// What it answered
        result: ReadResult,
    },
}

/// A message
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Message {
    /// The sender
    pub from: Endpoint,
    /// The receiver
    pub to: Endpoint,
    /// What it says
    pub body: Body,
}

/// One thing that happens
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum VolumeEvent {
    /// The host writes blocks of one stripe
    Write {
        /// The host's operation
        op: OpId,
        /// The writer it asks
        writer: WriterId,
        /// The stripe
        stripe: StripeIx,
        /// The blocks
        blocks: Vec<BlockIx>,
    },
    /// The host reads one block
    Read {
        /// The host's operation
        op: OpId,
        /// The writer it asks
        writer: WriterId,
        /// The stripe
        stripe: StripeIx,
        /// The block
        block: BlockIx,
        /// The position the writer tries first
        pos: Pos,
    },
    /// The host sends a FLUSH
    Flush {
        /// The host's operation
        op: OpId,
        /// The writer it asks
        writer: WriterId,
    },
    /// The host takes a snapshot
    Snapshot {
        /// The host's operation
        op: OpId,
        /// The writer it asks
        writer: WriterId,
    },
    /// The host discards a whole stripe
    Discard {
        /// The host's operation
        op: OpId,
        /// The writer it asks
        writer: WriterId,
        /// The stripe
        stripe: StripeIx,
    },
    /// The host detaches the volume
    Detach {
        /// The host's operation
        op: OpId,
        /// The writer it asks
        writer: WriterId,
    },
    /// A read-only attachment reads a block of a snapshot
    SnapshotRead {
        /// The reader's operation
        op: OpId,
        /// The volume
        volume: VolumeIx,
        /// The snapshot
        snapshot: SnapshotIx,
        /// The stripe
        stripe: StripeIx,
        /// The block
        block: BlockIx,
        /// The position it tries first
        pos: Pos,
    },
    /// An operator attaches a free volume to a new writer process
    Attach {
        /// The operator's operation
        op: OpId,
        /// The new writer process
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
    },
    /// An operator takes a volume from an attachment that did not detach
    Takeover {
        /// The operator's operation
        op: OpId,
        /// The new writer process
        writer: WriterId,
        /// The volume
        volume: VolumeIx,
        /// The attachment it supersedes
        from: WriterId,
    },
    /// A write's straggler bound passes with a position silent: mark it
    Straggler {
        /// The writer
        writer: WriterId,
        /// The write
        write: WriteNo,
    },
    /// A first touch stops waiting for a position's listing: mark it
    TouchTimeout {
        /// The writer
        writer: WriterId,
        /// The stripe
        stripe: StripeIx,
    },
    /// An actor sends again every request it has had no answer to
    Resend {
        /// The actor
        who: Endpoint,
    },
    /// A writer clears, in a batch, the tracts whose every write is held or marked
    ClearTracts {
        /// The writer
        writer: WriterId,
    },
    /// A writer touches a stripe of a dirty tract in the background
    Reconcile {
        /// The writer
        writer: WriterId,
        /// The stripe
        stripe: StripeIx,
    },
    /// A writer process dies, forgetting everything
    WriterCrash {
        /// The writer
        writer: WriterId,
    },
    /// A message arrives, or one already delivered arrives again
    Deliver {
        /// The message
        msg: Message,
    },
    /// The network splits: these places on one side, every other on the other
    Partition {
        /// One side
        side: Vec<Place>,
    },
    /// The network heals
    Heal,
    /// A slice's committer syncs its journal and answers what waited on it
    Sync {
        /// The slice
        slice: SliceId,
    },
    /// A slice applies its synced records into their chunks
    ApplyStep {
        /// The slice
        slice: SliceId,
    },
    /// A node stops, losing everything not synced
    Crash {
        /// The node
        node: NodeId,
    },
    /// A node starts again
    Restart {
        /// The node
        node: NodeId,
    },
    /// A placement group's leader rebuilds a marked position
    Rebuild {
        /// The driver's identity
        op: OpId,
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
    },
    /// A placement group's leader moves a position to another slice
    Move {
        /// The driver's identity
        op: OpId,
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
        /// The arrival
        to: SliceId,
    },
    /// A move's driver gives the move up
    AbortMove {
        /// The driver's identity
        op: OpId,
    },
}
