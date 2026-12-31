//! Writers: the one attached server of a volume, and every rule of the lane it keeps
//!
//! A writer numbers every write, sends it to every position of its stripe's placement group, and
//! answers its host once every current position holds it, or once `k + f` do and every other is
//! marked missed by a committed mark ([W17](../../../docs/src/future-work/volumes/writer-lane.md)),
//! though a position whose rebuild has begun is waited on as a current one, counting toward no floor
//! and never named a straggler ([W20](../../../docs/src/future-work/volumes/placement-under-a-writer.md#rebuilding-a-marked-position)). It
//! marks a tract dirty before its first write into it and clears tracts in batches once their writes
//! are everywhere. A takeover raises the row's writer number, bars every group of the stripe table,
//! and touches every stripe of a dirty tract before it serves a block of it, adopting the newest
//! block from current positions only ([W18](../../../docs/src/future-work/volumes/attach-and-takeover.md)).
//! A superseded writer learns it from its first `Barred` and fails its host's operations.
//!
//! A writer keeps every write until every current position holds it or is marked, sends it again
//! byte for byte when asked to, and never sends two payloads under one write number.

use std::collections::{BTreeMap, BTreeSet};

use crate::ids::OpId;
use crate::volume::event::{Body, Endpoint, ListResult, Listing, ReadResult, Refusal, WriteResult};
use crate::volume::group::{GroupCommand, GroupState, PgState};
use crate::volume::history::{Declined, Fact, OpKind, Outcome, ReadFrom};
use crate::volume::ids::{
    AllocCount, BlockIx, Epoch, GroupIx, Label, PgIx, Pos, SliceId, SnapshotIx, StripeIx, StripeRef,
    Tract, VolumeIx, WriteNo, WriterId, WriterNo,
};
use crate::volume::layout::{VolumeLayout, ACK_FLOOR, WIDTH};
use crate::volume::row::{Durability, RowCommand, RowState};
use crate::volume::drivers::{adopt, Adopted};
use crate::volume::world::VolumeWorld;

/// Where a writer process is in its life
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Reading the row and proposing its attach or takeover
    Attaching,
    /// Barring every group of the stripe table below its number, before anything else
    Barring,
    /// Serving its host
    Serving,
    /// Draining before it clears the attachment
    Detaching,
    /// Detached
    Detached,
    /// Its attach or takeover was refused
    Declined,
    /// It learned it is superseded and failed its host
    Barred,
    /// The process died
    Crashed,
}

/// A tract as its writer knows it; a tract it does not name is clean
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TractState {
    /// Its mark is proposed
    Marking,
    /// Dirty in the row
    Dirty,
    /// Its clear is proposed
    Clearing,
}

/// A write sent and not yet held by every current position or marked
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InFlight {
    /// The host's operation
    pub op: OpId,
    /// The stripe
    pub stripe: StripeIx,
    /// The blocks; for a discard, every block
    pub blocks: Vec<BlockIx>,
    /// Whether it discards the stripe
    pub discard: bool,
    /// The allocation count it carries
    pub alloc: AllocCount,
    /// Its label
    pub label: Label,
    /// The epoch it was last sent at
    pub epoch: Epoch,
    /// The snapshot boundaries it carries: every one the row named when it was first sent
    pub boundaries: BTreeMap<SnapshotIx, Label>,
    /// The slices that journalled it, or are past it
    pub answered: BTreeSet<SliceId>,
}

/// A host operation waiting for something before it can start
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pending {
    /// A write or a discard
    Write {
        /// The host's operation
        op: OpId,
        /// The stripe
        stripe: StripeIx,
        /// The blocks
        blocks: Vec<BlockIx>,
        /// Whether it discards the stripe
        discard: bool,
    },
    /// A read
    Read {
        /// The host's operation
        op: OpId,
        /// The stripe
        stripe: StripeIx,
        /// The block
        block: BlockIx,
        /// The position to try first
        pos: Pos,
    },
    /// A FLUSH
    Flush {
        /// The host's operation
        op: OpId,
    },
    /// A snapshot
    Snapshot {
        /// The host's operation
        op: OpId,
    },
}

/// A read out at a slice
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadState {
    /// The stripe
    pub stripe: StripeIx,
    /// The block
    pub block: BlockIx,
    /// The position tried first
    pub hint: Pos,
    /// The positions that refused it
    pub tried: BTreeSet<Pos>,
    /// The position and slice it is out at
    pub at: Option<(Pos, SliceId)>,
}

/// A first touch of a stripe in a dirty tract
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Touch {
    /// The stripe's placement group
    pub pg: PgIx,
    /// The epoch the touch read
    pub epoch: Epoch,
    /// Every slice asked for a listing, with the position it holds
    pub asked: BTreeMap<SliceId, Pos>,
    /// The listings answered
    pub listings: BTreeMap<SliceId, Listing>,
    /// What every current position is to hold, once decided
    pub target: Option<Adopted>,
    /// The slices whose copy is not yet laid
    pub copies_out: BTreeSet<SliceId>,
    /// The positions whose mark is not yet committed
    pub marks_out: BTreeSet<Pos>,
    /// How many copies it laid
    pub copied: u32,
}

impl Touch {
    /// The positions with a slice that has not listed, a moving position's arrival or old slice
    /// included, which a timeout marks
    pub fn silent(&self) -> BTreeSet<Pos> {
        self.asked
            .iter()
            .filter(|(slice, _)| !self.listings.contains_key(slice))
            .map(|(_, pos)| *pos)
            .collect()
    }

    /// The positions it can adopt from: every slice of the position listed, none restarted, and
    /// the position not being marked
    pub fn sources(&self) -> BTreeSet<Pos> {
        let silent = self.silent();
        self.asked
            .values()
            .copied()
            .filter(|pos| !silent.contains(pos) && !self.marks_out.contains(pos))
            .filter(|pos| {
                // a restarted listing is no source, at either slice of a moving position
                self.asked
                    .iter()
                    .filter(|(_, asked)| *asked == pos)
                    .all(|(slice, _)| self.listings.get(slice).is_some_and(|l| l.restarted.is_none()))
            })
            .collect()
    }

    /// Whether a timeout may mark its silent positions: it is undecided, waits on some listing, and
    /// holds a whole source, a position every slice of which listed and did not restart; marking the
    /// last such position would leave the group nothing current to touch or rebuild from, and a
    /// moving position one of whose slices listed is silent, and marked, until both have
    /// (2026-12-31, x23-marks-from-stale-views)
    pub fn times_out(&self) -> bool {
        self.target.is_none() && !self.silent().is_empty() && !self.sources().is_empty()
    }
}

/// A FLUSH out at the slices written since the last
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlushState {
    /// The host operations it answers
    pub ops: Vec<OpId>,
    /// The acknowledged prefix when it was issued
    pub through: Label,
    /// The slices that have not synced yet
    pub waiting: BTreeSet<SliceId>,
}

/// A writer process
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Writer {
    /// Its identity
    pub id: WriterId,
    /// The cluster, for placing stripes
    pub layout: VolumeLayout,
    /// The volume it attaches
    pub volume: VolumeIx,
    /// What the volume's writes are durable at
    pub durability: Durability,
    /// The operator's attach or takeover
    pub op: OpId,
    /// The attachment a takeover supersedes
    pub from: Option<WriterId>,
    /// Where it is
    pub phase: Phase,
    /// The writer number the row gave it
    pub number: WriterNo,
    /// How many write numbers it has given
    pub count: u32,
    /// The newest row it read or was answered with
    pub row: Option<RowState>,
    /// The newest state of each tablet group of the stripe table it read
    pub views: BTreeMap<GroupIx, GroupState>,
    /// The groups it is reading
    pub reading: BTreeSet<GroupIx>,
    /// The groups that committed its takeover's bar
    pub barred_in: BTreeSet<GroupIx>,
    /// Its tracts, a tract it does not name being clean
    pub tracts: BTreeMap<Tract, TractState>,
    /// The dirty tracts it found, whose stripes it has not all touched
    pub inherited: BTreeSet<Tract>,
    /// The dirty tracts it found, not yet cleared: its takeover completes when none is left
    pub reconciling: BTreeSet<Tract>,
    /// Whether its takeover completed
    pub reconciled: bool,
    /// The stripes of dirty tracts it has touched
    pub touched: BTreeSet<StripeIx>,
    /// The first touches running
    pub touches: BTreeMap<StripeIx, Touch>,
    /// The slices first touches listed, which a flush covers
    pub touch_slices: BTreeSet<SliceId>,
    /// The writes not yet held everywhere or marked
    pub writes: BTreeMap<WriteNo, InFlight>,
    /// Every write number at or below this was acknowledged
    pub acked_prefix: u32,
    /// The write numbers acknowledged above the prefix
    pub acked_above: BTreeSet<u32>,
    /// Host operations waiting to start
    pub pending: Vec<Pending>,
    /// Reads out at slices
    pub reads: BTreeMap<OpId, ReadState>,
    /// Requests to groups with no answer yet, which a resend sends again
    pub outstanding: Vec<(Endpoint, Body)>,
    /// The marks proposed and not decided, by group and position
    pub marking: BTreeSet<(PgIx, Pos)>,
    /// Every snapshot boundary the row names, pending and complete, which every write carries
    pub boundaries: BTreeMap<SnapshotIx, Label>,
    /// The pending snapshots it is to complete
    pub snapshots: BTreeMap<SnapshotIx, Label>,
    /// Host snapshots waiting for the row's commit, with their boundary
    pub snapshot_ops: Vec<(OpId, Label)>,
    /// The FLUSH out, if any
    pub flush: Option<FlushState>,
    /// The label of its last completed flush
    pub last_flush: Label,
    /// The slices that answered a write since the last flush was issued
    pub since_flush: BTreeSet<SliceId>,
    /// Each stripe's allocation count as it knows it
    pub allocs: BTreeMap<StripeIx, AllocCount>,
    /// Each tract's newest label it wrote
    pub written: BTreeMap<Tract, Label>,
    /// Each block's newest write it gave a label, a discard counting for every block of its stripe
    pub latest: BTreeMap<(StripeIx, BlockIx), Label>,
    /// The host's detach, once asked
    pub detach: Option<OpId>,
    /// Every host and operator operation not yet answered
    pub host_ops: BTreeSet<OpId>,
}

impl Writer {
    /// Whether the process runs and takes messages
    pub fn runs(&self) -> bool {
        matches!(
            self.phase,
            Phase::Attaching | Phase::Barring | Phase::Serving | Phase::Detaching
        )
    }

    /// Whether it acts on its volume's stripes: serving or draining
    pub fn active(&self) -> bool {
        matches!(self.phase, Phase::Serving | Phase::Detaching)
    }

    /// Its endpoint
    pub fn endpoint(&self) -> Endpoint {
        Endpoint::Writer(self.id)
    }

    /// A placement group's state as it last read it
    ///
    /// # Arguments
    ///
    /// * `pg` - The placement group
    pub fn pg(&self, pg: PgIx) -> Option<&PgState> {
        self.views.get(&self.layout.group_of(pg)).map(|group| group.pg(pg))
    }

    /// The label its acknowledged prefix ends at
    pub fn prefix(&self) -> Label {
        Label { writer: self.number, write: WriteNo(self.acked_prefix) }
    }

    /// The positions of a write's group: those current, those it waits on, and which of those hold it
    ///
    /// A writer waits on every current position and on every position whose rebuild has begun, which
    /// holds the write once the writer's own copy reaches it, though it counts toward no floor.
    ///
    /// # Arguments
    ///
    /// * `write` - The write
    fn holders(&self, write: &InFlight) -> Option<(Vec<Pos>, Vec<Pos>, Vec<Pos>)> {
        let state = self.pg(self.layout.pg_of(write.stripe))?;
        let current: Vec<Pos> = state.pos_ids().into_iter().filter(|p| state.current(*p)).collect();
        let awaited: Vec<Pos> = state.pos_ids().into_iter().filter(|p| state.awaited(*p)).collect();
        // a moving position holds a write only when both its slices do
        let holding = awaited
            .iter()
            .copied()
            .filter(|pos| state.slices(*pos).iter().all(|s| write.answered.contains(s)))
            .collect();
        Some((current, awaited, holding))
    }

    /// Whether a write is held by every position it waits on, at least `k + f` of them current
    ///
    /// # Arguments
    ///
    /// * `write` - The write
    pub fn acknowledgeable(&self, write: &InFlight) -> bool {
        self.holders(write).is_some_and(|(current, awaited, holding)| {
            current.len() >= ACK_FLOOR && holding.len() == awaited.len()
        })
    }

    /// The positions a write is waiting on past its straggler bound, once `k + f` current ones hold
    /// it: silent current positions alone
    ///
    /// A position whose rebuild has begun is waited on but never named a straggler: a mark would give
    /// the rebuild up, and a target slowed by its copy would be given up again on every attempt. A
    /// rebuild whose target fails is given up by its driver
    /// ([W20](../../../docs/src/future-work/volumes/placement-under-a-writer.md#rebuilding-a-marked-position)).
    ///
    /// # Arguments
    ///
    /// * `write` - The write
    pub fn stragglers(&self, write: &InFlight) -> Vec<Pos> {
        let pg = self.layout.pg_of(write.stripe);
        match self.holders(write) {
            Some((current, _, holding))
                if holding.iter().filter(|pos| current.contains(pos)).count() >= ACK_FLOOR =>
            {
                current
                    .into_iter()
                    .filter(|pos| !holding.contains(pos) && !self.marking.contains(&(pg, *pos)))
                    .collect()
            }
            _ => Vec::new(),
        }
    }

    /// The tracts it could clear now: dirty, reconciled, with no write or touch in flight in them
    pub fn clearable(&self) -> Vec<Tract> {
        self.tracts
            .iter()
            .filter(|(_, state)| **state == TractState::Dirty)
            .map(|(tract, _)| *tract)
            .filter(|tract| !self.inherited.contains(tract))
            .filter(|tract| {
                !self.writes.values().any(|w| self.layout.tract_of(w.stripe) == *tract)
                    && !self.touches.keys().any(|s| self.layout.tract_of(*s) == *tract)
            })
            .collect()
    }

    /// Whether a flush covers a label: it completed at or past it
    ///
    /// # Arguments
    ///
    /// * `label` - The label
    pub fn flushed_past(&self, label: Label) -> bool {
        self.durability == Durability::WriteThrough || self.last_flush >= label
    }

    /// The stripes of dirty tracts it could touch in the background
    pub fn untouched(&self) -> Vec<StripeIx> {
        self.inherited
            .iter()
            .flat_map(|tract| self.layout.stripes_in(*tract))
            .filter(|stripe| !self.touched.contains(stripe) && !self.touches.contains_key(stripe))
            .collect()
    }

    /// Whether it has requests out that a resend would send again
    pub fn has_outstanding(&self) -> bool {
        !self.outstanding.is_empty()
            || !self.writes.is_empty()
            || self.reads.values().any(|read| read.at.is_some())
            || !self.touches.is_empty()
            || self.flush.as_ref().is_some_and(|flush| !flush.waiting.is_empty())
    }
}

/// Whether an answer answers a request sent to its sender
///
/// # Arguments
///
/// * `to` - Where the request went
/// * `request` - The request
/// * `from` - Who answered
/// * `answer` - The answer
pub(crate) fn answers(to: Endpoint, request: &Body, from: Endpoint, answer: &Body) -> bool {
    if to != from {
        return false;
    }
    match (request, answer) {
        (Body::RowRead, Body::RowAnswer { .. }) => true,
        (Body::GroupRead, Body::GroupAnswer { .. }) => true,
        (Body::RowPropose(asked), Body::RowDecided { cmd, .. }) => asked == cmd,
        (Body::GroupPropose(asked), Body::GroupDecided { cmd, .. }) => asked == cmd,
        (Body::Install { pg, epoch, .. }, Body::Installed { pg: p, epoch: e }) => pg == p && epoch == e,
        (Body::List { volume, stripe, .. }, Body::Listed { volume: v, stripe: s, .. }) => {
            volume == v && stripe == s
        }
        (Body::Copy { volume, stripe, .. }, Body::Copied { volume: v, stripe: s }) => {
            volume == v && stripe == s
        }
        (Body::SnapshotRead { op, .. }, Body::SnapshotAnswer { op: o, .. }) => op == o,
        _ => false,
    }
}

impl VolumeWorld {
    /// Take a writer out of the world to act on it beside the world
    ///
    /// # Arguments
    ///
    /// * `id` - The writer
    fn take_writer(&mut self, id: WriterId) -> Option<Writer> {
        self.writers.remove(&id)
    }

    /// Put a writer back once it has acted, tidying what its act left to do
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    fn put_writer(&mut self, mut writer: Writer) {
        if writer.runs() {
            self.housekeeping(&mut writer);
        }
        self.writers.insert(writer.id, writer);
    }

    /// Answer a writer's host operation, once
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `op` - The operation
    /// * `outcome` - What it is told
    fn answer(&mut self, writer: &mut Writer, op: OpId, outcome: Outcome) {
        writer.host_ops.remove(&op);
        self.history.complete(op, outcome, self.step);
    }

    /// A writer sends a request to a group, keeping it for a resend until it is answered
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `to` - The group
    /// * `body` - The request
    fn ask(&mut self, writer: &mut Writer, to: Endpoint, body: Body) {
        self.send(writer.endpoint(), to, body.clone());
        if !writer.outstanding.iter().any(|(t, b)| *t == to && *b == body) {
            writer.outstanding.push((to, body));
        }
    }

    /// Make sure a writer has a tablet group's state, reading it if it has none
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `group` - The group
    fn ensure_view(&mut self, writer: &mut Writer, group: GroupIx) -> bool {
        if writer.views.contains_key(&group) {
            return true;
        }
        self.read_group(writer, group);
        false
    }

    /// Read a tablet group's state again, unless a read of it is out
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `group` - The group
    fn read_group(&mut self, writer: &mut Writer, group: GroupIx) {
        if writer.reading.insert(group) {
            self.ask(writer, Endpoint::Group(group), Body::GroupRead);
        }
    }

    /// An operator attaches a volume, or takes it over: a new writer process starts
    ///
    /// # Arguments
    ///
    /// * `op` - The operator's operation
    /// * `id` - The new writer process
    /// * `volume` - The volume
    /// * `from` - The attachment a takeover supersedes
    pub(crate) fn invoke_attach(
        &mut self,
        op: OpId,
        id: WriterId,
        volume: VolumeIx,
        from: Option<WriterId>,
    ) -> bool {
        if self.writers.contains_key(&id) || !self.layout().volume_ids().contains(&volume) {
            return false;
        }
        let kind = match from {
            Some(from) => OpKind::Takeover { writer: id, volume, from },
            None => OpKind::Attach { writer: id, volume },
        };
        if !self.history.invoke(op, kind, self.step) {
            return false;
        }
        let mut writer = Writer {
            id,
            layout: self.layout(),
            volume,
            durability: self.params.durability,
            op,
            from,
            phase: Phase::Attaching,
            number: WriterNo(0),
            count: 0,
            row: None,
            views: BTreeMap::new(),
            reading: BTreeSet::new(),
            barred_in: BTreeSet::new(),
            tracts: BTreeMap::new(),
            inherited: BTreeSet::new(),
            reconciling: BTreeSet::new(),
            reconciled: false,
            touched: BTreeSet::new(),
            touches: BTreeMap::new(),
            touch_slices: BTreeSet::new(),
            writes: BTreeMap::new(),
            latest: BTreeMap::new(),
            acked_prefix: 0,
            acked_above: BTreeSet::new(),
            pending: Vec::new(),
            reads: BTreeMap::new(),
            outstanding: Vec::new(),
            marking: BTreeSet::new(),
            boundaries: BTreeMap::new(),
            snapshots: BTreeMap::new(),
            snapshot_ops: Vec::new(),
            flush: None,
            last_flush: Label::ABSENT,
            since_flush: BTreeSet::new(),
            allocs: BTreeMap::new(),
            written: BTreeMap::new(),
            detach: None,
            host_ops: BTreeSet::from([op]),
        };
        // it reads the row first, for the version its attach is conditioned on
        self.ask(&mut writer, Endpoint::Row(volume), Body::RowRead);
        self.writers.insert(id, writer);
        true
    }

    /// Ask a writer for a host operation; one it cannot take now is declined, one it can is queued
    ///
    /// # Arguments
    ///
    /// * `op` - The host's operation
    /// * `id` - The writer
    /// * `kind` - What it asks for
    /// * `pending` - What waits in the writer until it can start
    fn host_op(&mut self, op: OpId, id: WriterId, kind: OpKind, pending: Option<Pending>) -> bool {
        let Some(mut writer) = self.take_writer(id) else {
            return false;
        };
        if !self.history.invoke(op, kind, self.step) {
            self.writers.insert(id, writer);
            return false;
        }
        writer.host_ops.insert(op);
        if writer.phase != Phase::Serving {
            // a writer that is not serving takes nothing new
            self.answer(&mut writer, op, Outcome::Declined(Declined::NotServing));
        } else if let Some(pending) = pending {
            writer.pending.push(pending);
        }
        self.put_writer(writer);
        true
    }

    /// The host writes blocks of a stripe, or discards it whole
    ///
    /// # Arguments
    ///
    /// * `op` - The host's operation
    /// * `id` - The writer
    /// * `stripe` - The stripe
    /// * `blocks` - The blocks; every block for a discard
    /// * `discard` - Whether it discards the stripe
    pub(crate) fn invoke_write(
        &mut self,
        op: OpId,
        id: WriterId,
        stripe: StripeIx,
        blocks: &[BlockIx],
        discard: bool,
    ) -> bool {
        let Some(volume) = self.writers.get(&id).map(|w| w.volume) else {
            return false;
        };
        if usize::from(stripe.0) >= self.layout().stripe_ids().len() || blocks.is_empty() {
            return false;
        }
        let kind = if discard {
            OpKind::Discard { writer: id, volume, stripe }
        } else {
            OpKind::Write { writer: id, volume, stripe, blocks: blocks.to_vec() }
        };
        let pending = Pending::Write { op, stripe, blocks: blocks.to_vec(), discard };
        self.host_op(op, id, kind, Some(pending))
    }

    /// The host reads a block
    ///
    /// # Arguments
    ///
    /// * `op` - The host's operation
    /// * `id` - The writer
    /// * `stripe` - The stripe
    /// * `block` - The block
    /// * `pos` - The position to try first
    pub(crate) fn invoke_read(
        &mut self,
        op: OpId,
        id: WriterId,
        stripe: StripeIx,
        block: BlockIx,
        pos: Pos,
    ) -> bool {
        let Some(volume) = self.writers.get(&id).map(|w| w.volume) else {
            return false;
        };
        let kind = OpKind::Read { writer: id, volume, stripe, block };
        self.host_op(op, id, kind, Some(Pending::Read { op, stripe, block, pos }))
    }

    /// The host sends a FLUSH
    ///
    /// # Arguments
    ///
    /// * `op` - The host's operation
    /// * `id` - The writer
    pub(crate) fn invoke_flush(&mut self, op: OpId, id: WriterId) -> bool {
        let Some(volume) = self.writers.get(&id).map(|w| w.volume) else {
            return false;
        };
        self.host_op(op, id, OpKind::Flush { writer: id, volume }, Some(Pending::Flush { op }))
    }

    /// The host takes a snapshot
    ///
    /// # Arguments
    ///
    /// * `op` - The host's operation
    /// * `id` - The writer
    pub(crate) fn invoke_snapshot(&mut self, op: OpId, id: WriterId) -> bool {
        let Some(volume) = self.writers.get(&id).map(|w| w.volume) else {
            return false;
        };
        self.host_op(op, id, OpKind::Snapshot { writer: id, volume }, Some(Pending::Snapshot { op }))
    }

    /// The host detaches: the writer drains, clears its tracts and then its attachment
    ///
    /// # Arguments
    ///
    /// * `op` - The host's operation
    /// * `id` - The writer
    pub(crate) fn invoke_detach(&mut self, op: OpId, id: WriterId) -> bool {
        let Some(volume) = self.writers.get(&id).map(|w| w.volume) else {
            return false;
        };
        let serving = self.writers[&id].phase == Phase::Serving;
        if !self.host_op(op, id, OpKind::Detach { writer: id, volume }, None) {
            return false;
        }
        if serving {
            let writer = self.writers.get_mut(&id).expect("just put back");
            writer.detach = Some(op);
            writer.phase = Phase::Detaching;
        }
        true
    }

    /// A message reaches a writer
    ///
    /// # Arguments
    ///
    /// * `id` - The writer
    /// * `msg` - The message
    pub(crate) fn writer_receive(&mut self, id: WriterId, msg: &crate::volume::event::Message) {
        let Some(mut writer) = self.take_writer(id) else {
            return;
        };
        if !writer.runs() {
            self.writers.insert(id, writer);
            return;
        }
        // a mark's answer older than the newest row the writer has seen is a copy's, decided before
        // something it has heard of since, perhaps its tract's clear: it settles nothing and changes
        // nothing, so a mark still out is asked again at the next resend (`x23-resent-clear`)
        if let Body::RowDecided { cmd: RowCommand::MarkTract { .. }, state, .. } = &msg.body {
            if writer.row.as_ref().is_some_and(|row| state.version < row.version) {
                self.put_writer(writer);
                return;
            }
        }
        // whether the message answers a request still out, rather than a copy answered already
        let settled = writer
            .outstanding
            .iter()
            .any(|(to, request)| answers(*to, request, msg.from, &msg.body));
        // whatever answers a request it kept for a resend settles that request
        writer
            .outstanding
            .retain(|(to, request)| !answers(*to, request, msg.from, &msg.body));
        match &msg.body {
            Body::RowAnswer { state, .. } => {
                self.note_row(&mut writer, state);
                if writer.phase == Phase::Attaching {
                    self.attach_step(&mut writer, state);
                }
            }
            Body::RowDecided { cmd, committed, state, .. } => {
                self.note_row(&mut writer, state);
                self.row_decided(&mut writer, cmd, *committed, state, settled);
            }
            Body::GroupAnswer { group, state } => {
                writer.reading.remove(group);
                self.note_view(&mut writer, *group, state);
            }
            Body::GroupDecided { group, cmd, committed, state } => {
                self.note_view(&mut writer, *group, state);
                self.group_decided(&mut writer, cmd, *committed, state);
            }
            Body::LaneAnswer { label, result, .. } => {
                if let Endpoint::Slice(slice) = msg.from {
                    self.lane_answer(&mut writer, slice, *label, *result);
                }
            }
            Body::ReadAnswer { op, result } => {
                if let Endpoint::Slice(slice) = msg.from {
                    self.read_answer(&mut writer, slice, *op, *result);
                }
            }
            Body::Listed { stripe, result, .. } => {
                if let Endpoint::Slice(slice) = msg.from {
                    self.listed(&mut writer, slice, *stripe, result);
                }
            }
            Body::Copied { stripe, .. } => {
                if let Endpoint::Slice(slice) = msg.from {
                    self.copied(&mut writer, slice, *stripe);
                }
            }
            Body::Flushed { through, .. } => {
                if let Endpoint::Slice(slice) = msg.from {
                    self.flushed(&mut writer, slice, *through);
                }
            }
            _ => {}
        }
        self.put_writer(writer);
    }

    /// Keep the newer of the row a writer had and one it was answered with
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `state` - The row it was answered with
    fn note_row(&mut self, writer: &mut Writer, state: &RowState) {
        if writer.row.as_ref().is_none_or(|row| state.version > row.version) {
            writer.row = Some(state.clone());
        }
    }

    /// A writer attaching reads the row: it proposes its attach or takeover, or is declined
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `state` - The row
    fn attach_step(&mut self, writer: &mut Writer, state: &RowState) {
        let volume = writer.volume;
        if state.attachment == Some(writer.id) {
            // its own commit, whose answer it missed
            self.attached(writer, state);
        } else if writer.from.is_none() && state.attachment.is_none() {
            let cmd = RowCommand::Attach { writer: writer.id, version: state.version };
            self.ask(writer, Endpoint::Row(volume), Body::RowPropose(cmd));
        } else if writer.from.is_some() && state.attachment == writer.from {
            let cmd = RowCommand::Takeover {
                writer: writer.id,
                from: writer.from.expect("a takeover names its attachment"),
                version: state.version,
            };
            self.ask(writer, Endpoint::Row(volume), Body::RowPropose(cmd));
        } else {
            // attached to another, or the attachment it would supersede is gone
            let op = writer.op;
            writer.phase = Phase::Declined;
            self.answer(writer, op, Outcome::Declined(Declined::Attached));
        }
    }

    /// A writer's attach or takeover committed: it takes the row's number, and a takeover bars every
    /// group before anything else
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `state` - The row it committed
    fn attached(&mut self, writer: &mut Writer, state: &RowState) {
        if writer.phase != Phase::Attaching {
            return;
        }
        writer.number = state.writer;
        // every dirty tract it finds is reconciled stripe by stripe before it is served
        writer.inherited = state.dirty.clone();
        writer.reconciling = state.dirty.clone();
        for tract in &state.dirty {
            writer.tracts.insert(*tract, TractState::Dirty);
        }
        // pending snapshots are its to complete, and every write carries every boundary the row
        // names, a complete snapshot's too, since a chunk first written past it later still copies
        for snapshot in &state.snapshots {
            if !snapshot.complete {
                writer.snapshots.insert(snapshot.id, snapshot.boundary);
            }
        }
        writer.boundaries = state.snapshots.iter().map(|snap| (snap.id, snap.boundary)).collect();
        if writer.from.is_some() || !state.dirty.is_empty() {
            // a forced takeover bars the volume in every group of the stripe table first
            writer.phase = Phase::Barring;
            for group in writer.layout.group_ids() {
                let cmd = GroupCommand::Bar { volume: writer.volume, below: writer.number };
                self.ask(writer, Endpoint::Group(group), Body::GroupPropose(cmd));
            }
        } else {
            self.start_serving(writer);
        }
    }

    /// A writer begins serving its host
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    fn start_serving(&mut self, writer: &mut Writer) {
        writer.phase = Phase::Serving;
        let op = writer.op;
        self.answer(writer, op, Outcome::Done);
        self.check_reconciled(writer);
    }

    /// Whether a writer's takeover has reconciled every dirty tract it found, and say so once
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    fn check_reconciled(&mut self, writer: &mut Writer) {
        if writer.from.is_some() && !writer.reconciled && writer.reconciling.is_empty() && writer.active() {
            writer.reconciled = true;
            self.coverage.takeovers_completed += 1;
            self.fact(Fact::TakeoverComplete {
                writer: writer.id,
                volume: writer.volume,
                number: writer.number,
            });
        }
    }

    /// A writer learns it is superseded: it fails every host operation it holds and stops
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    fn barred(&mut self, writer: &mut Writer) {
        if writer.phase == Phase::Barred {
            return;
        }
        writer.phase = Phase::Barred;
        for op in std::mem::take(&mut writer.host_ops) {
            self.history.complete(op, Outcome::Barred, self.step);
        }
        self.coverage.writers_barred += 1;
    }

    /// A writer process dies: every host operation it held may or may not have taken effect
    ///
    /// # Arguments
    ///
    /// * `id` - The writer
    pub(crate) fn writer_crash(&mut self, id: WriterId) -> bool {
        let Some(mut writer) = self.take_writer(id) else {
            return false;
        };
        if !writer.runs() {
            self.writers.insert(id, writer);
            return false;
        }
        writer.phase = Phase::Crashed;
        for op in std::mem::take(&mut writer.host_ops) {
            self.history.complete(op, Outcome::Unknown, self.step);
        }
        self.coverage.writer_crashes += 1;
        self.fact(Fact::WriterCrashed { writer: id });
        self.writers.insert(id, writer);
        true
    }

    /// What a volume row's group decided for a writer
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `cmd` - The command
    /// * `committed` - Whether it committed
    /// * `state` - The row after it
    /// * `settled` - Whether it answered a request still out, rather than a copy answered already
    fn row_decided(&mut self, writer: &mut Writer, cmd: &RowCommand, committed: bool, state: &RowState, settled: bool) {
        // a change of its own the row refuses below another writer's number means it is superseded
        let superseded = !committed && state.writer != writer.number && writer.number > WriterNo(0);
        match cmd {
            RowCommand::Attach { .. } | RowCommand::Takeover { .. } => {
                if writer.phase != Phase::Attaching {
                    return;
                }
                if state.attachment == Some(writer.id) {
                    self.attached(writer, state);
                } else if !committed {
                    // the row moved since it was read: look again
                    self.attach_step(writer, state);
                }
            }
            RowCommand::MarkTract { tract, .. } => {
                if committed {
                    // a clearing tract is the clear's to decide: a copy of its mark answered late
                    // never lets a write out while the clear may commit (`x23-resent-clear`)
                    if writer.tracts.get(tract) != Some(&TractState::Clearing) {
                        writer.tracts.insert(*tract, TractState::Dirty);
                    }
                } else if superseded {
                    self.barred(writer);
                } else {
                    writer.tracts.remove(tract);
                }
            }
            RowCommand::ClearTracts { tracts, .. } => {
                // a clear's version names it, so an answer to a copy settled already is a late
                // copy's and changes no tract (`x23-resent-clear`)
                if !settled && !superseded {
                    return;
                }
                if committed {
                    for tract in tracts {
                        if writer.tracts.get(tract) == Some(&TractState::Clearing) {
                            writer.tracts.remove(tract);
                        }
                        writer.reconciling.remove(tract);
                    }
                    self.check_reconciled(writer);
                } else if superseded {
                    self.barred(writer);
                } else {
                    // refused at a version the row has moved past: dirty again, to be cleared at
                    // the version this answer carries
                    for tract in tracts {
                        if writer.tracts.get(tract) == Some(&TractState::Clearing) {
                            writer.tracts.insert(*tract, TractState::Dirty);
                        }
                    }
                }
            }
            RowCommand::Snapshot { boundary, .. } => {
                if committed {
                    if let Some(snapshot) = state.snapshot_at(*boundary) {
                        let (id, boundary) = (snapshot.id, snapshot.boundary);
                        // every write from here on carries this boundary beside every older one
                        writer.boundaries.insert(id, boundary);
                        if !snapshot.complete {
                            writer.snapshots.insert(id, boundary);
                        }
                        let (done, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut writer.snapshot_ops)
                            .into_iter()
                            .partition(|(_, b)| *b == boundary);
                        writer.snapshot_ops = rest;
                        for (op, _) in done {
                            self.answer(writer, op, Outcome::Snapshot { id, boundary });
                        }
                    }
                } else if superseded {
                    self.barred(writer);
                }
            }
            RowCommand::CompleteSnapshot { id, .. } => {
                if committed {
                    writer.snapshots.remove(id);
                } else if superseded {
                    self.barred(writer);
                }
            }
            RowCommand::Detach { .. } => {
                if committed {
                    writer.phase = Phase::Detached;
                    if let Some(op) = writer.detach {
                        self.answer(writer, op, Outcome::Done);
                    }
                    // whatever else the host still waited on is not answered now
                    for op in std::mem::take(&mut writer.host_ops) {
                        self.history.complete(op, Outcome::Declined(Declined::NotServing), self.step);
                    }
                } else if superseded {
                    self.barred(writer);
                }
            }
        }
    }

    /// Keep the newer of a group's state a writer had and one it was answered with, and act on
    /// what changed: writes at an old epoch sent again, acknowledgements and flushes judged again
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `group` - The group
    /// * `state` - Its state
    fn note_view(&mut self, writer: &mut Writer, group: GroupIx, state: &GroupState) {
        if writer.views.get(&group).is_some_and(|view| view.version >= state.version) {
            return;
        }
        writer.views.insert(group, state.clone());
        let layout = writer.layout;
        // a write stamped with an old epoch goes again, the same write, to the set the state names
        let stale: Vec<WriteNo> = writer
            .writes
            .iter()
            .filter(|(_, w)| layout.group_of(layout.pg_of(w.stripe)) == group)
            .filter(|(_, w)| state.pg(layout.pg_of(w.stripe)).epoch != w.epoch)
            .map(|(number, _)| *number)
            .collect();
        for number in stale {
            self.send_again(writer, number);
        }
        // a first touch begun at another epoch begins again
        writer.touches.retain(|stripe, touch| {
            layout.group_of(touch.pg) != group || state.pg(layout.pg_of(*stripe)).epoch == touch.epoch
        });
        // marks may have committed: every write of the group is judged again
        let writes: Vec<WriteNo> = writer
            .writes
            .iter()
            .filter(|(_, w)| layout.group_of(layout.pg_of(w.stripe)) == group)
            .map(|(number, _)| *number)
            .collect();
        for number in writes {
            self.check_ack(writer, number);
        }
        self.recheck_flush(writer);
    }

    /// What a tablet group of the stripe table decided for a writer
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `cmd` - The command
    /// * `committed` - Whether it committed
    /// * `state` - The group after it
    fn group_decided(&mut self, writer: &mut Writer, cmd: &GroupCommand, committed: bool, state: &GroupState) {
        match cmd {
            GroupCommand::Bar { volume, below } => {
                if writer.phase != Phase::Barring || *volume != writer.volume || *below != writer.number {
                    return;
                }
                if let Some(group) = writer
                    .layout
                    .group_ids()
                    .into_iter()
                    .find(|group| writer.views.get(group).is_some_and(|v| v == state))
                {
                    writer.barred_in.insert(group);
                }
                // every group barred: the takeover serves its clean tracts at once
                if writer.barred_in.len() == writer.layout.group_ids().len() {
                    self.start_serving(writer);
                }
            }
            GroupCommand::Mark { pg, pos, volume, .. } => {
                if *volume != writer.volume {
                    return;
                }
                writer.marking.remove(&(*pg, *pos));
                if committed {
                    // the writer that committed a mark tells the marked slices
                    for slice in state.pg(*pg).slices(*pos) {
                        self.send(writer.endpoint(), Endpoint::Slice(slice), Body::TellMark { pg: *pg });
                    }
                    for touch in writer.touches.values_mut() {
                        if touch.pg == *pg {
                            touch.marks_out.remove(pos);
                        }
                    }
                    let stripes: Vec<StripeIx> = writer.touches.keys().copied().collect();
                    for stripe in stripes {
                        self.check_touch(writer, stripe);
                    }
                } else if state.bar(writer.volume) > writer.number {
                    self.barred(writer);
                } else {
                    // refused at another epoch, or on a position it relied on that is no longer
                    // current: the state it was answered with is noted already, so every write is
                    // judged again by it, and a touch waiting on the mark begins again
                    writer
                        .touches
                        .retain(|_, touch| touch.pg != *pg || !touch.marks_out.contains(pos));
                }
            }
            _ => {}
        }
    }

    /// Propose a mark of a position for a writer, unless one is out
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `pg` - The placement group
    /// * `pos` - The position
    /// * `since` - The label from which it may lack the volume's writes
    /// * `restarted` - Whether it is a write-back position's restart
    /// * `relies` - The positions it relies on, each to be current when it commits
    fn propose_mark(&mut self, writer: &mut Writer, pg: PgIx, pos: Pos, since: Label, restarted: bool, relies: Vec<Pos>) {
        let Some(epoch) = writer.pg(pg).map(|state| state.epoch) else {
            return;
        };
        if !writer.marking.insert((pg, pos)) {
            return;
        }
        let cmd = GroupCommand::Mark {
            volume: writer.volume,
            writer: writer.number,
            pg,
            pos,
            since,
            epoch,
            restarted,
            relies,
        };
        let group = writer.layout.group_of(pg);
        self.ask(writer, Endpoint::Group(group), Body::GroupPropose(cmd));
    }

    /// A slice answers one of a writer's lane writes
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `slice` - The slice
    /// * `label` - The write's label
    /// * `result` - What the slice did
    fn lane_answer(&mut self, writer: &mut Writer, slice: SliceId, label: Label, result: WriteResult) {
        if label.writer != writer.number {
            return;
        }
        match result {
            WriteResult::Journalled | WriteResult::Superseded => {
                if result == WriteResult::Superseded {
                    self.coverage.superseded += 1;
                }
                writer.since_flush.insert(slice);
                if let Some(write) = writer.writes.get_mut(&label.write) {
                    write.answered.insert(slice);
                    self.check_ack(writer, label.write);
                }
            }
            WriteResult::Refused(Refusal::Barred) => {
                self.coverage.barred_refusals += 1;
                self.barred(writer);
            }
            WriteResult::Refused(Refusal::Placement { .. }) => {
                // a refusal sends the writer to read the group's state again
                self.coverage.placement_refusals += 1;
                if let Some(write) = writer.writes.get(&label.write) {
                    let group = writer.layout.group_of(writer.layout.pg_of(write.stripe));
                    self.read_group(writer, group);
                }
            }
            WriteResult::Refused(_) => {}
        }
    }

    /// Judge whether a write is acknowledged, and answer its host once it is
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `number` - The write's number
    fn check_ack(&mut self, writer: &mut Writer, number: WriteNo) {
        let Some(write) = writer.writes.get(&number) else {
            return;
        };
        if !writer.acknowledgeable(write) {
            // a view leaving fewer than k + f current positions may be stale: read the group again
            let pg = writer.layout.pg_of(write.stripe);
            let short = writer.pg(pg).is_some_and(|state| {
                state.pos_ids().into_iter().filter(|pos| state.current(*pos)).count() < ACK_FLOOR
            });
            if short {
                self.read_group(writer, writer.layout.group_of(pg));
            }
            return;
        }
        // held by every position it waits on: answered, and kept no longer
        let write = writer.writes.remove(&number).expect("just found");
        let past_a_mark = writer
            .pg(writer.layout.pg_of(write.stripe))
            .is_some_and(|state| state.marks.values().any(|mark| !mark.rebuilding));
        if write.discard {
            self.coverage.discards += 1;
        } else {
            self.coverage.writes_acked += 1;
        }
        if past_a_mark {
            self.coverage.writes_acked_past_a_mark += 1;
        }
        self.answer(writer, write.op, Outcome::Written { label: write.label });
        // the acknowledged prefix moves past every write answered in order
        writer.acked_above.insert(number.0);
        while writer.acked_above.remove(&(writer.acked_prefix + 1)) {
            writer.acked_prefix += 1;
        }
    }

    /// Send a write again, byte for byte, to every slice of its group's set that has not answered it
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `number` - The write's number
    fn send_again(&mut self, writer: &mut Writer, number: WriteNo) {
        let Some(write) = writer.writes.get(&number) else {
            return;
        };
        let pg = writer.layout.pg_of(write.stripe);
        let Some(state) = writer.pg(pg) else {
            return;
        };
        let epoch = state.epoch;
        let targets: Vec<SliceId> = state
            .all_slices()
            .into_iter()
            .filter(|slice| !write.answered.contains(slice))
            .collect();
        let body = Body::LaneWrite {
            volume: writer.volume,
            stripe: write.stripe,
            pg,
            alloc: write.alloc,
            label: write.label,
            blocks: if write.discard { Vec::new() } else { write.blocks.clone() },
            discard: write.discard,
            epoch,
            boundaries: write.boundaries.clone(),
        };
        for slice in targets {
            self.send(writer.endpoint(), Endpoint::Slice(slice), body.clone());
        }
        writer.writes.get_mut(&number).expect("just found").epoch = epoch;
    }

    /// A write's straggler bound passes: every silent current position is marked, once `k + f` hold it
    ///
    /// # Arguments
    ///
    /// * `id` - The writer
    /// * `number` - The write
    pub(crate) fn straggler(&mut self, id: WriterId, number: WriteNo) -> bool {
        let Some(mut writer) = self.take_writer(id) else {
            return false;
        };
        let silent = match writer.writes.get(&number) {
            Some(write) if writer.active() => writer.stragglers(write),
            _ => Vec::new(),
        };
        if silent.is_empty() {
            self.writers.insert(id, writer);
            return false;
        }
        let stripe = writer.writes[&number].stripe;
        let pg = writer.layout.pg_of(stripe);
        // the mark relies on the current positions that hold the write, k + f of them or more
        let relies: Vec<Pos> = writer
            .holders(&writer.writes[&number])
            .map(|(current, _, holding)| holding.into_iter().filter(|pos| current.contains(pos)).collect())
            .unwrap_or_default();
        for pos in silent {
            // the position may lack every write of the group it has not answered, from the first
            let slices = writer.pg(pg).map(|state| state.slices(pos)).unwrap_or_default();
            let since = writer
                .writes
                .values()
                .filter(|w| writer.layout.pg_of(w.stripe) == pg)
                .filter(|w| !slices.iter().all(|s| w.answered.contains(s)))
                .map(|w| w.label)
                .min()
                .unwrap_or(writer.writes[&number].label);
            self.propose_mark(&mut writer, pg, pos, since, false, relies.clone());
        }
        self.put_writer(writer);
        true
    }

    /// Start a read: from the writer's buffer if the block's last write is in flight, else from one
    /// current position
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `op` - The host's read
    /// * `stripe` - The stripe
    /// * `block` - The block
    /// * `pos` - The position to try first
    fn start_read(&mut self, writer: &mut Writer, op: OpId, stripe: StripeIx, block: BlockIx, pos: Pos) -> bool {
        // a stripe of a dirty tract is touched before any block of it is served
        if !self.ready_to_serve(writer, stripe) {
            return false;
        }
        // the buffer serves the block only while its last write is still in flight: an older write
        // still out never answers for a newer one already acknowledged
        let last = writer.latest.get(&(stripe, block)).copied();
        let buffered = writer
            .writes
            .values()
            .filter(|w| w.stripe == stripe && (w.discard || w.blocks.contains(&block)))
            .max_by_key(|w| w.label)
            .filter(|w| Some(w.label) == last)
            .map(|w| if w.discard { Label::ABSENT } else { w.label });
        if let Some(label) = buffered {
            self.coverage.reads_from_buffer += 1;
            self.answer(writer, op, Outcome::Read { label, from: ReadFrom::Buffer });
            return true;
        }
        let group = writer.layout.group_of(writer.layout.pg_of(stripe));
        if !self.ensure_view(writer, group) {
            return false;
        }
        writer.reads.insert(
            op,
            ReadState { stripe, block, hint: pos, tried: BTreeSet::new(), at: None },
        );
        self.try_read(writer, op);
        true
    }

    /// Send a read to the next current position it has not tried, or give it up
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `op` - The host's read
    fn try_read(&mut self, writer: &mut Writer, op: OpId) {
        let Some(read) = writer.reads.get(&op).cloned() else {
            return;
        };
        let pg = writer.layout.pg_of(read.stripe);
        let Some(state) = writer.pg(pg).cloned() else {
            return;
        };
        // reads stay on a moving position's old slice until the switch, and never go to a marked one
        let next = (0..WIDTH)
            .map(|offset| Pos(((usize::from(read.hint.0) + offset) % WIDTH) as u8))
            .find(|pos| state.current(*pos) && !read.tried.contains(pos));
        match next {
            Some(pos) => {
                let slice = state.positions[usize::from(pos.0)];
                writer.reads.get_mut(&op).expect("just found").at = Some((pos, slice));
                let body = Body::LaneRead {
                    op,
                    volume: writer.volume,
                    stripe: read.stripe,
                    pg,
                    block: read.block,
                    alloc: writer.allocs.get(&read.stripe).copied().unwrap_or_default(),
                    writer: writer.number,
                };
                self.send(writer.endpoint(), Endpoint::Slice(slice), body);
            }
            None => {
                writer.reads.remove(&op);
                self.answer(writer, op, Outcome::Declined(Declined::Unreadable));
            }
        }
    }

    /// A slice answers a writer's read
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `slice` - The slice
    /// * `op` - The host's read
    /// * `result` - What it answered
    fn read_answer(&mut self, writer: &mut Writer, slice: SliceId, op: OpId, result: ReadResult) {
        let Some(read) = writer.reads.get(&op).cloned() else {
            return;
        };
        let Some((pos, at)) = read.at else {
            return;
        };
        if at != slice {
            return;
        }
        match result {
            ReadResult::Label(label) => {
                writer.reads.remove(&op);
                self.coverage.reads_from_slice += 1;
                self.answer(writer, op, Outcome::Read { label, from: ReadFrom::Slice(slice) });
            }
            ReadResult::Refused(Refusal::Barred) => {
                self.coverage.barred_refusals += 1;
                self.barred(writer);
            }
            ReadResult::Refused(refusal) => {
                self.coverage.reads_refused += 1;
                let pg = writer.layout.pg_of(read.stripe);
                match refusal {
                    // a restarted write-back position is marked from the last flush it synced,
                    // relying on no other position, as every restart's mark
                    Refusal::Restarted { flushed } => self.propose_mark(writer, pg, pos, flushed, true, Vec::new()),
                    Refusal::Placement { .. } => {
                        let group = writer.layout.group_of(pg);
                        self.read_group(writer, group);
                    }
                    _ => {}
                }
                // and the read is taken to the next current position
                let read = writer.reads.get_mut(&op).expect("just found");
                read.tried.insert(pos);
                read.at = None;
                self.try_read(writer, op);
            }
        }
    }

    /// Whether a writer may serve a block of a stripe: a stripe of a dirty tract it found is
    /// touched first, which this begins if it has not
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `stripe` - The stripe
    fn ready_to_serve(&mut self, writer: &mut Writer, stripe: StripeIx) -> bool {
        let tract = writer.layout.tract_of(stripe);
        if writer.inherited.contains(&tract) && !writer.touched.contains(&stripe) {
            self.ensure_touch(writer, stripe);
            return false;
        }
        true
    }

    /// Begin a stripe's first touch, unless it runs or is done: list every current position,
    /// raising each one's bar to the writer's number
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `stripe` - The stripe
    fn ensure_touch(&mut self, writer: &mut Writer, stripe: StripeIx) {
        if writer.touches.contains_key(&stripe) || writer.touched.contains(&stripe) {
            return;
        }
        let pg = writer.layout.pg_of(stripe);
        if !self.ensure_view(writer, writer.layout.group_of(pg)) {
            return;
        }
        let state = writer.pg(pg).cloned().expect("just ensured");
        let mut asked = BTreeMap::new();
        for pos in state.pos_ids().into_iter().filter(|pos| state.current(*pos)) {
            for slice in state.slices(pos) {
                asked.insert(slice, pos);
            }
        }
        // with no current position there is nothing to touch from until one is rebuilt or the group
        // recovered, which tells the writer nothing: it reads the group again, as a resend does
        if asked.is_empty() {
            self.read_group(writer, writer.layout.group_of(pg));
            return;
        }
        for slice in asked.keys() {
            let body = Body::List { volume: writer.volume, stripe, pg, writer: Some(writer.number) };
            self.send(writer.endpoint(), Endpoint::Slice(*slice), body);
        }
        writer.touches.insert(
            stripe,
            Touch {
                pg,
                epoch: state.epoch,
                asked,
                listings: BTreeMap::new(),
                target: None,
                copies_out: BTreeSet::new(),
                marks_out: BTreeSet::new(),
                copied: 0,
            },
        );
    }

    /// A slice answers a first touch's listing
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `slice` - The slice
    /// * `stripe` - The stripe
    /// * `result` - Its listing, or why it refused
    fn listed(&mut self, writer: &mut Writer, slice: SliceId, stripe: StripeIx, result: &ListResult) {
        let Some(touch) = writer.touches.get(&stripe) else {
            return;
        };
        let Some(pos) = touch.asked.get(&slice).copied() else {
            return;
        };
        if touch.target.is_some() {
            return;
        }
        let pg = touch.pg;
        match result {
            ListResult::Listing(listing) => {
                // a restarted write-back position is marked, and is no source; it relies on no
                // other position, since a group whose every position restarted is recovered
                if let Some(flushed) = listing.restarted {
                    self.propose_mark(writer, pg, pos, flushed, true, Vec::new());
                    writer.touches.get_mut(&stripe).expect("just found").marks_out.insert(pos);
                }
                writer
                    .touches
                    .get_mut(&stripe)
                    .expect("just found")
                    .listings
                    .insert(slice, listing.clone());
                self.check_touch(writer, stripe);
            }
            ListResult::Refused(Refusal::Barred) => {
                self.coverage.barred_refusals += 1;
                self.barred(writer);
            }
            ListResult::Refused(_) => {}
        }
    }

    /// A first touch stops waiting for its listings: every silent position is marked
    ///
    /// # Arguments
    ///
    /// * `id` - The writer
    /// * `stripe` - The stripe
    pub(crate) fn touch_timeout(&mut self, id: WriterId, stripe: StripeIx) -> bool {
        let Some(mut writer) = self.take_writer(id) else {
            return false;
        };
        let (silent, relies): (BTreeSet<Pos>, Vec<Pos>) = match writer.touches.get(&stripe) {
            Some(touch) if touch.times_out() && writer.active() => {
                (touch.silent(), touch.sources().into_iter().collect())
            }
            _ => (BTreeSet::new(), Vec::new()),
        };
        if silent.is_empty() {
            self.writers.insert(id, writer);
            return false;
        }
        let pg = writer.touches[&stripe].pg;
        for pos in silent {
            // an unreachable position may lack anything: it is marked from nothing, relying on the
            // positions the touch adopts from
            self.propose_mark(&mut writer, pg, pos, Label::ABSENT, false, relies.clone());
            writer.touches.get_mut(&stripe).expect("just found").marks_out.insert(pos);
        }
        self.decide_touch(&mut writer, stripe);
        self.put_writer(writer);
        true
    }

    /// Judge a first touch: decide what it adopts once every listing is in, or finish it once
    /// every copy is laid and every mark committed
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `stripe` - The stripe
    fn check_touch(&mut self, writer: &mut Writer, stripe: StripeIx) {
        let Some(touch) = writer.touches.get(&stripe) else {
            return;
        };
        match &touch.target {
            None => {
                if touch.asked.keys().all(|slice| touch.listings.contains_key(slice)) {
                    self.decide_touch(writer, stripe);
                }
            }
            Some(_) => {
                if touch.copies_out.is_empty() && touch.marks_out.is_empty() {
                    self.finish_touch(writer, stripe);
                }
            }
        }
    }

    /// Decide a first touch: for every block the newest label among current positions, never a
    /// marked one, copied to every current position that lacks it
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `stripe` - The stripe
    fn decide_touch(&mut self, writer: &mut Writer, stripe: StripeIx) {
        let touch = writer.touches.get(&stripe).expect("deciding a running touch").clone();
        // the sources: current positions that answered and are not being marked
        let sources: Vec<(SliceId, &Listing)> = touch
            .listings
            .iter()
            .filter(|(slice, listing)| {
                listing.restarted.is_none() && !touch.marks_out.contains(&touch.asked[*slice])
            })
            .map(|(slice, listing)| (*slice, listing))
            .collect();
        if sources.is_empty() {
            // nothing to adopt from: the touch begins again once a position is current
            writer.touches.remove(&stripe);
            return;
        }
        // the newest allocation, blocks and every snapshot among them
        let listings: Vec<&Listing> = sources.iter().map(|(_, listing)| *listing).collect();
        let adopted = adopt(&listings, writer.row.as_ref());
        // every source that lacks any of it, a snapshot as it would answer it included, is sent the copy
        let mut copies_out = BTreeSet::new();
        for (slice, listing) in &sources {
            if adopted.lacked_by(listing) {
                let body = Body::Copy {
                    volume: writer.volume,
                    stripe,
                    alloc: adopted.alloc,
                    current: writer.number,
                    blocks: adopted.blocks.clone(),
                    copies: adopted.copies.clone(),
                    boundaries: adopted.boundaries.clone(),
                };
                self.send(writer.endpoint(), Endpoint::Slice(*slice), body);
                copies_out.insert(*slice);
            }
        }
        let known = writer.allocs.entry(stripe).or_default();
        if adopted.alloc > *known {
            *known = adopted.alloc;
        }
        let touch = writer.touches.get_mut(&stripe).expect("deciding a running touch");
        touch.target = Some(adopted);
        touch.copies_out = copies_out;
        self.check_touch(writer, stripe);
    }

    /// A slice laid a first touch's copy
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `slice` - The slice
    /// * `stripe` - The stripe
    fn copied(&mut self, writer: &mut Writer, slice: SliceId, stripe: StripeIx) {
        let Some(touch) = writer.touches.get_mut(&stripe) else {
            return;
        };
        if touch.copies_out.remove(&slice) {
            touch.copied += 1;
            self.check_touch(writer, stripe);
        }
    }

    /// A first touch is done: the stripe is served from here on
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `stripe` - The stripe
    fn finish_touch(&mut self, writer: &mut Writer, stripe: StripeIx) {
        let touch = writer.touches.remove(&stripe).expect("finishing a running touch");
        writer.touched.insert(stripe);
        writer.touch_slices.extend(touch.asked.keys().copied());
        self.coverage.first_touches += 1;
        self.coverage.touch_copies += touch.copied;
        self.fact(Fact::Touched {
            writer: writer.id,
            number: writer.number,
            stripe: StripeRef::new(writer.volume, stripe),
        });
        // a dirty tract is reconciled once every stripe of it is touched
        let tract = writer.layout.tract_of(stripe);
        if writer.layout.stripes_in(tract).iter().all(|s| writer.touched.contains(s)) {
            writer.inherited.remove(&tract);
        }
    }

    /// A writer touches a stripe of a dirty tract in the background
    ///
    /// # Arguments
    ///
    /// * `id` - The writer
    /// * `stripe` - The stripe
    pub(crate) fn reconcile(&mut self, id: WriterId, stripe: StripeIx) -> bool {
        let Some(mut writer) = self.take_writer(id) else {
            return false;
        };
        if !writer.active() || !writer.untouched().contains(&stripe) {
            self.writers.insert(id, writer);
            return false;
        }
        self.ensure_touch(&mut writer, stripe);
        self.put_writer(writer);
        true
    }

    /// A writer clears, in a batch, every tract whose writes are everywhere or marked, flushing
    /// first under write-back
    ///
    /// # Arguments
    ///
    /// * `id` - The writer
    pub(crate) fn clear_tracts(&mut self, id: WriterId) -> bool {
        let Some(mut writer) = self.take_writer(id) else {
            return false;
        };
        let clearable = writer.clearable();
        if !writer.active() || clearable.is_empty() {
            self.writers.insert(id, writer);
            return false;
        }
        self.clear(&mut writer, clearable);
        self.put_writer(writer);
        true
    }

    /// Propose clearing tracts a flush covers, and start a flush for the rest
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `tracts` - The tracts to clear
    fn clear(&mut self, writer: &mut Writer, tracts: Vec<Tract>) {
        let (covered, unflushed): (Vec<Tract>, Vec<Tract>) = tracts.into_iter().partition(|tract| {
            writer.flushed_past(writer.written.get(tract).copied().unwrap_or_default())
        });
        if !unflushed.is_empty() && writer.flush.is_none() {
            self.start_flush(writer, None);
        }
        if covered.is_empty() {
            return;
        }
        for tract in &covered {
            writer.tracts.insert(*tract, TractState::Clearing);
        }
        // conditioned on the row's version it last read, so a late copy never clears a later mark
        let version = writer.row.as_ref().map_or(0, |row| row.version);
        let cmd = RowCommand::ClearTracts { tracts: covered, writer: writer.number, version };
        self.ask(writer, Endpoint::Row(writer.volume), Body::RowPropose(cmd));
    }

    /// Whether a writer's tract is dirty for a write into it, marking it if it is clean
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `stripe` - The stripe written
    fn tract_ready(&mut self, writer: &mut Writer, stripe: StripeIx) -> bool {
        let tract = writer.layout.tract_of(stripe);
        match writer.tracts.get(&tract) {
            Some(TractState::Dirty) => true,
            Some(_) => false,
            None => {
                // the first write into a clean tract waits one commit
                writer.tracts.insert(tract, TractState::Marking);
                let cmd = RowCommand::MarkTract { tract, writer: writer.number };
                self.ask(writer, Endpoint::Row(writer.volume), Body::RowPropose(cmd));
                false
            }
        }
    }

    /// Number a write and send it to every slice of its group's set
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `op` - The host's operation
    /// * `stripe` - The stripe
    /// * `blocks` - The blocks
    /// * `discard` - Whether it discards the stripe
    fn send_write(&mut self, writer: &mut Writer, op: OpId, stripe: StripeIx, blocks: Vec<BlockIx>, discard: bool) {
        let pg = writer.layout.pg_of(stripe);
        let state = writer.pg(pg).cloned().expect("a write is sent with its group's state");
        // write numbers count from one under each writer number
        writer.count += 1;
        let label = Label { writer: writer.number, write: WriteNo(writer.count) };
        // a discard moves the stripe's allocation count, and every later write carries the new one
        let alloc = if discard {
            let next = writer.allocs.get(&stripe).copied().unwrap_or_default().next();
            writer.allocs.insert(stripe, next);
            next
        } else {
            writer.allocs.get(&stripe).copied().unwrap_or_default()
        };
        let body = Body::LaneWrite {
            volume: writer.volume,
            stripe,
            pg,
            alloc,
            label,
            blocks: if discard { Vec::new() } else { blocks.clone() },
            discard,
            epoch: state.epoch,
            boundaries: writer.boundaries.clone(),
        };
        for slice in state.all_slices() {
            self.send(writer.endpoint(), Endpoint::Slice(slice), body.clone());
        }
        writer.written.insert(writer.layout.tract_of(stripe), label);
        // the block's last write, which a read is served from the buffer for only while it is in flight
        let touched_blocks = if discard { writer.layout.block_ids() } else { blocks.clone() };
        for block in touched_blocks {
            writer.latest.insert((stripe, block), label);
        }
        writer.writes.insert(
            label.write,
            InFlight {
                op,
                stripe,
                blocks,
                discard,
                alloc,
                label,
                epoch: state.epoch,
                boundaries: writer.boundaries.clone(),
                answered: BTreeSet::new(),
            },
        );
    }

    /// Start a host operation if what it waits on is in place
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `pending` - The operation
    fn start(&mut self, writer: &mut Writer, pending: &Pending) -> bool {
        match pending {
            Pending::Write { op, stripe, blocks, discard } => {
                // a write numbered past a snapshot's boundary waits for the row to name it, so it
                // carries the boundary
                if !writer.snapshot_ops.is_empty() {
                    return false;
                }
                if !self.ready_to_serve(writer, *stripe) || !self.tract_ready(writer, *stripe) {
                    return false;
                }
                let group = writer.layout.group_of(writer.layout.pg_of(*stripe));
                if !self.ensure_view(writer, group) {
                    return false;
                }
                self.send_write(writer, *op, *stripe, blocks.clone(), *discard);
                true
            }
            Pending::Read { op, stripe, block, pos } => self.start_read(writer, *op, *stripe, *block, *pos),
            Pending::Flush { op } => {
                // one flush at a time; a host's FLUSH waits for the one out
                if writer.flush.is_some() {
                    return false;
                }
                self.start_flush(writer, Some(*op));
                true
            }
            Pending::Snapshot { op } => {
                if !writer.snapshot_ops.is_empty() {
                    return false;
                }
                // the boundary is the writer's newest numbered write
                let boundary = Label { writer: writer.number, write: WriteNo(writer.count) };
                writer.snapshot_ops.push((*op, boundary));
                let cmd = RowCommand::Snapshot { boundary, writer: writer.number };
                self.ask(writer, Endpoint::Row(writer.volume), Body::RowPropose(cmd));
                true
            }
        }
    }

    /// Start a FLUSH to every slice written or touched since the last, excusing marked ones
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `op` - The host's FLUSH, or none for one the writer needs itself
    fn start_flush(&mut self, writer: &mut Writer, op: Option<OpId>) {
        let through = writer.prefix();
        // under write-through every acknowledged write is durable already
        if writer.durability == Durability::WriteThrough {
            if let Some(op) = op {
                self.coverage.flushes += 1;
                self.answer(writer, op, Outcome::Flushed { through });
            }
            return;
        }
        let mut targets = std::mem::take(&mut writer.since_flush);
        targets.extend(std::mem::take(&mut writer.touch_slices));
        let waiting: BTreeSet<SliceId> = targets.into_iter().filter(|s| !self.excused(writer, *s)).collect();
        for slice in &waiting {
            let body = Body::Flush { volume: writer.volume, through };
            self.send(writer.endpoint(), Endpoint::Slice(*slice), body);
        }
        writer.flush = Some(FlushState { ops: op.into_iter().collect(), through, waiting });
        self.recheck_flush(writer);
    }

    /// Whether a flush need not wait for a slice: every position it holds of the writer's groups
    /// is marked with no rebuild begun, or it holds none any more
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `slice` - The slice
    fn excused(&self, writer: &Writer, slice: SliceId) -> bool {
        let mut holds_awaited = false;
        for pg in writer.layout.pg_ids() {
            match writer.pg(pg) {
                // a group it has not read could hold the slice current
                None => return false,
                Some(state) => {
                    // a position whose rebuild has begun is waited on as a current one
                    if let Some(pos) = state.pos_of(slice) {
                        holds_awaited |= state.awaited(pos);
                    }
                }
            }
        }
        !holds_awaited
    }

    /// Excuse the slices a flush waits on that are marked now, and finish it once none is left
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    fn recheck_flush(&mut self, writer: &mut Writer) {
        let Some(flush) = writer.flush.clone() else {
            return;
        };
        let waiting: BTreeSet<SliceId> = flush.waiting.iter().copied().filter(|s| !self.excused(writer, *s)).collect();
        writer.flush.as_mut().expect("just found").waiting = waiting.clone();
        if waiting.is_empty() {
            self.finish_flush(writer);
        }
    }

    /// A slice answers a writer's FLUSH
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    /// * `slice` - The slice
    /// * `through` - The flush's label
    fn flushed(&mut self, writer: &mut Writer, slice: SliceId, through: Label) {
        let Some(flush) = writer.flush.as_mut() else {
            return;
        };
        if flush.through == through && flush.waiting.remove(&slice) && flush.waiting.is_empty() {
            self.finish_flush(writer);
        }
    }

    /// A FLUSH completed: every write acknowledged before it was issued is durable where held
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    fn finish_flush(&mut self, writer: &mut Writer) {
        let flush = writer.flush.take().expect("finishing a flush that is out");
        if flush.through > writer.last_flush {
            writer.last_flush = flush.through;
        }
        self.coverage.flushes += 1;
        for op in flush.ops {
            self.answer(writer, op, Outcome::Flushed { through: flush.through });
        }
    }

    /// Everything a writer does on its own once something changed: start what waited, complete
    /// snapshots, and drain towards a detach
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    fn housekeeping(&mut self, writer: &mut Writer) {
        if !writer.active() {
            return;
        }
        // every host operation that can start now does
        for pending in std::mem::take(&mut writer.pending) {
            if !writer.active() {
                break;
            }
            if !self.start(writer, &pending) {
                writer.pending.push(pending);
            }
        }
        self.complete_snapshots(writer);
        self.drain(writer);
    }

    /// Complete every pending snapshot once the writer knows every write at or below its boundary is
    /// held by every position or marked: none of its own still in flight, and every tract it inherited
    /// dirty reconciled, since an old writer's write there may be held by some positions only until a
    /// first touch makes them agree; and flushed under write-back
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    fn complete_snapshots(&mut self, writer: &mut Writer) {
        for (id, boundary) in writer.snapshots.clone() {
            let cmd = RowCommand::CompleteSnapshot { id, writer: writer.number };
            let asked = Body::RowPropose(cmd.clone());
            if writer.outstanding.iter().any(|(_, body)| *body == asked) {
                continue;
            }
            // every snapshot, its own too, waits for the stripes it inherited to be reconciled
            let reconciled = writer.inherited.is_empty() && writer.touches.is_empty();
            let (ready, covered) = if boundary.writer == writer.number {
                // its own: none of its writes at or below the boundary in flight, and flushed past it
                (
                    reconciled && writer.writes.values().all(|w| w.label > boundary),
                    writer.flushed_past(boundary),
                )
            } else {
                // an old writer's snapshot: a flush of this writer since
                (
                    reconciled,
                    writer.durability == Durability::WriteThrough || writer.last_flush.writer == writer.number,
                )
            };
            if !ready {
                continue;
            }
            if !covered {
                if writer.flush.is_none() {
                    self.start_flush(writer, None);
                }
                continue;
            }
            self.ask(writer, Endpoint::Row(writer.volume), asked);
        }
    }

    /// Drain a detaching writer: every write held or marked, flushed, every tract cleared, every
    /// snapshot completed, then the attachment cleared
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer
    fn drain(&mut self, writer: &mut Writer) {
        if writer.phase != Phase::Detaching {
            return;
        }
        if !writer.pending.is_empty()
            || !writer.writes.is_empty()
            || !writer.touches.is_empty()
            || !writer.inherited.is_empty()
            || !writer.snapshots.is_empty()
        {
            return;
        }
        // a flush before a detach, under write-back
        let newest = Label { writer: writer.number, write: WriteNo(writer.count) };
        if !writer.flushed_past(newest) {
            if writer.flush.is_none() {
                self.start_flush(writer, None);
            }
            return;
        }
        // every dirty tract cleared
        let dirty: Vec<Tract> = writer.clearable();
        if !dirty.is_empty() {
            self.clear(writer, dirty);
            return;
        }
        if !writer.tracts.is_empty() {
            return;
        }
        let cmd = RowCommand::Detach { writer: writer.number };
        let asked = Body::RowPropose(cmd);
        if !writer.outstanding.iter().any(|(_, body)| *body == asked) {
            self.ask(writer, Endpoint::Row(writer.volume), asked);
        }
    }

    /// A writer sends again everything it has had no answer to
    ///
    /// # Arguments
    ///
    /// * `id` - The writer
    pub(crate) fn resend_writer(&mut self, id: WriterId) -> bool {
        let Some(mut writer) = self.take_writer(id) else {
            return false;
        };
        if !writer.runs() || !writer.has_outstanding() {
            self.writers.insert(id, writer);
            return false;
        }
        let me = writer.endpoint();
        // requests to groups, the same requests
        for (to, body) in writer.outstanding.clone() {
            self.send(me, to, body);
        }
        // every write to the slices of its set that have not answered it, and the group of every
        // write still in flight read again, since its view may be what holds the write back
        let numbers: Vec<WriteNo> = writer.writes.keys().copied().collect();
        let mut groups = BTreeSet::new();
        for number in numbers {
            groups.insert(writer.layout.group_of(writer.layout.pg_of(writer.writes[&number].stripe)));
            self.send_again(&mut writer, number);
        }
        for group in groups {
            self.read_group(&mut writer, group);
        }
        // every read to the slice it is out at
        let reads: Vec<OpId> = writer.reads.keys().copied().collect();
        for op in reads {
            let read = writer.reads[&op].clone();
            if let Some((_, slice)) = read.at {
                let body = Body::LaneRead {
                    op,
                    volume: writer.volume,
                    stripe: read.stripe,
                    pg: writer.layout.pg_of(read.stripe),
                    block: read.block,
                    alloc: writer.allocs.get(&read.stripe).copied().unwrap_or_default(),
                    writer: writer.number,
                };
                self.send(me, Endpoint::Slice(slice), body);
            }
        }
        // every touch's listings and copies not yet answered
        for (stripe, touch) in writer.touches.clone() {
            match &touch.target {
                None => {
                    for slice in touch.asked.keys().filter(|s| !touch.listings.contains_key(s)) {
                        let body = Body::List {
                            volume: writer.volume,
                            stripe,
                            pg: touch.pg,
                            writer: Some(writer.number),
                        };
                        self.send(me, Endpoint::Slice(*slice), body);
                    }
                }
                Some(adopted) => {
                    for slice in &touch.copies_out {
                        let body = Body::Copy {
                            volume: writer.volume,
                            stripe,
                            alloc: adopted.alloc,
                            current: writer.number,
                            blocks: adopted.blocks.clone(),
                            copies: adopted.copies.clone(),
                            boundaries: adopted.boundaries.clone(),
                        };
                        self.send(me, Endpoint::Slice(*slice), body);
                    }
                }
            }
        }
        // and the flush to every slice it waits on
        if let Some(flush) = writer.flush.clone() {
            for slice in flush.waiting {
                let body = Body::Flush { volume: writer.volume, through: flush.through };
                self.send(me, Endpoint::Slice(slice), body);
            }
        }
        self.put_writer(writer);
        true
    }
}
