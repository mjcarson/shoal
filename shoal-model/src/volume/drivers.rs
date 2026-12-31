//! The placement group leader's drivers, and the read-only attachments that read snapshots
//!
//! A rebuild begins by committing its begin on the mark version and epoch it read, which moves the
//! epoch and flags the position so every writer that reads the group waits on it, and installs the
//! new epoch at every position's slice before it reads a source, as a move does: a write the mark
//! excused reaches the position by the copy, every later one by the writer. It then lists the
//! position's stripes from every current position, adopts each block's newest label, copies it to the
//! position by the one rule, and commits the position current at the epoch its begin moved to; a
//! concurrent mark changes the version and the commit is refused
//! ([W20](../../../docs/src/future-work/volumes/placement-under-a-writer.md#rebuilding-a-marked-position)).
//! Each copy carries the row's writer number, to which it raises its target's bar, and the commit
//! names it, so a takeover that barred the group above it since refuses the commit. It carries too
//! every snapshot boundary the row or a source names, and each snapshot as the sources hold it, their
//! copy or else their live blocks at or below its boundary, which the target learns and lays over its
//! own copy: a target that copied a stale chunk at a write past a boundary takes the sources' newer
//! blocks (`x23-rebuild-keeps-stale-copies`).
//! When every position is marked for a write-back restart, the rebuild recovers them all: it begins
//! the recovery, which moves the epoch, installs that epoch at every position, lists them all once all
//! are back, and commits at the epoch its begin moved to a recovery that lifts every restart mark, so
//! a writer whose view kept one of those marks is refused at every position before the listing, as a
//! rebuild's begin refuses it ([W17](../../../docs/src/future-work/volumes/writer-lane.md#durability)).
//! A move installs its new epoch at every holder
//! before it copies to the arrival, switches or aborts, and installs the epoch after
//! ([W20](../../../docs/src/future-work/volumes/placement-under-a-writer.md#moving-a-position)).
//! The begin's install at the arrival carries each volume's bar in the group as the begin left it,
//! to which the arrival raises its own before it answers: no first touch that finished before the
//! move listed the arrival, and the copy carries the row's writer number the driver read at its start,
//! which may predate a takeover (`x23-move-below-bar`). A bar committed after the begin is a
//! takeover's whose writer reads the move in the state it was decided in, so its first touches list
//! the arrival.
//!
//! Drivers run on the side of a partition holding a majority of the stripe table's replicas, as the
//! group leader they run beside does, and do not crash: a leader's failure hands its task to the
//! next, which reads the group again, and that is a resend.

use std::collections::{BTreeMap, BTreeSet};

use crate::ids::OpId;
use crate::volume::event::{Body, Endpoint, ListResult, Listing, Message, ReadResult, Role};
use crate::volume::group::{GroupCommand, GroupState, PgState};
use crate::volume::history::{Declined, OpKind, Outcome, ReadFrom};
use crate::volume::ids::{
    AllocCount, BlockIx, Epoch, Label, PgIx, Pos, SliceId, SnapshotIx, StripeIx, StripeRef, VolumeIx,
    WriterNo,
};
use crate::volume::layout::WIDTH;
use crate::volume::row::RowState;
use crate::volume::world::VolumeWorld;
use crate::volume::writer::answers;

/// What a stripe's current positions agree it holds, which a copy carries to a position lacking it
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Adopted {
    /// The newest allocation count among the sources
    pub alloc: AllocCount,
    /// Each block's newest label among the sources at that count
    pub blocks: Vec<Label>,
    /// Each snapshot as the sources at that count hold it, one for each boundary, every block the
    /// newest label at or below the boundary
    pub copies: BTreeMap<SnapshotIx, Vec<Label>>,
    /// Every snapshot boundary the row or a source names
    pub boundaries: BTreeMap<SnapshotIx, Label>,
}

impl Adopted {
    /// Whether a source lacks any of it: its count, a block, or a snapshot as the source reads it,
    /// its copy or else its live blocks
    ///
    /// # Arguments
    ///
    /// * `listing` - The source's listing
    pub fn lacked_by(&self, listing: &Listing) -> bool {
        // a count or a block it does not hold
        if listing.alloc != self.alloc || listing.blocks != self.blocks {
            return true;
        }
        // or a snapshot it would answer otherwise
        self.copies
            .iter()
            .any(|(snapshot, copy)| listing.copies.get(snapshot).unwrap_or(&listing.blocks) != copy)
    }
}

/// What a stripe's current positions agree it holds: its newest allocation count, each block's
/// newest label at that count, and every snapshot as they hold it, one for each boundary the row or a
/// source names, each block the newest at or below the boundary
///
/// A source's snapshot is its copy, or its live blocks at or below the boundary where no write crossed
/// it there, so a snapshot no source has a copy of yet, and one taken since the row was read, are
/// carried too, for a target to lay over its own copy (`x23-rebuild-keeps-stale-copies`).
///
/// # Arguments
///
/// * `listings` - The sources' listings
/// * `row` - The volume row, for the snapshots' boundaries
pub(crate) fn adopt(listings: &[&Listing], row: Option<&RowState>) -> Adopted {
    // the stripe's newest allocation among the sources, and only the sources at it
    let alloc = listings.iter().map(|l| l.alloc).max().unwrap_or_default();
    let at_alloc: Vec<&&Listing> = listings.iter().filter(|l| l.alloc == alloc).collect();
    let width = at_alloc.first().map(|l| l.blocks.len()).unwrap_or_default();
    // every block's newest label
    let blocks: Vec<Label> = (0..width)
        .map(|index| at_alloc.iter().map(|l| l.blocks[index]).max().unwrap_or_default())
        .collect();
    // every boundary the row names, and every one a source knows, a snapshot taken since the row was
    // read among them
    let mut boundaries: BTreeMap<SnapshotIx, Label> = row
        .map(|row| row.snapshots.iter().map(|snap| (snap.id, snap.boundary)).collect())
        .unwrap_or_default();
    for listing in listings {
        for (snapshot, boundary) in &listing.boundaries {
            boundaries.entry(*snapshot).or_insert(*boundary);
        }
    }
    // and every snapshot, each block the newest at or below its boundary
    let mut copies = BTreeMap::new();
    for (snapshot, boundary) in &boundaries {
        let copy: Vec<Label> = (0..width)
            .map(|index| {
                at_alloc
                    .iter()
                    .filter_map(|l| match l.copies.get(snapshot) {
                        Some(copy) => Some(copy[index]),
                        // a source no write crossed the boundary at holds the snapshot live
                        None => Some(l.blocks[index]).filter(|label| label <= boundary),
                    })
                    .max()
                    .unwrap_or(Label::ABSENT)
            })
            .collect();
        copies.insert(*snapshot, copy);
    }
    Adopted { alloc, blocks, copies, boundaries }
}

/// What a driver was asked to do
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Task {
    /// Rebuild a marked position
    Rebuild {
        /// The position
        pos: Pos,
    },
    /// Move a position to another slice
    Move {
        /// The position
        pos: Pos,
        /// The arrival
        to: SliceId,
    },
}

/// Where a driver is in its task
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DriverPhase {
    /// Reading the group and every volume's row
    Reading,
    /// A move's, a rebuild's or a recovery's begin proposed
    Beginning,
    /// The epoch a move's, a rebuild's or a recovery's begin moved to being installed at every holder
    /// before the listing
    InstallingBegin,
    /// Listing every stripe from the sources
    Listing,
    /// Copying to the targets
    Copying,
    /// A rebuild's or recovery's commit proposed, or a move's switch
    Committing,
    /// A move's abort proposed
    Aborting,
    /// The epoch after a move's switch or abort being installed, before it answers
    InstallingEnd(Outcome),
}

/// A placement group leader's task
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Driver {
    /// Its identity, and its operation's
    pub op: OpId,
    /// The placement group
    pub pg: PgIx,
    /// What it does
    pub task: Task,
    /// Where it is
    pub phase: DriverPhase,
    /// The group's state it read, then the one its last commit left
    pub state: Option<PgState>,
    /// Every volume's row it read
    pub rows: BTreeMap<VolumeIx, RowState>,
    /// Whether it recovers every position of a write-back group that restarted whole
    pub recover: bool,
    /// The slices it lists from
    pub sources: BTreeSet<SliceId>,
    /// The sources that answered as restarted, which a rebuild does not adopt from
    pub excluded: BTreeSet<SliceId>,
    /// The slices it copies to
    pub targets: BTreeSet<SliceId>,
    /// Every listing answered, by stripe and source
    pub listings: BTreeMap<StripeRef, BTreeMap<SliceId, Listing>>,
    /// The copies not yet laid, by stripe and target
    pub copies_out: BTreeSet<(StripeRef, SliceId)>,
    /// The writer number each volume's copies carry, which a rebuild's or recovery's commit names
    pub writers: BTreeMap<VolumeIx, WriterNo>,
    /// The installs not yet answered
    pub installs_out: BTreeSet<SliceId>,
    /// The epoch it is installing
    pub installing: Epoch,
    /// Requests with no answer yet, which a resend sends again
    pub outstanding: Vec<(Endpoint, Body)>,
}

impl Driver {
    /// Its endpoint
    pub fn endpoint(&self) -> Endpoint {
        Endpoint::Driver(self.op)
    }

    /// Whether a move could be given up now: begun and not yet switching
    pub fn abortable(&self) -> bool {
        matches!(self.task, Task::Move { .. })
            && matches!(
                self.phase,
                DriverPhase::InstallingBegin | DriverPhase::Listing | DriverPhase::Copying
            )
    }
}

/// A read-only attachment reading one block of a complete snapshot
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapReader {
    /// Its operation
    pub op: OpId,
    /// The volume
    pub volume: VolumeIx,
    /// The snapshot
    pub snapshot: SnapshotIx,
    /// The stripe
    pub stripe: StripeIx,
    /// The block
    pub block: BlockIx,
    /// The position it tries first
    pub hint: Pos,
    /// The row it read
    pub row: Option<RowState>,
    /// The placement group's state it read
    pub view: Option<PgState>,
    /// The positions that refused it
    pub tried: BTreeSet<Pos>,
    /// The position and slice it is out at
    pub at: Option<(Pos, SliceId)>,
    /// Requests with no answer yet, which a resend sends again
    pub outstanding: Vec<(Endpoint, Body)>,
}

impl VolumeWorld {
    /// A driver sends a request, keeping it for a resend until it is answered
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    /// * `to` - Where to
    /// * `body` - The request
    fn driver_ask(&mut self, driver: &mut Driver, to: Endpoint, body: Body) {
        self.send(driver.endpoint(), to, body.clone());
        if !driver.outstanding.iter().any(|(t, b)| *t == to && *b == body) {
            driver.outstanding.push((to, body));
        }
    }

    /// Answer a driver's operation and retire it
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    /// * `outcome` - What it is told
    fn driver_done(&mut self, driver: Driver, outcome: Outcome) {
        self.history.complete(driver.op, outcome, self.step);
        // a retired driver takes no message: dropping it is enough
        drop(driver);
    }

    /// A placement group's leader starts rebuilding a marked position
    ///
    /// # Arguments
    ///
    /// * `op` - The driver's identity
    /// * `pg` - The placement group
    /// * `pos` - The position
    pub(crate) fn invoke_rebuild(&mut self, op: OpId, pg: PgIx, pos: Pos) -> bool {
        if !self.layout().pg_ids().contains(&pg) || usize::from(pos.0) >= WIDTH {
            return false;
        }
        self.start_driver(op, pg, Task::Rebuild { pos }, OpKind::Rebuild { pg, pos })
    }

    /// A placement group's leader starts moving a position
    ///
    /// # Arguments
    ///
    /// * `op` - The driver's identity
    /// * `pg` - The placement group
    /// * `pos` - The position
    /// * `to` - The arrival
    pub(crate) fn invoke_move(&mut self, op: OpId, pg: PgIx, pos: Pos, to: SliceId) -> bool {
        let layout = self.layout();
        if !layout.pg_ids().contains(&pg) || usize::from(pos.0) >= WIDTH || !layout.slices().contains(&to) {
            return false;
        }
        self.start_driver(op, pg, Task::Move { pos, to }, OpKind::Move { pg, pos, to })
    }

    /// Start a driver: it reads its group and every volume's row first
    ///
    /// # Arguments
    ///
    /// * `op` - The driver's identity
    /// * `pg` - The placement group
    /// * `task` - What it does
    /// * `kind` - Its operation, as the history records it
    fn start_driver(&mut self, op: OpId, pg: PgIx, task: Task, kind: OpKind) -> bool {
        if self.drivers.contains_key(&op) || !self.history.invoke(op, kind, self.step) {
            return false;
        }
        let mut driver = Driver {
            op,
            pg,
            task,
            phase: DriverPhase::Reading,
            state: None,
            rows: BTreeMap::new(),
            recover: false,
            sources: BTreeSet::new(),
            excluded: BTreeSet::new(),
            targets: BTreeSet::new(),
            listings: BTreeMap::new(),
            copies_out: BTreeSet::new(),
            writers: BTreeMap::new(),
            installs_out: BTreeSet::new(),
            installing: Epoch(0),
            outstanding: Vec::new(),
        };
        let group = self.layout().group_of(pg);
        self.driver_ask(&mut driver, Endpoint::Group(group), Body::GroupRead);
        for volume in self.layout().volume_ids() {
            self.driver_ask(&mut driver, Endpoint::Row(volume), Body::RowRead);
        }
        self.drivers.insert(op, driver);
        true
    }

    /// A move's driver gives the move up
    ///
    /// # Arguments
    ///
    /// * `op` - The driver
    pub(crate) fn abort_move(&mut self, op: OpId) -> bool {
        let Some(mut driver) = self.drivers.remove(&op) else {
            return false;
        };
        if !driver.abortable() {
            self.drivers.insert(op, driver);
            return false;
        }
        let Task::Move { pos, to } = driver.task else {
            unreachable!("only a move is abortable");
        };
        let epoch = driver.state.as_ref().expect("a begun move read its group").epoch;
        // whatever it was waiting on no longer matters
        driver.outstanding.clear();
        driver.phase = DriverPhase::Aborting;
        let cmd = GroupCommand::MoveAbort { pg: driver.pg, pos, to, epoch };
        let group = self.layout().group_of(driver.pg);
        self.driver_ask(&mut driver, Endpoint::Group(group), Body::GroupPropose(cmd));
        self.drivers.insert(op, driver);
        true
    }

    /// A message reaches a driver
    ///
    /// # Arguments
    ///
    /// * `op` - The driver
    /// * `msg` - The message
    pub(crate) fn driver_receive(&mut self, op: OpId, msg: &Message) {
        let Some(mut driver) = self.drivers.remove(&op) else {
            return;
        };
        // whatever answers a request it kept for a resend settles that request
        driver
            .outstanding
            .retain(|(to, request)| !answers(*to, request, msg.from, &msg.body));
        let keep = match &msg.body {
            Body::GroupAnswer { state, .. } if driver.phase == DriverPhase::Reading => {
                driver.state = Some(state.pg(driver.pg).clone());
                self.driver_plan(&mut driver)
            }
            Body::RowAnswer { volume, state } if driver.phase == DriverPhase::Reading => {
                driver.rows.insert(*volume, state.clone());
                self.driver_plan(&mut driver)
            }
            Body::GroupDecided { cmd, committed, state, .. } => {
                self.driver_decided(&mut driver, cmd, *committed, state)
            }
            Body::Installed { pg, epoch } => {
                if *pg == driver.pg && *epoch == driver.installing {
                    if let Endpoint::Slice(slice) = msg.from {
                        driver.installs_out.remove(&slice);
                    }
                }
                self.driver_installed(&mut driver)
            }
            Body::Listed { volume, stripe, result: ListResult::Listing(listing) } => {
                if let Endpoint::Slice(slice) = msg.from {
                    self.driver_listed(&mut driver, slice, StripeRef::new(*volume, *stripe), listing)
                } else {
                    true
                }
            }
            Body::Copied { volume, stripe } => {
                if let Endpoint::Slice(slice) = msg.from {
                    if driver.phase == DriverPhase::Copying
                        && driver.copies_out.remove(&(StripeRef::new(*volume, *stripe), slice))
                        && driver.copies_out.is_empty()
                    {
                        self.driver_commit(&mut driver);
                    }
                }
                true
            }
            _ => true,
        };
        if keep {
            self.drivers.insert(op, driver);
        }
    }

    /// Once the group and every row are read, decide what the driver does; false once it is done
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    fn driver_plan(&mut self, driver: &mut Driver) -> bool {
        let volumes = self.layout().volume_ids();
        let Some(state) = driver.state.clone() else {
            return true;
        };
        if !volumes.iter().all(|volume| driver.rows.contains_key(volume)) {
            return true;
        }
        // neither a rebuild nor a second move runs beside a move
        if state.moving.is_some() {
            self.driver_done(driver.clone(), Outcome::Declined(Declined::Moved));
            return false;
        }
        match driver.task {
            Task::Rebuild { pos } => {
                if state.current(pos) {
                    // nothing to rebuild
                    self.driver_done(driver.clone(), Outcome::Declined(Declined::NotRebuilt));
                    return false;
                }
                let restarted: Vec<Pos> =
                    state.pos_ids().into_iter().filter(|p| state.marks.get(p).is_some_and(|m| m.restarted)).collect();
                let none_current = state.pos_ids().iter().all(|p| !state.current(*p));
                if none_current && !restarted.is_empty() {
                    // a write-back group left nothing current by restarts is recovered from every
                    // position current at the last completed flush: those marked for a restart, and
                    // any marked missed only past the newest flush their marks name; a position marked
                    // before that flush takes no part (W17)
                    let mut flushed: BTreeMap<VolumeIx, Label> = BTreeMap::new();
                    for pos in &restarted {
                        for (volume, label) in &state.marks[pos].since {
                            let newest = flushed.entry(*volume).or_default();
                            *newest = (*newest).max(*label);
                        }
                    }
                    let takes_part = |pos: &Pos| match state.marks.get(pos) {
                        Some(mark) if !mark.restarted => mark
                            .since
                            .iter()
                            .all(|(volume, label)| *label > flushed.get(volume).copied().unwrap_or_default()),
                        _ => true,
                    };
                    driver.recover = true;
                    driver.sources = state
                        .pos_ids()
                        .into_iter()
                        .filter(|pos| takes_part(pos))
                        .map(|pos| state.positions[usize::from(pos.0)])
                        .collect();
                    driver.targets = restarted.iter().map(|pos| state.positions[usize::from(pos.0)]).collect();
                } else {
                    driver.sources = state
                        .pos_ids()
                        .into_iter()
                        .filter(|p| state.current(*p))
                        .map(|p| state.positions[usize::from(p.0)])
                        .collect();
                    driver.targets = BTreeSet::from([state.positions[usize::from(pos.0)]]);
                }
                if driver.sources.is_empty() {
                    self.driver_done(driver.clone(), Outcome::Declined(Declined::NotRebuilt));
                    return false;
                }
                // a rebuild begins first: the epoch moves and the position is waited on before any
                // source is read; a recovery begins alike, since a writer whose view kept a restart
                // mark it lifts may still acknowledge on the positions it holds current, every one of
                // them marked, which only a moved epoch installed at each refuses
                driver.phase = DriverPhase::Beginning;
                let cmd = if driver.recover {
                    GroupCommand::RecoverBegin {
                        pg: driver.pg,
                        positions: restarted.iter().map(|p| (*p, state.versions[usize::from(p.0)])).collect(),
                        epoch: state.epoch,
                    }
                } else {
                    GroupCommand::RebuildBegin {
                        pg: driver.pg,
                        pos,
                        version: state.versions[usize::from(pos.0)],
                        epoch: state.epoch,
                    }
                };
                let group = self.layout().group_of(driver.pg);
                self.driver_ask(driver, Endpoint::Group(group), Body::GroupPropose(cmd));
                true
            }
            Task::Move { pos, to } => {
                // the arrival is a slice the group may move to
                if !self.layout().move_targets(&state.positions, pos).contains(&to) {
                    self.driver_done(driver.clone(), Outcome::Declined(Declined::Moved));
                    return false;
                }
                driver.phase = DriverPhase::Beginning;
                let cmd = GroupCommand::MoveBegin { pg: driver.pg, pos, to, epoch: state.epoch };
                let group = self.layout().group_of(driver.pg);
                self.driver_ask(driver, Endpoint::Group(group), Body::GroupPropose(cmd));
                true
            }
        }
    }

    /// List every stripe of the driver's group, every volume's, from every source
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    fn driver_list(&mut self, driver: &mut Driver) {
        driver.phase = DriverPhase::Listing;
        driver.listings.clear();
        driver.excluded.clear();
        for stripe in self.layout().stripes_of(driver.pg) {
            for slice in driver.sources.clone() {
                let body = Body::List { volume: stripe.volume, stripe: stripe.stripe, pg: driver.pg, writer: None };
                self.driver_ask(driver, Endpoint::Slice(slice), body);
            }
        }
    }

    /// A source answers a driver's listing; once every one is in, the driver copies
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    /// * `slice` - The source
    /// * `stripe` - The stripe
    /// * `listing` - What it holds
    fn driver_listed(&mut self, driver: &mut Driver, slice: SliceId, stripe: StripeRef, listing: &Listing) -> bool {
        if driver.phase != DriverPhase::Listing || !driver.sources.contains(&slice) {
            return true;
        }
        // a rebuild adopts nothing from a write-back source that restarted and is not marked yet,
        // and marks it from the last flush it synced, as whoever hears it does
        if let (Some(flushed), false) = (listing.restarted, driver.recover) {
            if driver.excluded.insert(slice) {
                let state = driver.state.clone().expect("a listing follows the group's read");
                if let (Some(pos), Some(row)) = (state.pos_of(slice), driver.rows.get(&stripe.volume)) {
                    let cmd = GroupCommand::Mark {
                        volume: stripe.volume,
                        writer: row.writer,
                        pg: driver.pg,
                        pos,
                        since: flushed,
                        epoch: state.epoch,
                        restarted: true,
                        // a restart's mark relies on no other position: a group whose every
                        // position restarted is recovered from its last flush
                        relies: Vec::new(),
                    };
                    let group = self.layout().group_of(driver.pg);
                    self.driver_ask(driver, Endpoint::Group(group), Body::GroupPropose(cmd));
                }
            }
        }
        driver.listings.entry(stripe).or_default().insert(slice, listing.clone());
        let stripes = self.layout().stripes_of(driver.pg);
        let complete = stripes.iter().all(|stripe| {
            driver
                .sources
                .iter()
                .all(|source| driver.listings.get(stripe).is_some_and(|l| l.contains_key(source)))
        });
        if !complete {
            return true;
        }
        let usable: BTreeSet<SliceId> = driver.sources.difference(&driver.excluded).copied().collect();
        if usable.is_empty() {
            self.driver_fail(driver.clone());
            return false;
        }
        // every target is sent what the sources agree on, one that holds it already too, since the
        // copy raises the target's bar to the row's writer number, which the commit names
        driver.phase = DriverPhase::Copying;
        driver.copies_out.clear();
        driver.writers.clear();
        for stripe in stripes {
            let listings: Vec<&Listing> = usable.iter().map(|s| &driver.listings[&stripe][s]).collect();
            let row = driver.rows.get(&stripe.volume);
            let adopted = adopt(&listings, row);
            let current = row.map(|row| row.writer).unwrap_or_default();
            driver.writers.insert(stripe.volume, current);
            for target in driver.targets.clone() {
                let body = Body::Copy {
                    volume: stripe.volume,
                    stripe: stripe.stripe,
                    alloc: adopted.alloc,
                    current,
                    blocks: adopted.blocks.clone(),
                    copies: adopted.copies.clone(),
                    boundaries: adopted.boundaries.clone(),
                };
                self.driver_ask(driver, Endpoint::Slice(target), body);
                driver.copies_out.insert((stripe, target));
            }
        }
        if driver.copies_out.is_empty() {
            self.driver_commit(driver);
        }
        true
    }

    /// A driver found nothing to copy from: a rebuild is declined, a move given up
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    fn driver_fail(&mut self, mut driver: Driver) {
        match driver.task {
            Task::Rebuild { .. } => {
                self.coverage.rebuilds_refused += 1;
                self.driver_done(driver, Outcome::Declined(Declined::NotRebuilt));
            }
            Task::Move { pos, to } => {
                let epoch = driver.state.as_ref().expect("a begun move read its group").epoch;
                driver.outstanding.clear();
                driver.phase = DriverPhase::Aborting;
                let cmd = GroupCommand::MoveAbort { pg: driver.pg, pos, to, epoch };
                let group = self.layout().group_of(driver.pg);
                self.driver_ask(&mut driver, Endpoint::Group(group), Body::GroupPropose(cmd));
                self.drivers.insert(driver.op, driver);
            }
        }
    }

    /// Every copy is laid: a rebuild commits on the mark version it read and the writer numbers its
    /// copies carried, a move switches
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    fn driver_commit(&mut self, driver: &mut Driver) {
        let state = driver.state.clone().expect("a driver commits what it read");
        let cmd = match driver.task {
            Task::Rebuild { .. } if driver.recover => GroupCommand::RecoverAll {
                pg: driver.pg,
                // the recovery lifts the restart marks; a position marked missed stays to be rebuilt
                positions: state
                    .pos_ids()
                    .into_iter()
                    .filter(|p| state.marks.get(p).is_some_and(|m| m.restarted))
                    .map(|p| (p, state.versions[usize::from(p.0)]))
                    .collect(),
                epoch: state.epoch,
                writers: driver.writers.clone(),
            },
            Task::Rebuild { pos } => GroupCommand::RebuildCommit {
                pg: driver.pg,
                pos,
                version: state.versions[usize::from(pos.0)],
                epoch: state.epoch,
                writers: driver.writers.clone(),
            },
            Task::Move { pos, to } => GroupCommand::MoveSwitch { pg: driver.pg, pos, to, epoch: state.epoch },
        };
        driver.phase = DriverPhase::Committing;
        let group = self.layout().group_of(driver.pg);
        self.driver_ask(driver, Endpoint::Group(group), Body::GroupPropose(cmd));
    }

    /// Install an epoch at every slice of a group's state, each in its part
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    /// * `state` - The state whose epoch it installs
    /// * `parts` - Each slice's part, beyond `Current` for every position's slice
    /// * `bars` - Each volume's bar in the group, carried to an arrival alone
    fn driver_install(
        &mut self,
        driver: &mut Driver,
        state: &PgState,
        parts: &[(SliceId, Role)],
        bars: &BTreeMap<VolumeIx, WriterNo>,
    ) {
        let mut roles: BTreeMap<SliceId, Role> = state.positions.iter().map(|s| (*s, Role::Current)).collect();
        for (slice, role) in parts {
            roles.insert(*slice, *role);
        }
        driver.installing = state.epoch;
        driver.installs_out = roles.keys().copied().collect();
        for (slice, role) in roles {
            // only an arrival is carried the group's bars, since no first touch before its move listed it
            let bars = if role == Role::Arriving { bars.clone() } else { BTreeMap::new() };
            let body = Body::Install { pg: driver.pg, epoch: state.epoch, role, bars };
            self.driver_ask(driver, Endpoint::Slice(slice), body);
        }
    }

    /// What the stripe table's group decided for a driver; false once it is done
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    /// * `cmd` - The command
    /// * `committed` - Whether it committed
    /// * `group` - The tablet group after it: the placement group and every volume's bar
    fn driver_decided(&mut self, driver: &mut Driver, cmd: &GroupCommand, committed: bool, group: &GroupState) -> bool {
        // the placement group as the decision left it
        let state = group.pg(driver.pg);
        match (cmd, &driver.phase) {
            (GroupCommand::Mark { pos, .. }, _) => {
                // the driver that committed a restart's mark tells the marked slices
                if committed {
                    for slice in state.slices(*pos) {
                        self.send(driver.endpoint(), Endpoint::Slice(slice), Body::TellMark { pg: driver.pg });
                    }
                }
                true
            }
            (GroupCommand::RebuildBegin { .. } | GroupCommand::RecoverBegin { .. }, DriverPhase::Beginning) => {
                if !committed {
                    self.coverage.rebuilds_refused += 1;
                    self.driver_done(driver.clone(), Outcome::Declined(Declined::NotRebuilt));
                    return false;
                }
                // the new epoch at every position's slice before any source is read, as a move's, for
                // a rebuild and a recovery alike: a writer still at the old one is refused by every
                // source from here, the listing
                // carries every write a source took before, and a position marked now that a
                // recovery brings current later holds the group's epoch too
                driver.state = Some(state.clone());
                driver.phase = DriverPhase::InstallingBegin;
                self.driver_install(driver, state, &[], &BTreeMap::new());
                true
            }
            (GroupCommand::MoveBegin { pos, to, .. }, DriverPhase::Beginning) => {
                if !committed {
                    self.driver_done(driver.clone(), Outcome::Declined(Declined::Moved));
                    return false;
                }
                // the new epoch at every holder before the copy, the arrival among them, which is
                // carried every bar the begin left, as no first touch before it listed the arrival
                let old = state.positions[usize::from(pos.0)];
                driver.state = Some(state.clone());
                driver.phase = DriverPhase::InstallingBegin;
                self.driver_install(driver, state, &[(old, Role::Moving), (*to, Role::Arriving)], &group.bars);
                true
            }
            (GroupCommand::MoveSwitch { pos, .. }, DriverPhase::Committing) => {
                if !committed {
                    self.driver_done(driver.clone(), Outcome::Declined(Declined::Moved));
                    return false;
                }
                // the old slice has left; the epoch after the switch is installed before the answer
                let old = driver.state.as_ref().expect("a move read its group").positions[usize::from(pos.0)];
                driver.state = Some(state.clone());
                driver.phase = DriverPhase::InstallingEnd(Outcome::Done);
                self.driver_install(driver, state, &[(old, Role::Left)], &BTreeMap::new());
                true
            }
            (GroupCommand::MoveAbort { to, .. }, DriverPhase::Aborting) => {
                if !committed {
                    self.driver_done(driver.clone(), Outcome::Declined(Declined::Moved));
                    return false;
                }
                driver.state = Some(state.clone());
                driver.phase = DriverPhase::InstallingEnd(Outcome::Declined(Declined::Aborted));
                self.driver_install(driver, state, &[(*to, Role::Left)], &BTreeMap::new());
                true
            }
            (GroupCommand::RebuildCommit { .. } | GroupCommand::RecoverAll { .. }, DriverPhase::Committing) => {
                if !committed {
                    self.coverage.rebuilds_refused += 1;
                    self.driver_done(driver.clone(), Outcome::Declined(Declined::NotRebuilt));
                    return false;
                }
                // the driver tells every rebuilt slice it is current
                for slice in driver.targets.clone() {
                    self.send(driver.endpoint(), Endpoint::Slice(slice), Body::TellCurrent { pg: driver.pg });
                }
                self.driver_done(driver.clone(), Outcome::Done);
                false
            }
            _ => true,
        }
    }

    /// An install was answered: a move, a rebuild or a recovery lists once its begin is installed, and
    /// a move answers once its end is; false once it is done
    ///
    /// # Arguments
    ///
    /// * `driver` - The driver
    fn driver_installed(&mut self, driver: &mut Driver) -> bool {
        if !driver.installs_out.is_empty() {
            return true;
        }
        match driver.phase.clone() {
            DriverPhase::InstallingBegin => {
                let Task::Move { pos, to } = driver.task else {
                    // a rebuild lists from every position current at the epoch it moved to; a recovery
                    // from the positions it planned, none of them current
                    if !driver.recover {
                        let state = driver.state.clone().expect("a begun rebuild read its group");
                        driver.sources = state
                            .pos_ids()
                            .into_iter()
                            .filter(|p| state.current(*p))
                            .map(|p| state.positions[usize::from(p.0)])
                            .collect();
                    }
                    if driver.sources.is_empty() {
                        self.driver_fail(driver.clone());
                        return false;
                    }
                    self.driver_list(driver);
                    return true;
                };
                let state = driver.state.clone().expect("a begun move read its group");
                // the arrival is copied from every current position
                driver.sources = state
                    .pos_ids()
                    .into_iter()
                    .filter(|p| state.current(*p))
                    .map(|p| state.positions[usize::from(p.0)])
                    .collect();
                driver.targets = BTreeSet::from([to]);
                let _ = pos;
                if driver.sources.is_empty() {
                    self.driver_fail(driver.clone());
                    return false;
                }
                self.driver_list(driver);
                true
            }
            DriverPhase::InstallingEnd(outcome) => {
                self.driver_done(driver.clone(), outcome);
                false
            }
            _ => true,
        }
    }

    /// A driver sends again everything it has had no answer to
    ///
    /// # Arguments
    ///
    /// * `op` - The driver
    pub(crate) fn resend_driver(&mut self, op: OpId) -> bool {
        let Some(driver) = self.drivers.get(&op) else {
            return false;
        };
        if driver.outstanding.is_empty() {
            return false;
        }
        let me = driver.endpoint();
        for (to, body) in driver.outstanding.clone() {
            self.send(me, to, body);
        }
        true
    }

    /// A read-only attachment reads one block of a snapshot: it reads the row and the group first
    ///
    /// # Arguments
    ///
    /// * `op` - Its operation
    /// * `volume` - The volume
    /// * `snapshot` - The snapshot
    /// * `stripe` - The stripe
    /// * `block` - The block
    /// * `pos` - The position to try first
    pub(crate) fn invoke_snapshot_read(
        &mut self,
        op: OpId,
        volume: VolumeIx,
        snapshot: SnapshotIx,
        stripe: StripeIx,
        block: BlockIx,
        pos: Pos,
    ) -> bool {
        let layout = self.layout();
        if !layout.volume_ids().contains(&volume)
            || !layout.stripe_ids().contains(&stripe)
            || !layout.block_ids().contains(&block)
            || usize::from(pos.0) >= WIDTH
            || self.readers.contains_key(&op)
        {
            return false;
        }
        let kind = OpKind::SnapshotRead { volume, snapshot, stripe, block };
        if !self.history.invoke(op, kind, self.step) {
            return false;
        }
        let me = Endpoint::Reader(op);
        let group = layout.group_of(layout.pg_of(stripe));
        let outstanding = vec![(Endpoint::Row(volume), Body::RowRead), (Endpoint::Group(group), Body::GroupRead)];
        for (to, body) in &outstanding {
            self.send(me, *to, body.clone());
        }
        self.readers.insert(
            op,
            SnapReader {
                op,
                volume,
                snapshot,
                stripe,
                block,
                hint: pos,
                row: None,
                view: None,
                tried: BTreeSet::new(),
                at: None,
                outstanding,
            },
        );
        true
    }

    /// A message reaches a snapshot reader
    ///
    /// # Arguments
    ///
    /// * `op` - The reader
    /// * `msg` - The message
    pub(crate) fn reader_receive(&mut self, op: OpId, msg: &Message) {
        let Some(mut reader) = self.readers.remove(&op) else {
            return;
        };
        reader
            .outstanding
            .retain(|(to, request)| !answers(*to, request, msg.from, &msg.body));
        let pg = self.layout().pg_of(reader.stripe);
        let keep = match &msg.body {
            Body::RowAnswer { state, .. } if reader.row.is_none() => {
                reader.row = Some(state.clone());
                self.reader_start(&mut reader)
            }
            Body::GroupAnswer { state, .. } if reader.view.is_none() => {
                reader.view = Some(state.pg(pg).clone());
                self.reader_start(&mut reader)
            }
            Body::SnapshotAnswer { result, .. } => match (reader.at, msg.from) {
                (Some((pos, at)), Endpoint::Slice(slice)) if at == slice => match result {
                    ReadResult::Label(label) => {
                        self.coverage.snapshot_reads += 1;
                        self.history
                            .complete(op, Outcome::Read { label: *label, from: ReadFrom::Slice(slice) }, self.step);
                        false
                    }
                    ReadResult::Refused(_) => {
                        // taken to the next current position
                        reader.tried.insert(pos);
                        reader.at = None;
                        self.reader_try(&mut reader)
                    }
                },
                _ => true,
            },
            _ => true,
        };
        if keep {
            self.readers.insert(op, reader);
        }
    }

    /// Once the row and the group are read, a complete snapshot is read from a current position;
    /// false once the reader is done
    ///
    /// # Arguments
    ///
    /// * `reader` - The reader
    fn reader_start(&mut self, reader: &mut SnapReader) -> bool {
        let (Some(row), Some(_)) = (&reader.row, &reader.view) else {
            return true;
        };
        // only a complete snapshot is read
        let complete = row.snapshots.iter().any(|s| s.id == reader.snapshot && s.complete);
        if !complete {
            self.history
                .complete(reader.op, Outcome::Declined(Declined::Incomplete), self.step);
            return false;
        }
        self.reader_try(reader)
    }

    /// Send a snapshot read to the next current position not tried, or give it up; false once done
    ///
    /// # Arguments
    ///
    /// * `reader` - The reader
    fn reader_try(&mut self, reader: &mut SnapReader) -> bool {
        let view = reader.view.clone().expect("a reader tries once it has the group");
        let boundary = reader
            .row
            .as_ref()
            .and_then(|row| row.snapshots.iter().find(|s| s.id == reader.snapshot))
            .map(|s| s.boundary)
            .unwrap_or_default();
        let next = (0..WIDTH)
            .map(|offset| Pos(((usize::from(reader.hint.0) + offset) % WIDTH) as u8))
            .find(|pos| view.current(*pos) && !reader.tried.contains(pos));
        let Some(pos) = next else {
            self.history
                .complete(reader.op, Outcome::Declined(Declined::Unreadable), self.step);
            return false;
        };
        let slice = view.positions[usize::from(pos.0)];
        reader.at = Some((pos, slice));
        let body = Body::SnapshotRead {
            op: reader.op,
            volume: reader.volume,
            stripe: reader.stripe,
            pg: self.layout().pg_of(reader.stripe),
            block: reader.block,
            snapshot: reader.snapshot,
            boundary,
        };
        reader.outstanding.push((Endpoint::Slice(slice), body.clone()));
        self.send(Endpoint::Reader(reader.op), Endpoint::Slice(slice), body);
        true
    }

    /// A snapshot reader sends again everything it has had no answer to
    ///
    /// # Arguments
    ///
    /// * `op` - The reader
    pub(crate) fn resend_reader(&mut self, op: OpId) -> bool {
        let Some(reader) = self.readers.get(&op) else {
            return false;
        };
        if reader.outstanding.is_empty() {
            return false;
        }
        for (to, body) in reader.outstanding.clone() {
            self.send(Endpoint::Reader(op), to, body);
        }
        true
    }

    /// A restarted slice fetches its marks again, and asks the row again to verify a number
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    pub(crate) fn resend_slice(&mut self, slice: SliceId) -> bool {
        let up = self.nodes[&self.layout().node_of(slice)].up;
        let state = &self.slices[&slice];
        if !up || (state.fetching.is_empty() && state.verifying.is_empty()) {
            return false;
        }
        let fetches: Vec<_> = state.fetching.iter().copied().collect();
        let verifies: Vec<_> = state.verifying.iter().copied().collect();
        for group in fetches {
            self.send(Endpoint::Slice(slice), Endpoint::Group(group), Body::GroupRead);
        }
        for volume in verifies {
            self.send(Endpoint::Slice(slice), Endpoint::Row(volume), Body::RowRead);
        }
        true
    }

    /// An actor sends again every request it has had no answer to
    ///
    /// # Arguments
    ///
    /// * `who` - The actor
    pub(crate) fn resend(&mut self, who: Endpoint) -> bool {
        match who {
            Endpoint::Writer(id) => self.resend_writer(id),
            Endpoint::Driver(op) => self.resend_driver(op),
            Endpoint::Reader(op) => self.resend_reader(op),
            Endpoint::Slice(slice) => self.resend_slice(slice),
            // a replicated group answers; it asks nothing
            Endpoint::Row(_) | Endpoint::Group(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::volume::row::{Durability, Snapshot};

    /// A label of writer 7
    ///
    /// # Arguments
    ///
    /// * `write` - Its write number
    fn at(write: u32) -> Label {
        Label::new(7, write)
    }

    /// A listing at count zero of three blocks, with its snapshot copies and the boundaries it knows
    ///
    /// # Arguments
    ///
    /// * `blocks` - Every block's label
    /// * `copies` - Its snapshot copies
    /// * `boundaries` - The boundaries it knows
    fn listing(blocks: [Label; 3], copies: &[(SnapshotIx, [Label; 3])], boundaries: &[(SnapshotIx, Label)]) -> Listing {
        Listing {
            alloc: AllocCount(0),
            blocks: blocks.to_vec(),
            copies: copies.iter().map(|(snapshot, copy)| (*snapshot, copy.to_vec())).collect(),
            boundaries: boundaries.iter().copied().collect(),
            restarted: None,
        }
    }

    /// A copy is built for every boundary the row or a source names, from a source's copy, or from its
    /// live blocks at or below the boundary where it made none, the newest label winning
    /// (x23-rebuild-keeps-stale-copies)
    #[test]
    fn adopt_builds_a_copy_for_every_boundary_its_row_or_sources_name() {
        let (s0, s1) = (SnapshotIx(0), SnapshotIx(1));
        let none = Label::ABSENT;
        // the row names snapshot 0 at 7.5
        let mut row = RowState::new(Durability::WriteThrough);
        row.snapshots.push(Snapshot { id: s0, boundary: at(5), complete: true });
        // two sources no write crossed the boundary at: the snapshot is their newest live label
        let x = listing([at(4), at(2), none], &[], &[(s0, at(5))]);
        let y = listing([at(3), at(5), none], &[], &[]);
        let adopted = adopt(&[&x, &y], Some(&row));
        assert_eq!(adopted.blocks, vec![at(4), at(5), none]);
        assert_eq!(adopted.copies, BTreeMap::from([(s0, vec![at(4), at(5), none])]));
        assert_eq!(adopted.boundaries, BTreeMap::from([(s0, at(5))]));
        // a source holding every block, and so the snapshot, lacks nothing; one behind lacks it
        assert!(!adopted.lacked_by(&listing([at(4), at(5), none], &[], &[])));
        assert!(adopted.lacked_by(&y));
        // snapshot 1 at 7.6 was taken since the row was read, and write 7.7 past both reached source z
        // alone, which copied its chunk for each
        let z = listing(
            [at(7), at(5), none],
            &[(s0, [at(4), at(5), none]), (s1, [at(4), at(5), none])],
            &[(s0, at(5)), (s1, at(6))],
        );
        let adopted = adopt(&[&y, &z], Some(&row));
        assert_eq!(adopted.boundaries, BTreeMap::from([(s0, at(5)), (s1, at(6))]));
        // z's copy wins over y's older live label, and z's live 7.7, past both boundaries, counts for neither
        assert_eq!(adopted.copies[&s0], vec![at(4), at(5), none]);
        assert_eq!(adopted.copies[&s1], vec![at(4), at(5), none]);
        assert_eq!(adopted.blocks, vec![at(7), at(5), none]);
        // y, whose live chunk answers each snapshot with 7.3, lacks it, and z lacks nothing
        assert!(adopted.lacked_by(&y) && !adopted.lacked_by(&z));
        // a source holding every live block but a stale copy lacks the snapshot
        let stale = listing(
            [at(7), at(5), none],
            &[(s0, [at(1), at(5), none]), (s1, [at(4), at(5), none])],
            &[(s0, at(5)), (s1, at(6))],
        );
        assert!(adopted.lacked_by(&stale));
    }
}
