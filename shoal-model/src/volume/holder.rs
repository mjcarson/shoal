//! Nodes and slices: where lane records are journalled, applied, listed, copied and lost
//!
//! A slice keeps a lane chunk of every stripe placed on it: a label for every block, an allocation
//! count, and a copy of the chunk for each snapshot whose boundary a write crossed
//! ([W19](../../../docs/src/future-work/volumes/lane-chunks.md),
//! [W21](../../../docs/src/future-work/volumes/snapshots-and-clones.md)). A lane write is journalled
//! as a record that expects nothing and is applied later, a block laid over only by a higher label;
//! a read takes the highest label among the chunk and every record not yet applied. What is synced
//! survives a crash, and what is not is lost with it.
//!
//! A copy, a rebuild's or a first touch's, carries every snapshot boundary its sender knows and each
//! snapshot as the sources hold it. The slice learns the boundaries durably, lays each snapshot over
//! its own copy by the one rule, or over its live blocks where it made none, and lays the source's
//! live blocks at or below a boundary no source knows over the copy it keeps for it, so a slice that
//! copied a stale chunk at a write past a boundary answers the snapshot as its sources do
//! (`x23-rebuild-keeps-stale-copies`).
//!
//! Beside its chunks a slice keeps, durably, its bar for each volume, the epoch it installed for each
//! placement group, and the label of the last flush it synced; and in memory the groups it was told
//! it is marked in. A bar rises to a number the volume row vouches for, a request's or a copy's, and
//! at a move's arrival to the bars its begin's install carries, each a number the group committed, so
//! an arrival no first touch listed refuses a writer its group barred (`x23-move-below-bar`). A restarted slice fetches its marks from its groups before it serves a read, and
//! a write-back slice answers every read and listing `Restarted` until it is told it is marked
//! ([W20](../../../docs/src/future-work/volumes/placement-under-a-writer.md#reads-while-a-position-is-stale)).
//!
//! A slice never decides anything: it answers what it is asked, by the rules on its pages.

use std::collections::{BTreeMap, BTreeSet};

use crate::ids::NodeId;
use crate::volume::event::{Body, Endpoint, ListResult, Listing, ReadResult, Refusal, Role, WriteResult};
use crate::volume::history::Fact;
use crate::volume::ids::{
    AllocCount, BlockIx, Epoch, GroupIx, Label, PgIx, SliceId, SnapshotIx, StripeIx, StripeRef,
    VolumeIx, WriterNo,
};
use crate::volume::layout::{VolumeLayout, BLOCKS};

/// A node: whether it runs, and the slices it serves
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    /// The node
    pub id: NodeId,
    /// Whether it is running
    pub up: bool,
    /// The slices it serves, one a device
    pub slices: Vec<SliceId>,
}

/// A lane record in a slice's journal: blocks of one stripe under one label, expecting nothing
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// The stripe
    pub stripe: StripeRef,
    /// The allocation count it carries
    pub alloc: AllocCount,
    /// Its label
    pub label: Label,
    /// The blocks it writes
    pub blocks: Vec<BlockIx>,
    /// Whether it discards the whole stripe
    pub discard: bool,
    /// Every snapshot boundary the volume's row named when the writer sent it
    pub boundaries: BTreeMap<SnapshotIx, Label>,
    /// Whether the committer has synced it
    pub synced: bool,
}

/// A lane chunk: a label a block, an allocation count, and the snapshot copies
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// The allocation count it was written at
    pub alloc: AllocCount,
    /// Every block's label
    pub blocks: Vec<Label>,
    /// The chunk as it was at each snapshot boundary a write crossed
    pub copies: BTreeMap<SnapshotIx, Vec<Label>>,
}

impl Chunk {
    /// An empty chunk at an allocation count: every block absent
    ///
    /// # Arguments
    ///
    /// * `alloc` - The count
    pub fn empty(alloc: AllocCount) -> Self {
        Self {
            alloc,
            blocks: vec![Label::ABSENT; usize::from(BLOCKS)],
            copies: BTreeMap::new(),
        }
    }

    /// Lay a record over this chunk: a block only by a higher label, copied first for every snapshot
    /// whose boundary the record crosses and the chunk has not
    ///
    /// # Arguments
    ///
    /// * `record` - The record
    /// * `known` - Every snapshot boundary of the volume the slice knows, the record's included
    pub fn lay(&mut self, record: &Record, known: &BTreeMap<SnapshotIx, Label>) {
        // a record at a lower count was superseded by a whole discard the chunk already has
        if record.alloc < self.alloc {
            return;
        }
        // the first write past a boundary keeps the chunk as it was for the snapshot
        for (snapshot, boundary) in known {
            if record.label > *boundary && !self.copies.contains_key(snapshot) {
                self.copies.insert(*snapshot, self.blocks.clone());
            }
        }
        // a record at a higher count follows a whole discard: the old blocks are never read again
        if record.alloc > self.alloc {
            self.alloc = record.alloc;
            self.blocks = vec![Label::ABSENT; usize::from(BLOCKS)];
        }
        // a discard writes no block
        if record.discard {
            return;
        }
        for block in &record.blocks {
            let index = usize::from(block.0);
            // the live chunk takes the higher label
            if record.label > self.blocks[index] {
                self.blocks[index] = record.label;
            }
            // and a late write at or below a boundary is laid over that snapshot's copy too
            for (snapshot, copy) in self.copies.iter_mut() {
                if known.get(snapshot).is_some_and(|boundary| record.label <= *boundary)
                    && record.label > copy[index]
                {
                    copy[index] = record.label;
                }
            }
        }
    }

    /// Lay a copy over this chunk by the one rule: take the source's block unless this chunk holds
    /// it under the current writer number at or above the source's label
    /// ([W18](../../../docs/src/future-work/volumes/attach-and-takeover.md#first-touch))
    ///
    /// Each snapshot the copy names is laid over this chunk's own view of it: its copy, or its live
    /// blocks where no write crossed the boundary here, so a chunk copied stale at a write past the
    /// boundary takes the sources' newer blocks. A copy this chunk keeps for a boundary the copy does
    /// not name takes the source's live blocks at or below that boundary, since no source knows it and
    /// so no write past it reached one (`x23-rebuild-keeps-stale-copies`).
    ///
    /// # Arguments
    ///
    /// * `alloc` - The source's allocation count
    /// * `current` - The volume row's current writer number
    /// * `blocks` - The source's labels
    /// * `copies` - Each snapshot as the sources hold it, one for each boundary the copier knows
    /// * `known` - Every snapshot boundary of the volume the slice knows, the copy's included
    pub fn copy_over(
        &mut self,
        alloc: AllocCount,
        current: WriterNo,
        blocks: &[Label],
        copies: &BTreeMap<SnapshotIx, Vec<Label>>,
        known: &BTreeMap<SnapshotIx, Label>,
    ) {
        // a source behind this chunk's count copies nothing onto it
        if alloc < self.alloc {
            return;
        }
        // a source past it brings the stripe's new allocation
        if alloc > self.alloc {
            self.alloc = alloc;
            self.blocks = vec![Label::ABSENT; usize::from(BLOCKS)];
        }
        // the one rule, block by block; it may lower a superseded writer's label
        let rule = |dest: Label, source: Label| {
            if dest.writer == current && dest >= source {
                dest
            } else {
                source
            }
        };
        // every snapshot the copy names is laid over this chunk's view of it, before the live blocks
        // are: its copy, or its live blocks where no write crossed the boundary here
        for (snapshot, source) in copies {
            let mut view = self.copies.get(snapshot).cloned().unwrap_or_else(|| self.blocks.clone());
            for (index, label) in source.iter().enumerate() {
                view[index] = rule(view[index], *label);
            }
            self.copies.insert(*snapshot, view);
        }
        // a copy kept for a boundary the copy does not name takes the source's live blocks at or below it
        for (snapshot, copy) in self.copies.iter_mut() {
            if copies.contains_key(snapshot) {
                continue;
            }
            let Some(boundary) = known.get(snapshot) else {
                continue;
            };
            for (index, label) in blocks.iter().enumerate() {
                // a block past the boundary is left as it is
                if *label <= *boundary {
                    copy[index] = rule(copy[index], *label);
                }
            }
        }
        // and the live blocks, block by block
        for (index, source) in blocks.iter().enumerate() {
            self.blocks[index] = rule(self.blocks[index], *source);
        }
    }
}

/// What a slice keeps durably for a placement group: the epoch it installed and its part at it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Install {
    /// The epoch
    pub epoch: Epoch,
    /// Its part
    pub role: Role,
}

/// Something waiting for the slice's next sync
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Waiting {
    /// An answer to a write-through write
    Answer(Endpoint, Body),
    /// A FLUSH
    Flush {
        /// Who asked
        from: Endpoint,
        /// The volume
        volume: VolumeIx,
        /// The flush's label
        through: Label,
    },
}

/// What a slice did with one input: the messages it sends and the facts it leaves
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SliceOut {
    /// Each message, to whom
    pub sends: Vec<(Endpoint, Body)>,
    /// Each fact
    pub facts: Vec<Fact>,
}

/// A slice: one device's share of the pool
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slice {
    /// Its identity
    pub id: SliceId,
    /// The node serving it
    pub node: NodeId,
    /// The volumes whose writes it answers once written rather than synced
    pub write_back: BTreeSet<VolumeIx>,
    /// Each stripe's applied chunk; durable
    pub chunks: BTreeMap<StripeRef, Chunk>,
    /// The lane records not yet applied, in arrival order; the synced ones survive a crash
    pub journal: Vec<Record>,
    /// Each volume's bar: the highest writer number admitted; durable
    pub bars: BTreeMap<VolumeIx, WriterNo>,
    /// Each placement group's installed epoch; durable
    pub installs: BTreeMap<PgIx, Install>,
    /// Each volume's snapshot boundaries learned from applied records; durable
    pub boundaries: BTreeMap<VolumeIx, BTreeMap<SnapshotIx, Label>>,
    /// Each volume's label of the last flush synced; durable
    pub flushed: BTreeMap<VolumeIx, Label>,
    /// The groups it was told it is marked in
    pub told: BTreeSet<PgIx>,
    /// The tablet groups whose marks it has not fetched since it restarted
    pub fetching: BTreeSet<GroupIx>,
    /// Each write-back volume's flushed label when it restarted, until told marked
    pub restarting: BTreeMap<VolumeIx, Label>,
    /// The groups it holds a position of that are not yet marked for its restart
    pub restart_pgs: BTreeSet<PgIx>,
    /// What waits for the next sync
    pub waiting: Vec<Waiting>,
    /// Requests from a writer above its bar, waiting for the row to vouch for its number
    pub deferred: Vec<(VolumeIx, Endpoint, Body)>,
    /// The volumes whose row it is reading to verify a number
    pub verifying: BTreeSet<VolumeIx>,
}

/// Whether a request is admitted past a slice's bar
enum Admit {
    /// It is
    Pass,
    /// It is refused, or deferred until the row vouches for its number
    Stop,
}

impl Slice {
    /// A slice, holding the positions it was given at bootstrap
    ///
    /// # Arguments
    ///
    /// * `id` - Its identity
    /// * `node` - The node serving it
    /// * `write_back` - The volumes whose writes are answered once written
    /// * `pgs` - The placement groups it holds a position of at epoch zero
    pub fn new(id: SliceId, node: NodeId, write_back: BTreeSet<VolumeIx>, pgs: Vec<PgIx>) -> Self {
        // every first position holds epoch zero, installed at bootstrap
        let installs = pgs
            .into_iter()
            .map(|pg| (pg, Install { epoch: Epoch(0), role: Role::Current }))
            .collect();
        Self {
            id,
            node,
            write_back,
            chunks: BTreeMap::new(),
            journal: Vec::new(),
            bars: BTreeMap::new(),
            installs,
            boundaries: BTreeMap::new(),
            flushed: BTreeMap::new(),
            told: BTreeSet::new(),
            fetching: BTreeSet::new(),
            restarting: BTreeMap::new(),
            restart_pgs: BTreeSet::new(),
            waiting: Vec::new(),
            deferred: Vec::new(),
            verifying: BTreeSet::new(),
        }
    }

    /// A volume's bar here, zero for one never admitted
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    pub fn bar(&self, volume: VolumeIx) -> WriterNo {
        self.bars.get(&volume).copied().unwrap_or_default()
    }

    /// A stripe's chunk as a read sees it: the applied chunk with every record not yet applied laid
    /// over it, in arrival order
    ///
    /// # Arguments
    ///
    /// * `stripe` - The stripe
    pub fn effective(&self, stripe: StripeRef) -> Chunk {
        self.laid(stripe, false)
    }

    /// A stripe's chunk as a crash would leave it: the applied chunk with only the synced records not
    /// yet applied laid over it, in arrival order
    ///
    /// # Arguments
    ///
    /// * `stripe` - The stripe
    pub fn durable(&self, stripe: StripeRef) -> Chunk {
        self.laid(stripe, true)
    }

    /// A stripe's applied chunk with the records not yet applied laid over it, in arrival order
    ///
    /// # Arguments
    ///
    /// * `stripe` - The stripe
    /// * `synced_only` - Whether to lay only the records the committer has synced
    fn laid(&self, stripe: StripeRef, synced_only: bool) -> Chunk {
        let mut chunk = self
            .chunks
            .get(&stripe)
            .cloned()
            .unwrap_or_else(|| Chunk::empty(AllocCount(0)));
        // every boundary those records teach; a record past a boundary carries it, so knowing them
        // all before the first lays each record as learning them in arrival order would
        let known = self.known_from(stripe.volume, synced_only);
        for record in &self.journal {
            // a crash keeps only what was synced
            if synced_only && !record.synced {
                continue;
            }
            if record.stripe == stripe {
                chunk.lay(record, &known);
            }
        }
        chunk
    }

    /// Every snapshot boundary of a volume this slice knows: those learned durably, and every one a
    /// record of the volume not yet applied carries, whatever stripe it writes
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    pub fn known(&self, volume: VolumeIx) -> BTreeMap<SnapshotIx, Label> {
        self.known_from(volume, false)
    }

    /// Every snapshot boundary of a volume this slice knows from its durable ones and the records not
    /// yet applied
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `synced_only` - Whether to take only the records the committer has synced
    fn known_from(&self, volume: VolumeIx, synced_only: bool) -> BTreeMap<SnapshotIx, Label> {
        // what it learned durably
        let mut known = self.boundaries.get(&volume).cloned().unwrap_or_default();
        for record in &self.journal {
            // a crash keeps only what was synced, and another volume's records teach nothing here
            if record.stripe.volume != volume || (synced_only && !record.synced) {
                continue;
            }
            // every record of the volume teaches its boundaries, whatever stripe it writes
            for (snapshot, boundary) in &record.boundaries {
                known.entry(*snapshot).or_insert(*boundary);
            }
        }
        known
    }

    /// Whether this slice has records or answers its committer has not synced
    pub fn unsynced(&self) -> bool {
        self.journal.iter().any(|record| !record.synced) || !self.waiting.is_empty()
    }

    /// Whether this slice has synced records not yet applied
    pub fn unapplied(&self) -> bool {
        self.journal.iter().any(|record| record.synced)
    }

    /// Whether a read of a volume's stripe in a group waits on this slice's restart
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `pg` - The placement group
    fn restart_pending(&self, volume: VolumeIx, pg: PgIx) -> Option<Label> {
        // until its marks are fetched a restarted slice cannot tell which groups need a mark
        let pending = !self.fetching.is_empty() || self.restart_pgs.contains(&pg);
        self.restarting.get(&volume).copied().filter(|_| pending)
    }

    /// The refusal a request from a writer gets when it is not admitted, as an answer of its kind
    ///
    /// # Arguments
    ///
    /// * `body` - The request
    /// * `refusal` - Why
    fn refuse(body: &Body, refusal: Refusal) -> Option<Body> {
        match body {
            Body::LaneWrite { volume, stripe, label, .. } => Some(Body::LaneAnswer {
                volume: *volume,
                stripe: *stripe,
                label: *label,
                result: WriteResult::Refused(refusal),
            }),
            Body::LaneRead { op, .. } => Some(Body::ReadAnswer {
                op: *op,
                result: ReadResult::Refused(refusal),
            }),
            Body::List { volume, stripe, .. } => Some(Body::Listed {
                volume: *volume,
                stripe: *stripe,
                result: ListResult::Refused(refusal),
            }),
            _ => None,
        }
    }

    /// Hold a writer's request to this slice's bar for its volume
    ///
    /// A lower writer is refused `Barred`; a higher one waits while the slice reads the volume row,
    /// since a slice raises its bar only to a number the row has committed
    /// ([W18](../../../docs/src/future-work/volumes/attach-and-takeover.md#the-three-bars)).
    ///
    /// # Arguments
    ///
    /// * `from` - Who asks
    /// * `body` - The request
    /// * `volume` - Its volume
    /// * `writer` - The writer number it carries
    /// * `out` - Where the slice's answers go
    fn admit(
        &mut self,
        from: Endpoint,
        body: &Body,
        volume: VolumeIx,
        writer: WriterNo,
        out: &mut SliceOut,
    ) -> Admit {
        let bar = self.bar(volume);
        if writer < bar {
            // a superseded writer is refused by name
            if let Some(answer) = Self::refuse(body, Refusal::Barred) {
                out.sends.push((from, answer));
            }
            if let Body::LaneWrite { stripe, label, .. } = body {
                out.facts.push(Fact::WriteRefused {
                    slice: self.id,
                    stripe: StripeRef::new(volume, *stripe),
                    label: *label,
                    refusal: Refusal::Barred,
                });
            }
            return Admit::Stop;
        }
        if writer > bar {
            // a higher number is verified once against the row before anything is admitted under it
            self.deferred.push((volume, from, body.clone()));
            if self.verifying.insert(volume) {
                out.sends.push((Endpoint::Row(volume), Body::RowRead));
            }
            return Admit::Stop;
        }
        Admit::Pass
    }

    /// Answer one message
    ///
    /// # Arguments
    ///
    /// * `from` - Who sent it
    /// * `body` - What it says
    /// * `out` - Where the slice's answers and facts go
    pub fn receive(&mut self, from: Endpoint, body: &Body, out: &mut SliceOut) {
        match body {
            Body::LaneWrite {
                volume,
                stripe,
                pg,
                alloc,
                label,
                blocks,
                discard,
                epoch,
                boundaries,
            } => {
                if let Admit::Stop = self.admit(from, body, *volume, label.writer, out) {
                    return;
                }
                let target = StripeRef::new(*volume, *stripe);
                // a lane write is refused at any epoch but the one installed, and by a left slice
                let install = self.installs.get(pg).copied();
                let placed = install.is_some_and(|i| i.epoch == *epoch && i.role != Role::Left);
                if !placed {
                    let refusal = Refusal::Placement { installed: install.map(|i| i.epoch) };
                    out.sends.push((from, Self::refuse(body, refusal).expect("a write's refusal")));
                    out.facts.push(Fact::WriteRefused { slice: self.id, stripe: target, label: *label, refusal });
                    return;
                }
                // a write at a count below the stripe's was superseded by a later whole discard
                if *alloc < self.effective(target).alloc {
                    out.facts.push(Fact::Superseded {
                        slice: self.id,
                        stripe: target,
                        label: *label,
                        alloc: *alloc,
                    });
                    out.sends.push((
                        from,
                        Body::LaneAnswer {
                            volume: *volume,
                            stripe: *stripe,
                            label: *label,
                            result: WriteResult::Superseded,
                        },
                    ));
                    return;
                }
                // journal it: a record of new values, merged by label when applied
                self.journal.push(Record {
                    stripe: target,
                    alloc: *alloc,
                    label: *label,
                    blocks: blocks.clone(),
                    discard: *discard,
                    boundaries: boundaries.clone(),
                    synced: false,
                });
                out.facts.push(Fact::Accepted {
                    slice: self.id,
                    stripe: target,
                    label: *label,
                    alloc: *alloc,
                    blocks: blocks.clone(),
                    discard: *discard,
                });
                let answer = Body::LaneAnswer {
                    volume: *volume,
                    stripe: *stripe,
                    label: *label,
                    result: WriteResult::Journalled,
                };
                // write-back answers once written, write-through once synced
                if self.write_back.contains(volume) {
                    out.sends.push((from, answer));
                } else {
                    self.waiting.push(Waiting::Answer(from, answer));
                }
            }
            Body::LaneRead {
                op,
                volume,
                stripe,
                pg,
                block,
                alloc,
                writer,
            } => {
                if let Admit::Stop = self.admit(from, body, *volume, *writer, out) {
                    return;
                }
                let result = self.read(*volume, *stripe, *pg, |chunk| {
                    // a slice behind the reader's count holds the stripe from before a discard
                    if *alloc > chunk.alloc {
                        Ok(Label::ABSENT)
                    } else if *alloc < chunk.alloc {
                        Err(Refusal::Alloc { at: chunk.alloc })
                    } else {
                        Ok(chunk.blocks[usize::from(block.0)])
                    }
                });
                out.sends.push((from, Body::ReadAnswer { op: *op, result }));
            }
            Body::SnapshotRead {
                op,
                volume,
                stripe,
                pg,
                block,
                snapshot,
                ..
            } => {
                // a snapshot reads its copy where a write crossed its boundary, the live chunk where none did
                let result = self.read(*volume, *stripe, *pg, |chunk| {
                    Ok(chunk
                        .copies
                        .get(snapshot)
                        .map(|copy| copy[usize::from(block.0)])
                        .unwrap_or(chunk.blocks[usize::from(block.0)]))
                });
                out.sends.push((from, Body::SnapshotAnswer { op: *op, result }));
            }
            Body::List {
                volume,
                stripe,
                pg,
                writer,
            } => {
                // a first touch's listing raises the bar to its number first
                if let Some(writer) = writer {
                    if let Admit::Stop = self.admit(from, body, *volume, *writer, out) {
                        return;
                    }
                }
                let chunk = self.effective(StripeRef::new(*volume, *stripe));
                // the listing names every boundary the slice knows, for a copier that read the row before
                // a snapshot was taken
                let listing = Listing {
                    alloc: chunk.alloc,
                    blocks: chunk.blocks,
                    copies: chunk.copies,
                    boundaries: self.known(*volume),
                    restarted: self.restart_pending(*volume, *pg),
                };
                out.sends.push((
                    from,
                    Body::Listed {
                        volume: *volume,
                        stripe: *stripe,
                        result: ListResult::Listing(listing),
                    },
                ));
            }
            Body::Copy {
                volume,
                stripe,
                alloc,
                current,
                blocks,
                copies,
                boundaries,
            } => {
                // a copy naming a writer past the bar waits behind that writer's own deferred writes,
                // so it is never answered while a write the writer sent the target is still held back
                if *current > self.bar(*volume) {
                    self.deferred.push((*volume, from, body.clone()));
                    if self.verifying.insert(*volume) {
                        out.sends.push((Endpoint::Row(*volume), Body::RowRead));
                    }
                    return;
                }
                let target = StripeRef::new(*volume, *stripe);
                // a copy goes through the committer: what the journal holds is synced and applied first
                self.sync(out);
                self.apply_records(Some(target));
                // the copy's boundaries are learned durably, as an applied record's are, so a late write
                // at or below one is laid over the copy it brings
                let learned = self.boundaries.entry(*volume).or_default();
                for (snapshot, boundary) in boundaries {
                    learned.entry(*snapshot).or_insert(*boundary);
                }
                let known = self.known(*volume);
                // the current writer is the newest the slice knows: a copier that read the row before
                // a takeover never lowers a write the slice took from its successor
                let current = (*current).max(self.bars.get(volume).copied().unwrap_or_default());
                let chunk = self
                    .chunks
                    .entry(target)
                    .or_insert_with(|| Chunk::empty(AllocCount(0)));
                chunk.copy_over(*alloc, current, blocks, copies, &known);
                out.facts.push(Fact::Copied {
                    slice: self.id,
                    stripe: target,
                    blocks: chunk.blocks.clone(),
                });
                out.sends.push((from, Body::Copied { volume: *volume, stripe: *stripe }));
            }
            Body::Flush { volume, through } => {
                // a FLUSH completes at the committer's next sync
                self.waiting.push(Waiting::Flush {
                    from,
                    volume: *volume,
                    through: *through,
                });
            }
            Body::Install { pg, epoch, role, bars } => {
                // a move's arrival raises its bars to its group's before it answers, newer install or
                // not, since a bar only rises; the leader's install is trusted as its epoch is
                for (volume, number) in bars {
                    if *number > self.bar(*volume) {
                        self.bars.insert(*volume, *number);
                        out.facts.push(Fact::BarRaised { slice: self.id, volume: *volume, to: *number });
                    }
                }
                // an epoch is installed durably, and never lowered
                let newer = self.installs.get(pg).is_none_or(|install| *epoch > install.epoch);
                if newer {
                    self.installs.insert(*pg, Install { epoch: *epoch, role: *role });
                    out.facts.push(Fact::Installed {
                        slice: self.id,
                        pg: *pg,
                        epoch: *epoch,
                        role: *role,
                    });
                }
                out.sends.push((from, Body::Installed { pg: *pg, epoch: *epoch }));
            }
            Body::TellMark { pg } => {
                // told it is marked: it refuses reads of the group, and its restart is accounted for
                self.told.insert(*pg);
                self.restart_pgs.remove(pg);
            }
            Body::TellCurrent { pg } => {
                // rebuilt current: it serves reads of the group again
                self.told.remove(pg);
                self.restart_pgs.remove(pg);
            }
            Body::GroupAnswer { group, state } => {
                // a restarted slice's fetch of its marks
                if self.fetching.remove(group) {
                    for (pg, pg_state) in &state.pgs {
                        if pg_state.marks_slice(self.id) {
                            self.told.insert(*pg);
                        } else if pg_state.pos_of(self.id).is_some() && !self.restarting.is_empty() {
                            self.restart_pgs.insert(*pg);
                        }
                    }
                }
            }
            Body::RowAnswer { volume, state } => {
                // the row vouches for a number or does not: every request deferred on it goes on
                if self.verifying.remove(volume) {
                    let (held, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.deferred)
                        .into_iter()
                        .partition(|(deferred, _, _)| deferred == volume);
                    self.deferred = rest;
                    for (_, asker, request) in held {
                        let number = Self::writer_of(&request);
                        if number > state.writer {
                            // an invented number raises nothing
                            if let Some(answer) = Self::refuse(&request, Refusal::Unverified) {
                                out.sends.push((asker, answer));
                            }
                            continue;
                        }
                        if number > self.bar(*volume) {
                            // synced before the request it admits is answered
                            self.bars.insert(*volume, number);
                            out.facts.push(Fact::BarRaised { slice: self.id, volume: *volume, to: number });
                        }
                        self.receive(asker, &request, out);
                    }
                }
            }
            // answers meant for writers and drivers, and anything else, change nothing here
            _ => {}
        }
    }

    /// The writer number a deferred request carries
    ///
    /// # Arguments
    ///
    /// * `body` - The request
    fn writer_of(body: &Body) -> WriterNo {
        match body {
            Body::LaneWrite { label, .. } => label.writer,
            Body::LaneRead { writer, .. } => *writer,
            Body::List { writer, .. } => writer.unwrap_or_default(),
            Body::Copy { current, .. } => *current,
            _ => WriterNo(0),
        }
    }

    /// Answer a read of a stripe by the rules every reader is held to, then by its own
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `stripe` - The stripe
    /// * `pg` - Its placement group
    /// * `answer` - What the read takes from the chunk, or why it refuses
    fn read(
        &self,
        volume: VolumeIx,
        stripe: StripeIx,
        pg: PgIx,
        answer: impl Fn(&Chunk) -> Result<Label, Refusal>,
    ) -> ReadResult {
        // a restarted slice serves no read before it has its marks
        if !self.fetching.is_empty() {
            return ReadResult::Refused(Refusal::NotReady);
        }
        if let Some(flushed) = self.restart_pending(volume, pg) {
            return ReadResult::Refused(Refusal::Restarted { flushed });
        }
        // a slice told it is marked refuses the group's reads until rebuilt current
        if self.told.contains(&pg) {
            return ReadResult::Refused(Refusal::Marked);
        }
        // and a slice outside the group, or one that left it, holds nothing current
        match self.installs.get(&pg) {
            Some(install) if install.role != Role::Left => {}
            other => {
                return ReadResult::Refused(Refusal::Placement { installed: other.map(|i| i.epoch) })
            }
        }
        match answer(&self.effective(StripeRef::new(volume, stripe))) {
            Ok(label) => ReadResult::Label(label),
            Err(refusal) => ReadResult::Refused(refusal),
        }
    }

    /// The committer syncs: every record becomes durable, and what waited on it is answered
    ///
    /// # Arguments
    ///
    /// * `out` - Where the answers go
    pub fn sync(&mut self, out: &mut SliceOut) {
        for record in &mut self.journal {
            record.synced = true;
        }
        for waiting in std::mem::take(&mut self.waiting) {
            match waiting {
                Waiting::Answer(to, body) => out.sends.push((to, body)),
                Waiting::Flush { from, volume, through } => {
                    // the flush's label is kept durably, for a restart to be marked from
                    let flushed = self.flushed.entry(volume).or_default();
                    if through > *flushed {
                        *flushed = through;
                    }
                    out.sends.push((from, Body::Flushed { volume, through }));
                }
            }
        }
        out.facts.push(Fact::Synced { slice: self.id });
    }

    /// Apply synced records into their chunks, in arrival order, and drop them
    ///
    /// # Arguments
    ///
    /// * `only` - One stripe's records alone, or every stripe's
    pub fn apply_records(&mut self, only: Option<StripeRef>) {
        let mut kept = Vec::new();
        for record in std::mem::take(&mut self.journal) {
            // unsynced records, and other stripes' when one is asked for, stay
            if !record.synced || only.is_some_and(|stripe| stripe != record.stripe) {
                kept.push(record);
                continue;
            }
            // the record's boundaries are learned durably as it is applied
            let known = self.boundaries.entry(record.stripe.volume).or_default();
            for (snapshot, boundary) in &record.boundaries {
                known.entry(*snapshot).or_insert(*boundary);
            }
            let known = known.clone();
            self.chunks
                .entry(record.stripe)
                .or_insert_with(|| Chunk::empty(AllocCount(0)))
                .lay(&record, &known);
        }
        self.journal = kept;
    }

    /// The node stops: everything not synced is lost, and everything held in memory
    pub fn crash(&mut self) {
        self.journal.retain(|record| record.synced);
        self.waiting.clear();
        self.deferred.clear();
        self.verifying.clear();
        self.told.clear();
        self.fetching.clear();
        self.restarting.clear();
        self.restart_pgs.clear();
    }

    /// The node starts again: the slice fetches its marks before it serves a read, and a write-back
    /// slice is to be marked from the last flush it synced
    ///
    /// # Arguments
    ///
    /// * `layout` - The cluster, for the tablet groups to fetch from
    /// * `out` - Where its fetches go
    pub fn restart(&mut self, layout: VolumeLayout, out: &mut SliceOut) {
        self.fetching = layout.group_ids().into_iter().collect();
        for group in layout.group_ids() {
            out.sends.push((Endpoint::Group(group), Body::GroupRead));
        }
        // a write-back position may have lost writes acknowledged since its last flush
        for volume in self.write_back.clone() {
            let flushed = self.flushed.get(&volume).copied().unwrap_or_default();
            self.restarting.insert(volume, flushed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::volume::ids::{BlockIx, StripeIx};

    const STRIPE: StripeRef = StripeRef::new(VolumeIx(0), StripeIx(0));

    /// A write-through slice holding a position of group 0 at epoch zero, admitting writer 7
    fn slice() -> Slice {
        let mut slice = Slice::new(SliceId(0), NodeId(0), BTreeSet::new(), vec![PgIx(0)]);
        slice.bars.insert(VolumeIx(0), WriterNo(7));
        slice
    }

    /// A lane write of block 0 under a label, at epoch zero
    fn write(writer: u32, write: u32) -> Body {
        write_past(writer, write, &[])
    }

    /// A lane write of block 0 under a label, carrying snapshot boundaries
    fn write_past(writer: u32, write: u32, boundaries: &[(SnapshotIx, Label)]) -> Body {
        Body::LaneWrite {
            volume: VolumeIx(0),
            stripe: StripeIx(0),
            pg: PgIx(0),
            alloc: AllocCount(0),
            label: Label::new(writer, write),
            blocks: vec![BlockIx(0)],
            discard: false,
            epoch: Epoch(0),
            boundaries: boundaries.iter().copied().collect(),
        }
    }

    /// Deliver a message from writer 0's endpoint and return what the slice did
    fn deliver(slice: &mut Slice, body: Body) -> SliceOut {
        let mut out = SliceOut::default();
        slice.receive(Endpoint::Writer(crate::volume::ids::WriterId(0)), &body, &mut out);
        out
    }

    /// A block is laid over only by a higher label, whatever order the records arrive in
    #[test]
    fn a_block_is_laid_over_only_by_a_higher_label() {
        let mut slice = slice();
        deliver(&mut slice, write(7, 1043));
        deliver(&mut slice, write(7, 1042));
        assert_eq!(slice.effective(STRIPE).blocks[0], Label::new(7, 1043));
        // applied in either order, the chunk ends the same
        let mut out = SliceOut::default();
        slice.sync(&mut out);
        slice.apply_records(None);
        assert_eq!(slice.chunks[&STRIPE].blocks[0], Label::new(7, 1043));
        assert!(slice.journal.is_empty());
    }

    /// A copy follows the one rule, which lowers a superseded writer's label
    #[test]
    fn a_copy_follows_the_one_rule() {
        let mut chunk = Chunk::empty(AllocCount(0));
        chunk.blocks = vec![Label::new(7, 9), Label::new(8, 4)];
        // under writer 8, the old writer's 7.9 gives way to 7.5, and 8.4 stays over 7.5
        chunk.copy_over(AllocCount(0), WriterNo(8), &[Label::new(7, 5), Label::new(7, 5)], &BTreeMap::new(), &BTreeMap::new());
        assert_eq!(chunk.blocks, vec![Label::new(7, 5), Label::new(8, 4)]);
        // while writer 7 is current its own 7.9 is kept over the source's 7.5
        let mut chunk = Chunk::empty(AllocCount(0));
        chunk.blocks = vec![Label::new(7, 9), Label::ABSENT];
        chunk.copy_over(AllocCount(0), WriterNo(7), &[Label::new(7, 5), Label::new(7, 2)], &BTreeMap::new(), &BTreeMap::new());
        assert_eq!(chunk.blocks, vec![Label::new(7, 9), Label::new(7, 2)]);
    }

    /// A slice refuses a lower writer after a raise, and raises only to a number the row committed
    #[test]
    fn a_slice_raises_its_bar_only_to_a_committed_number() {
        use crate::volume::row::{Durability, RowState};
        let mut slice = slice();
        // writer 9's write waits on a read of the row
        let out = deliver(&mut slice, write(9, 1));
        assert_eq!(out.sends, vec![(Endpoint::Row(VolumeIx(0)), Body::RowRead)]);
        assert!(slice.journal.is_empty());
        // the row has committed only 8: nothing is raised and the write is refused
        let mut row = RowState::new(Durability::WriteThrough);
        row.writer = WriterNo(8);
        let mut out = SliceOut::default();
        slice.receive(Endpoint::Row(VolumeIx(0)), &Body::RowAnswer { volume: VolumeIx(0), state: row.clone() }, &mut out);
        assert_eq!(slice.bar(VolumeIx(0)), WriterNo(7));
        assert!(matches!(
            out.sends[0].1,
            Body::LaneAnswer { result: WriteResult::Refused(Refusal::Unverified), .. }
        ));
        // writer 8's write is vouched for: the bar rises and the write is journalled
        deliver(&mut slice, write(8, 1));
        let mut out = SliceOut::default();
        slice.receive(Endpoint::Row(VolumeIx(0)), &Body::RowAnswer { volume: VolumeIx(0), state: row }, &mut out);
        assert_eq!(slice.bar(VolumeIx(0)), WriterNo(8));
        assert_eq!(slice.journal.len(), 1);
        // and from here on writer 7 is refused by name
        let out = deliver(&mut slice, write(7, 2000));
        assert!(matches!(
            out.sends[0].1,
            Body::LaneAnswer { result: WriteResult::Refused(Refusal::Barred), .. }
        ));
    }

    /// A move's begin installed at its arrival raises the slice's bars to its group's, ahead of the
    /// install's own fact, and never lowers one, and a writer below a raised bar is refused by name
    /// (x23-move-below-bar)
    #[test]
    fn an_arrivals_install_raises_its_bars_and_never_lowers_them() {
        let mut slice = slice();
        // the begin's install at epoch 1, from its leader, carrying each volume's bar in the group
        let leader = Endpoint::Driver(crate::ids::OpId(1));
        let install = |bars: &[(VolumeIx, WriterNo)]| Body::Install {
            pg: PgIx(0),
            epoch: Epoch(1),
            role: Role::Arriving,
            bars: bars.iter().copied().collect(),
        };
        let mut out = SliceOut::default();
        slice.receive(leader, &install(&[(VolumeIx(0), WriterNo(9)), (VolumeIx(1), WriterNo(3))]), &mut out);
        assert_eq!((slice.bar(VolumeIx(0)), slice.bar(VolumeIx(1))), (WriterNo(9), WriterNo(3)));
        // each raise is a fact ahead of the install's, and the install is answered
        assert_eq!(
            out.facts,
            vec![
                Fact::BarRaised { slice: SliceId(0), volume: VolumeIx(0), to: WriterNo(9) },
                Fact::BarRaised { slice: SliceId(0), volume: VolumeIx(1), to: WriterNo(3) },
                Fact::Installed { slice: SliceId(0), pg: PgIx(0), epoch: Epoch(1), role: Role::Arriving },
            ]
        );
        assert_eq!(out.sends, vec![(leader, Body::Installed { pg: PgIx(0), epoch: Epoch(1) })]);
        // the install sent again with a lower bar lowers nothing, and is answered again
        let mut out = SliceOut::default();
        slice.receive(leader, &install(&[(VolumeIx(0), WriterNo(8))]), &mut out);
        assert_eq!(slice.bar(VolumeIx(0)), WriterNo(9));
        assert!(out.facts.is_empty());
        assert_eq!(out.sends, vec![(leader, Body::Installed { pg: PgIx(0), epoch: Epoch(1) })]);
        // writer 8's write at the installed epoch is refused by name
        let mut late = write(8, 1);
        if let Body::LaneWrite { epoch, .. } = &mut late {
            *epoch = Epoch(1);
        }
        let out = deliver(&mut slice, late);
        assert!(matches!(
            out.sends[0].1,
            Body::LaneAnswer { result: WriteResult::Refused(Refusal::Barred), .. }
        ));
        assert!(slice.journal.is_empty());
    }

    /// A crash keeps only what was synced, and a write-through write is answered only once synced
    #[test]
    fn a_crash_keeps_only_what_was_synced() {
        let mut slice = slice();
        let out = deliver(&mut slice, write(7, 1));
        // write-through: nothing answered before the sync
        assert!(out.sends.is_empty());
        let mut out = SliceOut::default();
        slice.sync(&mut out);
        assert_eq!(out.sends.len(), 1);
        deliver(&mut slice, write(7, 2));
        slice.crash();
        assert_eq!(slice.effective(STRIPE).blocks[0], Label::new(7, 1));
    }

    /// The first write past a boundary copies the chunk, and a late write below it is laid over the copy
    #[test]
    fn a_snapshot_copy_is_made_at_the_first_write_past_its_boundary() {
        let mut slice = slice();
        deliver(&mut slice, write(7, 3));
        let boundary = [(SnapshotIx(0), Label::new(7, 5))];
        deliver(&mut slice, write_past(7, 6, &boundary));
        deliver(&mut slice, write_past(7, 4, &boundary));
        let chunk = slice.effective(STRIPE);
        assert_eq!(chunk.blocks[0], Label::new(7, 6));
        assert_eq!(chunk.copies[&SnapshotIx(0)][0], Label::new(7, 4));
    }

    /// A slice whose first write past two boundaries carries both copies the chunk for each, so it
    /// needs no write past the older one before the newer was taken (x23-older-boundaries)
    #[test]
    fn a_slice_copies_for_every_boundary_a_write_carries() {
        let mut slice = slice();
        deliver(&mut slice, write(7, 1));
        // the first write this slice sees past either boundary carries both
        let both = [(SnapshotIx(0), Label::new(7, 3)), (SnapshotIx(1), Label::new(7, 6))];
        deliver(&mut slice, write_past(7, 9, &both));
        let chunk = slice.effective(STRIPE);
        assert_eq!(chunk.copies[&SnapshotIx(0)][0], Label::new(7, 1));
        assert_eq!(chunk.copies[&SnapshotIx(1)][0], Label::new(7, 1));
        // a late write between the boundaries is laid over the newer snapshot's copy alone
        deliver(&mut slice, write_past(7, 5, &[(SnapshotIx(0), Label::new(7, 3))]));
        // and one below both over each copy, wherever it is higher
        deliver(&mut slice, write(7, 2));
        let chunk = slice.effective(STRIPE);
        assert_eq!(chunk.blocks[0], Label::new(7, 9));
        assert_eq!(chunk.copies[&SnapshotIx(0)][0], Label::new(7, 2));
        assert_eq!(chunk.copies[&SnapshotIx(1)][0], Label::new(7, 5));
        // applied, the chunk and the boundaries the slice learned durably are the same
        let mut out = SliceOut::default();
        slice.sync(&mut out);
        slice.apply_records(None);
        assert_eq!(slice.chunks[&STRIPE], chunk);
        assert_eq!(slice.boundaries[&VolumeIx(0)], both.into_iter().collect());
    }

    /// A copy lays each snapshot it names over the target's own view of it: the copy the target made
    /// from a stale chunk at a write past the boundary, or its live blocks where it made none
    /// (x23-rebuild-keeps-stale-copies)
    #[test]
    fn a_copy_lays_its_snapshot_copy_over_the_targets_own() {
        let (s0, s1) = (SnapshotIx(0), SnapshotIx(1));
        // the target lost write 7.2 of both blocks, and copied its stale chunk for snapshot 0 at 7.2
        // when write 7.3 of block 0 crossed the boundary
        let mut chunk = Chunk::empty(AllocCount(0));
        chunk.blocks = vec![Label::new(7, 3), Label::new(7, 1)];
        chunk.copies.insert(s0, vec![Label::new(7, 1), Label::new(7, 1)]);
        // the sources hold 7.2 in both blocks, and no write crossed either boundary there
        let known = BTreeMap::from([(s0, Label::new(7, 2)), (s1, Label::new(7, 4))]);
        let copies = BTreeMap::from([
            (s0, vec![Label::new(7, 2), Label::new(7, 2)]),
            (s1, vec![Label::new(7, 2), Label::new(7, 2)]),
        ]);
        chunk.copy_over(AllocCount(0), WriterNo(7), &[Label::new(7, 2), Label::new(7, 2)], &copies, &known);
        // snapshot 0 takes the sources' 7.2 over the stale 7.1
        assert_eq!(chunk.copies[&s0], vec![Label::new(7, 2), Label::new(7, 2)]);
        // snapshot 1, of which the target made no copy, is its live blocks with the sources' laid over them
        assert_eq!(chunk.copies[&s1], vec![Label::new(7, 3), Label::new(7, 2)]);
        // and the live blocks follow the one rule
        assert_eq!(chunk.blocks, vec![Label::new(7, 3), Label::new(7, 2)]);
    }

    /// A copy lays its live blocks at or below a boundary only its target knows over the copy the
    /// target keeps for it, and leaves a block past that boundary as it is
    /// (x23-rebuild-keeps-stale-copies)
    #[test]
    fn a_copy_lays_its_live_blocks_over_a_copy_it_does_not_name() {
        let s0 = SnapshotIx(0);
        // write 7.4, past snapshot 0's boundary 7.3, reached the target alone, which copied its stale chunk
        let mut chunk = Chunk::empty(AllocCount(0));
        chunk.blocks = vec![Label::new(7, 4), Label::new(7, 1)];
        chunk.copies.insert(s0, vec![Label::new(7, 1), Label::new(7, 1)]);
        // the source knows no snapshot: it holds 7.2 in block 0, and in block 1 a label past the boundary
        let known = BTreeMap::from([(s0, Label::new(7, 3))]);
        chunk.copy_over(AllocCount(0), WriterNo(7), &[Label::new(7, 2), Label::new(7, 5)], &BTreeMap::new(), &known);
        // the copy takes 7.2, and keeps its own block 1 rather than 7.5, past the boundary
        assert_eq!(chunk.copies[&s0], vec![Label::new(7, 2), Label::new(7, 1)]);
        // and the live blocks follow the one rule
        assert_eq!(chunk.blocks, vec![Label::new(7, 4), Label::new(7, 5)]);
    }

    /// A copy teaches its target the boundaries it carries, durably: a late write at or below one that
    /// carries none is laid over the copy it brought, and a listing names them
    /// (x23-rebuild-keeps-stale-copies)
    #[test]
    fn a_copy_teaches_its_boundaries() {
        let mut slice = slice();
        let s0 = SnapshotIx(0);
        // a copy brings 7.3 live and snapshot 0 at 7.2 holding 7.1, as the sources hold them
        let mut blocks = vec![Label::ABSENT; usize::from(BLOCKS)];
        blocks[0] = Label::new(7, 3);
        let mut copy = vec![Label::ABSENT; usize::from(BLOCKS)];
        copy[0] = Label::new(7, 1);
        let body = Body::Copy {
            volume: VolumeIx(0),
            stripe: StripeIx(0),
            alloc: AllocCount(0),
            current: WriterNo(7),
            blocks,
            copies: BTreeMap::from([(s0, copy)]),
            boundaries: BTreeMap::from([(s0, Label::new(7, 2))]),
        };
        deliver(&mut slice, body);
        assert_eq!(slice.boundaries[&VolumeIx(0)], BTreeMap::from([(s0, Label::new(7, 2))]));
        // write 7.2, sent before the snapshot and carrying no boundary, arrives late
        deliver(&mut slice, write(7, 2));
        let chunk = slice.effective(STRIPE);
        assert_eq!(chunk.blocks[0], Label::new(7, 3));
        assert_eq!(chunk.copies[&s0][0], Label::new(7, 2));
        // and a listing names the boundary it learned
        let out = deliver(&mut slice, Body::List { volume: VolumeIx(0), stripe: StripeIx(0), pg: PgIx(0), writer: None });
        match &out.sends[..] {
            [(_, Body::Listed { result: ListResult::Listing(listing), .. })] => {
                assert_eq!(listing.boundaries, BTreeMap::from([(s0, Label::new(7, 2))]));
            }
            other => panic!("a listing: {other:?}"),
        }
    }
}
