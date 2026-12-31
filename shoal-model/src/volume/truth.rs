//! The ground truth the oracles judge by, rebuilt from a history alone
//!
//! The oracles never take an actor's word for what is current or what a slice holds. They rebuild
//! every volume row and every tablet group of the stripe table from the commands the history says
//! they committed, replayed from the layout's first state through the groups' own `propose` (the
//! groups are atomic objects, held to P1-P6 by the tablet model); they read what each slice holds
//! from its [`Fact::Holds`]; and they take which writer number each writer process had, which
//! nodes were up, and which allocation count each write carried from the facts too. Each is kept
//! as a timeline of versions with the step each took effect at, so an oracle can ask how anything
//! stood after any step.
//!
//! A history written by hand is judged the same way, which is how each oracle is shown to fail a
//! history that breaks its property.

use std::collections::{BTreeMap, BTreeSet};

use crate::ids::{NodeId, OpId};
use crate::volume::group::{GroupState, PgState, TabletGroup};
use crate::volume::history::{Fact, Held, OpKind, OpRecord, Outcome, VolumeHistory};
use crate::volume::ids::{
    AllocCount, BlockIx, GroupIx, Label, PgIx, SliceId, StripeRef, VolumeIx, WriterId, WriterNo,
};
use crate::volume::layout::VolumeLayout;
use crate::volume::row::{Durability, RowCommand, RowGroup, RowState};
use crate::volume::schedule::VolumeParams;

/// Something kept as it changed: each version, with the step it took effect at
#[derive(Debug, Clone)]
pub struct Timeline<T> {
    /// Each version in order, the first from before the run
    versions: Vec<(u64, T)>,
}

impl<T> Timeline<T> {
    /// A timeline holding its state from before the run
    ///
    /// # Arguments
    ///
    /// * `first` - The state before the run
    pub fn new(first: T) -> Self {
        Self {
            versions: vec![(0, first)],
        }
    }

    /// Record a version taking effect at a step, after every one recorded before it
    ///
    /// # Arguments
    ///
    /// * `step` - The step
    /// * `value` - The version
    pub fn push(&mut self, step: u64, value: T) {
        self.versions.push((step, value));
    }

    /// The version in force once a step has happened
    ///
    /// # Arguments
    ///
    /// * `step` - The step
    pub fn at(&self, step: u64) -> &T {
        // the last version taking effect at or before the step; the first is from before the run
        let index = self.versions.partition_point(|(at, _)| *at <= step);
        &self.versions[index.saturating_sub(1)].1
    }

    /// The version in force just before a step happened
    ///
    /// # Arguments
    ///
    /// * `step` - The step
    pub fn before(&self, step: u64) -> &T {
        // the last version taking effect before the step, or the one from before the run
        let index = self.versions.partition_point(|(at, _)| *at < step);
        &self.versions[index.saturating_sub(1)].1
    }

    /// Every step a version took effect at, in order, the state from before the run left out
    pub fn changes(&self) -> impl Iterator<Item = u64> + '_ {
        self.versions.iter().skip(1).map(|(step, _)| *step)
    }

    /// Every version with the step it took effect at, the state from before the run first
    pub fn versions(&self) -> &[(u64, T)] {
        &self.versions
    }
}

/// A write or a discard its host was told was written
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Acked {
    /// The host's operation
    pub op: OpId,
    /// The writer process it asked
    pub writer: WriterId,
    /// The stripe
    pub stripe: StripeRef,
    /// The blocks it wrote; for a discard, every block
    pub blocks: Vec<BlockIx>,
    /// Whether it discarded the stripe
    pub discard: bool,
    /// The label it was given
    pub label: Label,
    /// The step it was acknowledged at
    pub step: u64,
}

/// What a history says happened, rebuilt so an oracle can ask how anything stood at any step
#[derive(Debug, Clone)]
pub struct Truth<'a> {
    /// The history
    pub history: &'a VolumeHistory,
    /// The world it ran in
    pub params: &'a VolumeParams,
    /// The step the run ended at: no step at or past it happened
    pub end: u64,
    /// Every write and discard acknowledged, in the order they were acknowledged
    pub acked: Vec<Acked>,
    /// Each volume's row
    rows: BTreeMap<VolumeIx, Timeline<RowState>>,
    /// Each tablet group of the stripe table
    groups: BTreeMap<GroupIx, Timeline<GroupState>>,
    /// What each slice held of each stripe, written and durable
    held: BTreeMap<(SliceId, StripeRef), Timeline<(Held, Held)>>,
    /// Whether each node was up
    nodes: BTreeMap<NodeId, Timeline<bool>>,
    /// Every step each node crashed at
    crashes: BTreeMap<NodeId, Vec<u64>>,
    /// Whether the network was split
    split: Timeline<bool>,
    /// The writer number the row gave each writer process
    numbers: BTreeMap<WriterId, WriterNo>,
    /// The allocation count each write carried, as a slice that took or superseded it said
    allocs: BTreeMap<(VolumeIx, Label), AllocCount>,
    /// The first step each slice journalled each write
    accepted: BTreeMap<(SliceId, VolumeIx, Label), u64>,
    /// Every block some slice journalled a write of, under the write's label
    written: BTreeSet<(StripeRef, BlockIx, Label)>,
    /// Every flush a writer was told completed, by volume and writer number: when, and through what
    flushes: BTreeMap<(VolumeIx, WriterNo), Vec<(u64, Label)>>,
    /// Every discard of each stripe by its label, with the first step it was known: asked of its
    /// writer, or journalled by a slice
    discards: BTreeMap<StripeRef, BTreeMap<Label, u64>>,
    /// A stripe never held: what a slice holds before any record of it
    empty: (Held, Held),
}

impl<'a> Truth<'a> {
    /// Rebuild what a history says happened
    ///
    /// # Arguments
    ///
    /// * `history` - The history
    /// * `params` - The world it ran in
    /// * `end` - How many steps the run took
    pub fn new(history: &'a VolumeHistory, params: &'a VolumeParams, end: u64) -> Self {
        let layout = params.layout;
        // every row and group as the world begins, replayed through their own decisions
        let mut row_groups: BTreeMap<VolumeIx, RowGroup> = layout
            .volume_ids()
            .into_iter()
            .map(|volume| (volume, RowGroup::new(params.durability)))
            .collect();
        let mut tablet_groups: BTreeMap<GroupIx, TabletGroup> = layout
            .group_ids()
            .into_iter()
            .map(|group| {
                let pgs = layout
                    .pgs_of(group)
                    .into_iter()
                    .map(|pg| (pg, layout.initial_positions(pg)))
                    .collect();
                (group, TabletGroup::new(pgs))
            })
            .collect();
        let mut rows: BTreeMap<VolumeIx, Timeline<RowState>> = row_groups
            .iter()
            .map(|(volume, row)| (*volume, Timeline::new(row.latest().clone())))
            .collect();
        let mut groups: BTreeMap<GroupIx, Timeline<GroupState>> = tablet_groups
            .iter()
            .map(|(group, tablet)| (*group, Timeline::new(tablet.latest().clone())))
            .collect();
        let mut nodes: BTreeMap<NodeId, Timeline<bool>> =
            layout.node_ids().into_iter().map(|node| (node, Timeline::new(true))).collect();
        let mut truth = Self {
            history,
            params,
            end,
            acked: Vec::new(),
            rows: BTreeMap::new(),
            groups: BTreeMap::new(),
            held: BTreeMap::new(),
            nodes: BTreeMap::new(),
            crashes: BTreeMap::new(),
            split: Timeline::new(false),
            numbers: BTreeMap::new(),
            allocs: BTreeMap::new(),
            accepted: BTreeMap::new(),
            written: BTreeSet::new(),
            flushes: BTreeMap::new(),
            discards: BTreeMap::new(),
            empty: (Held::empty(), Held::empty()),
        };
        for (step, fact) in &history.facts {
            let step = *step;
            match fact {
                Fact::RowCommitted { volume, cmd, .. } => {
                    // the row decides the command again, from the same state, the same way
                    let Some(row) = row_groups.get_mut(volume) else {
                        continue;
                    };
                    row.propose(cmd);
                    let state = row.latest().clone();
                    // an attach or a takeover gives its writer process the row's new number
                    if let RowCommand::Attach { writer, .. } | RowCommand::Takeover { writer, .. } = cmd {
                        truth.numbers.insert(*writer, state.writer);
                    }
                    rows.get_mut(volume).expect("every volume has a row").push(step, state);
                }
                Fact::GroupCommitted { group, cmd } => {
                    // the group decides the command again, from the same state, the same way
                    let Some(tablet) = tablet_groups.get_mut(group) else {
                        continue;
                    };
                    tablet.propose(cmd);
                    let state = tablet.latest().clone();
                    groups.get_mut(group).expect("every group exists").push(step, state);
                }
                Fact::Holds { slice, stripe, written, durable } => {
                    // what the slice held from this step on
                    truth
                        .held
                        .entry((*slice, *stripe))
                        .or_insert_with(|| Timeline::new((Held::empty(), Held::empty())))
                        .push(step, (written.clone(), durable.clone()));
                }
                Fact::Accepted { slice, stripe, label, alloc, blocks, discard } => {
                    // the write's count, its first journal at the slice, and the blocks it names
                    truth.allocs.entry((stripe.volume, *label)).or_insert(*alloc);
                    truth.accepted.entry((*slice, stripe.volume, *label)).or_insert(step);
                    if *discard {
                        let known = truth.discards.entry(*stripe).or_default().entry(*label).or_insert(step);
                        *known = (*known).min(step);
                    }
                    for block in blocks {
                        truth.written.insert((*stripe, *block, *label));
                    }
                }
                Fact::Superseded { stripe, label, alloc, .. } => {
                    // a slice past the write's count still says what count it carried
                    truth.allocs.entry((stripe.volume, *label)).or_insert(*alloc);
                }
                Fact::Crashed { node } => {
                    if let Some(timeline) = nodes.get_mut(node) {
                        timeline.push(step, false);
                    }
                    truth.crashes.entry(*node).or_default().push(step);
                }
                Fact::Restarted { node } => {
                    if let Some(timeline) = nodes.get_mut(node) {
                        timeline.push(step, true);
                    }
                }
                Fact::Partitioned { .. } => truth.split.push(step, true),
                Fact::Healed => truth.split.push(step, false),
                _ => {}
            }
        }
        truth.rows = rows;
        truth.groups = groups;
        truth.nodes = nodes;
        // every write and discard acknowledged, in the order of their acknowledgements
        for (op, record) in &history.ops {
            let (Some(Outcome::Written { label }), Some(step)) = (&record.outcome, record.complete) else {
                continue;
            };
            let acked = match &record.kind {
                OpKind::Write { writer, volume, stripe, blocks } => Acked {
                    op: *op,
                    writer: *writer,
                    stripe: StripeRef::new(*volume, *stripe),
                    blocks: blocks.clone(),
                    discard: false,
                    label: *label,
                    step,
                },
                OpKind::Discard { writer, volume, stripe } => Acked {
                    op: *op,
                    writer: *writer,
                    stripe: StripeRef::new(*volume, *stripe),
                    blocks: layout.block_ids(),
                    discard: true,
                    label: *label,
                    step,
                },
                _ => continue,
            };
            truth.acked.push(acked);
        }
        truth.acked.sort_by_key(|acked| (acked.step, acked.op));
        // every flush a writer was told completed, under the number its row gave it
        for record in history.ops.values() {
            let (OpKind::Flush { writer, volume }, Some(Outcome::Flushed { through }), Some(step)) =
                (&record.kind, &record.outcome, record.complete)
            else {
                continue;
            };
            if let Some(number) = truth.numbers.get(writer) {
                truth.flushes.entry((*volume, *number)).or_default().push((step, *through));
            }
        }
        for list in truth.flushes.values_mut() {
            list.sort();
        }
        // every discard a writer acknowledged was known from when its host asked for it
        for acked in &truth.acked {
            if acked.discard {
                let invoke = truth.history.ops.get(&acked.op).map(|record| record.invoke).unwrap_or(acked.step);
                let known = truth.discards.entry(acked.stripe).or_default().entry(acked.label).or_insert(invoke);
                *known = (*known).min(invoke);
            }
        }
        truth
    }

    /// Whether a discard of a stripe above a label, and at or below a ceiling, was known by a step:
    /// what a read of zeros newer than the label may have read
    ///
    /// # Arguments
    ///
    /// * `stripe` - The stripe
    /// * `above` - The label the discard must be above
    /// * `ceiling` - The label it must be at or below, if any
    /// * `by` - The step it must have been known by
    pub fn discarded_above(&self, stripe: StripeRef, above: Label, ceiling: Option<Label>, by: u64) -> bool {
        self.discards.get(&stripe).is_some_and(|discards| {
            discards
                .range((std::ops::Bound::Excluded(above), std::ops::Bound::Unbounded))
                .any(|(label, known)| *known <= by && ceiling.is_none_or(|ceiling| *label <= ceiling))
        })
    }

    /// The cluster
    pub fn layout(&self) -> VolumeLayout {
        self.params.layout
    }

    /// What every volume's writes are durable at
    pub fn durability(&self) -> Durability {
        self.params.durability
    }

    /// Every operation, by identity
    pub fn ops(&self) -> &BTreeMap<OpId, OpRecord> {
        &self.history.ops
    }

    /// A volume's row once a step has happened
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `step` - The step
    pub fn row_at(&self, volume: VolumeIx, step: u64) -> &RowState {
        self.rows[&volume].at(step)
    }

    /// A volume's row's timeline
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    pub fn row_timeline(&self, volume: VolumeIx) -> &Timeline<RowState> {
        &self.rows[&volume]
    }

    /// A tablet group of the stripe table once a step has happened
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `step` - The step
    pub fn group_at(&self, group: GroupIx, step: u64) -> &GroupState {
        self.groups[&group].at(step)
    }

    /// A tablet group of the stripe table just before a step happened
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `step` - The step
    pub fn group_before(&self, group: GroupIx, step: u64) -> &GroupState {
        self.groups[&group].before(step)
    }

    /// A tablet group's timeline
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    pub fn group_timeline(&self, group: GroupIx) -> &Timeline<GroupState> {
        &self.groups[&group]
    }

    /// A placement group's state once a step has happened
    ///
    /// # Arguments
    ///
    /// * `pg` - The placement group
    /// * `step` - The step
    pub fn pg_at(&self, pg: PgIx, step: u64) -> &PgState {
        self.group_at(self.layout().group_of(pg), step).pg(pg)
    }

    /// What a slice held of a stripe once a step had happened: written, then durable
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    /// * `stripe` - The stripe
    /// * `step` - The step
    pub fn held_at(&self, slice: SliceId, stripe: StripeRef, step: u64) -> &(Held, Held) {
        match self.held.get(&(slice, stripe)) {
            Some(timeline) => timeline.at(step),
            None => &self.empty,
        }
    }

    /// Every step something a slice holds of a stripe changed, for every slice
    ///
    /// # Arguments
    ///
    /// * `stripe` - The stripe
    pub fn held_changes(&self, stripe: StripeRef) -> BTreeSet<u64> {
        self.held
            .iter()
            .filter(|((_, of), _)| *of == stripe)
            .flat_map(|(_, timeline)| timeline.changes())
            .collect()
    }

    /// Whether a node was up once a step had happened
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `step` - The step
    pub fn up_at(&self, node: NodeId, step: u64) -> bool {
        self.nodes.get(&node).is_none_or(|timeline| *timeline.at(step))
    }

    /// Whether a node crashed after one step and at or before another
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `after` - The step it must have crashed after
    /// * `through` - The step it must have crashed by
    pub fn crashed_between(&self, node: NodeId, after: u64, through: u64) -> bool {
        self.crashes
            .get(&node)
            .is_some_and(|steps| steps.iter().any(|step| *step > after && *step <= through))
    }

    /// Whether the network was split once a step had happened
    ///
    /// # Arguments
    ///
    /// * `step` - The step
    pub fn split_at(&self, step: u64) -> bool {
        *self.split.at(step)
    }

    /// Every step the network split or healed at
    pub fn split_changes(&self) -> Vec<u64> {
        self.split.changes().collect()
    }

    /// Every step a node crashed or restarted at
    pub fn node_changes(&self) -> Vec<u64> {
        self.nodes.values().flat_map(|timeline| timeline.changes()).collect()
    }

    /// The writer number the row gave a writer process, if it gave it one
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer process
    pub fn number_of(&self, writer: WriterId) -> Option<WriterNo> {
        self.numbers.get(&writer).copied()
    }

    /// The allocation count a write carried, if any slice took or superseded it
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `label` - The write's label
    pub fn alloc_of(&self, volume: VolumeIx, label: Label) -> Option<AllocCount> {
        self.allocs.get(&(volume, label)).copied()
    }

    /// The first step a slice journalled a write, if it did
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    /// * `volume` - The volume
    /// * `label` - The write's label
    pub fn accepted_at(&self, slice: SliceId, volume: VolumeIx, label: Label) -> Option<u64> {
        self.accepted.get(&(slice, volume, label)).copied()
    }

    /// Whether a flush its own writer was told completed covers a write by a step
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `label` - The write's label, whose writer number names its writer
    /// * `by` - The step the flush must have completed by
    pub fn flushed(&self, volume: VolumeIx, label: Label, by: u64) -> bool {
        self.flush_covering(volume, label).is_some_and(|step| step <= by)
    }

    /// The first step a flush its own writer was told completed covers a write, if one does
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `label` - The write's label, whose writer number names its writer
    pub fn flush_covering(&self, volume: VolumeIx, label: Label) -> Option<u64> {
        self.flushes
            .get(&(volume, label.writer))?
            .iter()
            .find(|(_, through)| *through >= label)
            .map(|(step, _)| *step)
    }

    /// Whether a write-back write was lost to power by a step: no flush of its writer covered it, and
    /// every slice of its placement group as it stood at `since` crashed after it
    ///
    /// W27 lets a loss of power at every position lose what was acknowledged after the last FLUSH,
    /// and judges P29 and P31 against what is left (2026-12-27); the oracles leave such a write out
    /// of what a later read must meet.
    ///
    /// # Arguments
    ///
    /// * `stripe` - The stripe it wrote
    /// * `label` - Its label
    /// * `since` - When it was acknowledged, or read
    /// * `step` - The step to judge at
    pub fn lost(&self, stripe: StripeRef, label: Label, since: u64, step: u64) -> bool {
        // only write-back loses an acknowledged write, and never one a flush covered
        if self.durability() != Durability::WriteBack || label.is_absent() || self.flushed(stripe.volume, label, step) {
            return false;
        }
        // every slice of the group, its arrivals included, lost power since
        let layout = self.layout();
        let state = self.pg_at(layout.pg_of(stripe.stripe), since);
        state
            .all_slices()
            .into_iter()
            .all(|slice| self.crashed_between(layout.node_of(slice), since, step))
    }

    /// Whether some slice journalled a write of a block under a label
    ///
    /// # Arguments
    ///
    /// * `stripe` - The stripe
    /// * `block` - The block
    /// * `label` - The label
    pub fn was_written(&self, stripe: StripeRef, block: BlockIx, label: Label) -> bool {
        self.written.contains(&(stripe, block, label))
    }
}
