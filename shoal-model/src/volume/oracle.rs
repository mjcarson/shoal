//! The volume contract's oracles: P27 to P34, each judged over a history
//!
//! W26 asks for an oracle over a history for each of W27's properties
//! ([W26](../../../docs/src/future-work/volumes/model.md#what-it-checks)). Each oracle here reads a
//! [`VolumeHistory`] through the [`Truth`] it rebuilds, never an actor's state, and returns the
//! first violation of its property it finds; [`judge`] runs every one, and the progress check
//! beside them ([`crate::volume::progress`]).
//!
//! These readings are the model's own, and are written on W26's page:
//!
//! - **A label's content.** A write's label is its data; a discard's label, and a read answered
//!   `ABSENT`, are zeros.
//! - **A floor** is the newest of what a reader must not read older than. A read of zeros meets it
//!   only when it is zeros too (a discard, a read of zeros, or nothing); a read of a label meets it
//!   when the label is at least the floor's.
//! - **Held.** A slice holds a write when it holds the write's label or a higher one on every
//!   block the write wrote at the write's allocation count, or is at a higher count (a later
//!   discard superseded it): durably under write-through, as written under write-back. A position
//!   holds it when its slice does.
//! - **Excused.** A position marked by a committed mark is excused from holding a write.
//! - **Lost to power.** Under write-back, a write no flush of its writer covered is lost once every
//!   slice of its group has crashed since ([`Truth::lost`]), and P29, P31, P33 and P34 leave it out.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::invariants::{Property, Violation};
use crate::volume::group::GroupCommand;
use crate::volume::history::{Fact, Held, OpKind, Outcome, ReadFrom, VolumeHistory};
use crate::volume::ids::{AllocCount, BlockIx, Label, Pos, SliceId, SnapshotIx, StripeIx, StripeRef, VolumeIx, WriterNo};
use crate::volume::layout::{VolumeLayout, ACK_FLOOR};
use crate::volume::progress::{judge_progress, VolumeProgressFailure};
use crate::volume::row::Durability;
use crate::volume::schedule::VolumeParams;
use crate::volume::truth::{Acked, Truth};
use crate::volume::world::VolumeOutcomeOfRun;

/// What the oracles and the progress check made of a run
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeVerdict {
    /// The first violation of each property broken, in the order they happened
    pub violations: Vec<Violation>,
    /// The progress bound broken, if one was
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<VolumeProgressFailure>,
}

impl VolumeVerdict {
    /// Whether the run broke nothing
    pub fn holds(&self) -> bool {
        self.violations.is_empty() && self.progress.is_none()
    }

    /// The first violation of all, the earliest property first on a tie
    pub fn first(&self) -> Option<&Violation> {
        self.violations.first()
    }

    /// The first violation of one property, if it was broken
    ///
    /// # Arguments
    ///
    /// * `property` - The property
    pub fn of(&self, property: Property) -> Option<&Violation> {
        self.violations.iter().find(|violation| violation.property == property)
    }
}

/// Every oracle, in property order
pub const ORACLES: [(Property, fn(&Truth) -> Option<Violation>); 8] = [
    (Property::P27, p27),
    (Property::P28, p28),
    (Property::P29, p29),
    (Property::P30, p30),
    (Property::P31, p31),
    (Property::P32, p32),
    (Property::P33, p33),
    (Property::P34, p34),
];

/// Judge a history against P27 to P34 and the progress bounds
///
/// # Arguments
///
/// * `history` - The history
/// * `params` - The world it ran in
/// * `end` - How many steps the run took
pub fn judge(history: &VolumeHistory, params: &VolumeParams, end: u64) -> VolumeVerdict {
    let truth = Truth::new(history, params, end);
    // every oracle's first violation, in the order they happened, the earlier property on a tie
    let mut violations: Vec<Violation> = ORACLES.iter().filter_map(|(_, oracle)| oracle(&truth)).collect();
    violations.sort_by_key(|violation| violation.step);
    VolumeVerdict {
        violations,
        progress: judge_progress(&truth),
    }
}

impl VolumeOutcomeOfRun {
    /// Judge the run against P27 to P34 and the progress bounds
    ///
    /// # Arguments
    ///
    /// * `params` - The world it ran in
    pub fn judge(&self, params: &VolumeParams) -> VolumeVerdict {
        judge(&self.history, params, self.steps)
    }
}

/// The first violation of one property seen so far
struct First {
    /// The property
    property: Property,
    /// The earliest violation found
    found: Option<Violation>,
}

impl First {
    /// Nothing found yet
    ///
    /// # Arguments
    ///
    /// * `property` - The property judged
    fn new(property: Property) -> Self {
        Self { property, found: None }
    }

    /// A violation at a step, kept if it is the earliest yet
    ///
    /// # Arguments
    ///
    /// * `step` - The step it happened at
    /// * `detail` - What happened, never naming the step
    fn note(&mut self, step: u64, detail: impl FnOnce() -> String) {
        if self.found.as_ref().is_none_or(|found| step < found.step) {
            self.found = Some(Violation {
                property: self.property,
                step,
                detail: detail(),
            });
        }
    }

    /// The earliest violation, if any
    fn done(self) -> Option<Violation> {
        self.found
    }
}

/// The newest of what a read must not be older than
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Floor {
    /// Its label, absent for nothing
    label: Label,
    /// Whether its content is zeros: a discard, a read of zeros, or nothing
    zeros: bool,
}

impl Floor {
    /// Nothing to meet
    const NONE: Floor = Floor {
        label: Label::ABSENT,
        zeros: true,
    };

    /// Raise the floor to a write, a discard or a read, if it is newer
    ///
    /// # Arguments
    ///
    /// * `label` - Its label
    /// * `zeros` - Whether its content is zeros
    fn raise(&mut self, label: Label, zeros: bool) {
        if label > self.label {
            *self = Floor { label, zeros };
        }
    }

    /// Whether a read's label meets the floor
    ///
    /// # Arguments
    ///
    /// * `read` - The label read, absent for zeros
    fn met_by(&self, read: Label) -> bool {
        if read.is_absent() {
            self.zeros
        } else {
            read >= self.label
        }
    }

    /// Whether a read meets the floor, a read of zeros also by a newer discard of its stripe
    ///
    /// A read of zeros carries no label, so a discard above the floor known by the read's answer,
    /// acknowledged or not, may be what it read.
    ///
    /// # Arguments
    ///
    /// * `truth` - The ground truth
    /// * `stripe` - The stripe read
    /// * `read` - The label read, absent for zeros
    /// * `ceiling` - The newest label the read may show, for a snapshot its boundary
    /// * `by` - The step it was answered at
    fn met_at(&self, truth: &Truth, stripe: StripeRef, read: Label, ceiling: Option<Label>, by: u64) -> bool {
        self.met_by(read) || (read.is_absent() && truth.discarded_above(stripe, self.label, ceiling, by))
    }

    /// The floor in words
    fn describe(&self) -> String {
        match (self.label.is_absent(), self.zeros) {
            (true, _) => "nothing".to_string(),
            (false, true) => format!("the discard {}", self.label),
            (false, false) => format!("{}", self.label),
        }
    }
}

/// What a slice holds of a stripe in words
///
/// # Arguments
///
/// * `held` - What it holds
fn describe(held: &Held) -> String {
    let blocks: Vec<String> = held.blocks.iter().map(|label| label.to_string()).collect();
    format!("[{}] at count {}", blocks.join(", "), held.alloc.0)
}

/// Whether what a slice holds holds a write: the write's label or a higher one on every block it
/// wrote at its count, or a higher count
///
/// # Arguments
///
/// * `held` - What the slice holds of the write's stripe
/// * `alloc` - The count the write carried, if any slice said
/// * `write` - The write
pub fn holds_write(held: &Held, alloc: Option<AllocCount>, write: &Acked) -> bool {
    // a write no slice ever took or superseded is held nowhere
    let Some(alloc) = alloc else {
        return false;
    };
    // a later count superseded it; an earlier one never had it
    if held.alloc != alloc {
        return held.alloc > alloc;
    }
    // a discard at its count is held; a write by every block it wrote
    write.discard
        || write
            .blocks
            .iter()
            .all(|block| held.blocks.get(usize::from(block.0)).is_some_and(|label| *label >= write.label))
}

/// Whether a slice had answered a write by a step: it holds it as its durability counts, or under
/// write-back it journalled it and has crashed since, which its restart's mark is to answer for
///
/// # Arguments
///
/// * `truth` - The ground truth
/// * `slice` - The slice
/// * `write` - The write
/// * `step` - The step
pub fn answered(truth: &Truth, slice: SliceId, write: &Acked, step: u64) -> bool {
    let alloc = truth.alloc_of(write.stripe.volume, write.label);
    let (written, durable) = truth.held_at(slice, write.stripe, step);
    match truth.durability() {
        // a write-through slice answers once its record is synced
        Durability::WriteThrough => holds_write(durable, alloc, write),
        Durability::WriteBack => {
            // a write-back slice answers once written, and a crash may take it after
            let node = truth.layout().node_of(slice);
            holds_write(written, alloc, write)
                || truth
                    .accepted_at(slice, write.stripe.volume, write.label)
                    .is_some_and(|at| at <= step && truth.crashed_between(node, at, step))
        }
    }
}

/// How many distinct nodes a set of slices is on: the failure domains holding something
///
/// # Arguments
///
/// * `layout` - The cluster
/// * `slices` - The slices
fn domains(layout: VolumeLayout, slices: &[SliceId]) -> usize {
    slices.iter().map(|slice| layout.node_of(*slice)).collect::<BTreeSet<_>>().len()
}

/// Every read a writer's host was answered, with the step it was asked at and answered at
#[derive(Debug, Clone)]
struct ReadSeen {
    /// The writer process
    writer: crate::volume::ids::WriterId,
    /// The stripe
    stripe: StripeRef,
    /// The block
    block: BlockIx,
    /// The label it returned
    label: Label,
    /// Where from
    from: ReadFrom,
    /// The step it was asked at
    invoke: u64,
    /// The step it was answered at
    complete: u64,
}

/// Every read a writer's host was answered, in the order they were answered
///
/// # Arguments
///
/// * `truth` - The ground truth
fn reads(truth: &Truth) -> Vec<ReadSeen> {
    let mut reads: Vec<ReadSeen> = truth
        .ops()
        .values()
        .filter_map(|record| {
            let OpKind::Read { writer, volume, stripe, block } = &record.kind else {
                return None;
            };
            let Some(Outcome::Read { label, from }) = &record.outcome else {
                return None;
            };
            Some(ReadSeen {
                writer: *writer,
                stripe: StripeRef::new(*volume, *stripe),
                block: *block,
                label: *label,
                from: *from,
                invoke: record.invoke,
                complete: record.complete.unwrap_or(record.invoke),
            })
        })
        .collect();
    reads.sort_by_key(|read| (read.complete, read.invoke));
    reads
}

/// P27: a superseded writer is cut a stripe at a time
///
/// No write of a writer below the one that first touched a stripe is accepted at a current
/// position of it after the touch; none of a writer below one whose takeover completed is accepted
/// anywhere in the volume after; and no mark of a writer below its group's bar commits.
///
/// # Arguments
///
/// * `truth` - The ground truth
pub fn p27(truth: &Truth) -> Option<Violation> {
    let layout = truth.layout();
    let mut first = First::new(Property::P27);
    // every stripe's first touches and every volume's completed takeovers, with their numbers
    let mut touches: BTreeMap<StripeRef, Vec<(u64, WriterNo)>> = BTreeMap::new();
    let mut completed: BTreeMap<VolumeIx, Vec<(u64, WriterNo)>> = BTreeMap::new();
    for (step, fact) in &truth.history.facts {
        match fact {
            Fact::Touched { number, stripe, .. } => touches.entry(*stripe).or_default().push((*step, *number)),
            Fact::TakeoverComplete { volume, number, .. } => {
                completed.entry(*volume).or_default().push((*step, *number))
            }
            _ => {}
        }
    }
    // the highest number that had done it before a step
    let highest = |list: Option<&Vec<(u64, WriterNo)>>, step: u64| {
        list.and_then(|list| list.iter().filter(|(at, _)| *at < step).map(|(_, number)| *number).max())
    };
    for (step, fact) in &truth.history.facts {
        let step = *step;
        match fact {
            Fact::Accepted { slice, stripe, label, .. } => {
                // a stripe its successor touched refuses the old writer at every current position
                if let Some(number) = highest(touches.get(stripe), step) {
                    if label.writer < number {
                        let state = truth.pg_at(layout.pg_of(stripe.stripe), step);
                        let current = state
                            .pos_ids()
                            .into_iter()
                            .find(|pos| state.current(*pos) && state.slices(*pos).contains(slice));
                        if let Some(pos) = current {
                            first.note(step, || {
                                format!(
                                    "slice {} accepted write {label} at current position {} of {stripe}, which writer {} had touched",
                                    slice.0, pos.0, number.0
                                )
                            });
                        }
                    }
                }
                // and once a takeover completes, no slice accepts a superseded writer
                if let Some(number) = highest(completed.get(&stripe.volume), step) {
                    if label.writer < number {
                        first.note(step, || {
                            format!(
                                "slice {} accepted write {label} of {stripe} after writer {}'s takeover completed",
                                slice.0, number.0
                            )
                        });
                    }
                }
            }
            Fact::GroupCommitted {
                group,
                cmd: GroupCommand::Mark { volume, writer, pg, pos, .. },
            } => {
                // no lane command of a writer below a group's bar commits
                let bar = truth.group_before(*group, step).bar(*volume);
                if *writer < bar {
                    first.note(step, || {
                        format!(
                            "group {} committed writer {}'s mark of position {} of group {} below volume {}'s bar {}",
                            group.0, writer.0, pos.0, pg.0, volume.0, bar.0
                        )
                    });
                }
            }
            _ => {}
        }
    }
    first.done()
}

/// P28: an acknowledged write is durable at acknowledgement, and survives every crash within the
/// redundancy
///
/// At its acknowledgement every current position had answered it, at least `k + f` of them on
/// distinct nodes. From when it must survive (its acknowledgement under write-through, the first
/// flush of its writer to cover it under write-back) every current position holds it durably, and
/// at least `k + f` positions on distinct nodes do, at every step after.
///
/// # Arguments
///
/// * `truth` - The ground truth
pub fn p28(truth: &Truth) -> Option<Violation> {
    let layout = truth.layout();
    let mut first = First::new(Property::P28);
    // every step each stripe's holdings or its group changed, gathered once
    let mut changes: BTreeMap<StripeRef, BTreeSet<u64>> = BTreeMap::new();
    for write in &truth.acked {
        let pg = layout.pg_of(write.stripe.stripe);
        let state = truth.pg_at(pg, write.step);
        // at its acknowledgement, every current position had answered it, and every other was marked
        let mut holding = Vec::new();
        for pos in state.pos_ids() {
            let slice = state.positions[usize::from(pos.0)];
            if answered(truth, slice, write, write.step) {
                holding.push(slice);
            } else if state.current(pos) {
                first.note(write.step, || {
                    format!(
                        "write {} of {} was acknowledged with current position {} on slice {} neither holding it nor marked",
                        write.label, write.stripe, pos.0, slice.0
                    )
                });
            }
        }
        // at least k + f positions held it, on distinct nodes
        if domains(layout, &holding) < ACK_FLOOR {
            first.note(write.step, || {
                format!(
                    "write {} of {} was acknowledged held by {} positions' nodes, under k + f",
                    write.label,
                    write.stripe,
                    domains(layout, &holding)
                )
            });
        }
        // from when it must survive, at every step its stripe's holdings or its group changed
        let from = match truth.durability() {
            Durability::WriteThrough => write.step,
            Durability::WriteBack => match truth.flush_covering(write.stripe.volume, write.label) {
                Some(step) => step.max(write.step),
                None => continue,
            },
        };
        let steps = changes.entry(write.stripe).or_insert_with(|| {
            let mut steps = truth.held_changes(write.stripe);
            steps.extend(truth.group_timeline(layout.group_of(pg)).changes());
            steps
        });
        let alloc = truth.alloc_of(write.stripe.volume, write.label);
        for step in std::iter::once(from).chain(steps.range(from + 1..).copied()) {
            let state = truth.pg_at(pg, step);
            let mut durable = Vec::new();
            for pos in state.pos_ids() {
                let slice = state.positions[usize::from(pos.0)];
                let holds = holds_write(&truth.held_at(slice, write.stripe, step).1, alloc, write);
                if holds {
                    durable.push(slice);
                } else if state.current(pos) {
                    first.note(step, || {
                        format!(
                            "acknowledged write {} of {} is not durable at current position {} on slice {}",
                            write.label, write.stripe, pos.0, slice.0
                        )
                    });
                }
            }
            if domains(layout, &durable) < ACK_FLOOR {
                first.note(step, || {
                    format!(
                        "acknowledged write {} of {} is durable on {} positions' nodes, under k + f",
                        write.label,
                        write.stripe,
                        domains(layout, &durable)
                    )
                });
            }
        }
    }
    first.done()
}

/// P29: no read returns a block older than a write its writer had acknowledged or read
///
/// # Arguments
///
/// * `truth` - The ground truth
pub fn p29(truth: &Truth) -> Option<Violation> {
    let mut first = First::new(Property::P29);
    let reads = reads(truth);
    for read in &reads {
        let mut floor = Floor::NONE;
        // every write and discard of the block its writer was told were written before it asked
        for write in &truth.acked {
            if write.writer == read.writer
                && write.stripe == read.stripe
                && write.blocks.contains(&read.block)
                && write.step < read.invoke
                && !truth.lost(write.stripe, write.label, write.step, read.invoke)
            {
                floor.raise(write.label, write.discard);
            }
        }
        // and every read of it its writer was answered before
        for earlier in &reads {
            if earlier.writer == read.writer
                && earlier.stripe == read.stripe
                && earlier.block == read.block
                && earlier.complete < read.invoke
                && !truth.lost(earlier.stripe, earlier.label, earlier.complete, read.invoke)
            {
                floor.raise(earlier.label, false);
            }
        }
        if !floor.met_at(truth, read.stripe, read.label, None, read.complete) {
            first.note(read.complete, || {
                format!(
                    "writer {} read block {} of {} as {} after {}",
                    read.writer.0,
                    read.block.0,
                    read.stripe,
                    read.label,
                    floor.describe()
                )
            });
        }
    }
    first.done()
}

/// P30: the current positions of a quiet stripe hold the same labels
///
/// A stripe is quiet once no write or discard of it is unanswered and its tract is clean in the
/// row; its current positions are its positions' slices, not their arrivals, unmarked.
///
/// # Arguments
///
/// * `truth` - The ground truth
pub fn p30(truth: &Truth) -> Option<Violation> {
    let layout = truth.layout();
    let mut first = First::new(Property::P30);
    // every step anything happened at
    let mut steps: BTreeSet<u64> = truth.history.facts.iter().map(|(step, _)| *step).collect();
    // every write and discard of each stripe, when asked and when answered
    let mut asked: BTreeMap<StripeRef, Vec<(u64, Option<u64>)>> = BTreeMap::new();
    for record in truth.ops().values() {
        if let Some(step) = record.complete {
            steps.insert(step);
        }
        let stripe = match &record.kind {
            OpKind::Write { volume, stripe, .. } | OpKind::Discard { volume, stripe, .. } => {
                StripeRef::new(*volume, *stripe)
            }
            _ => continue,
        };
        asked.entry(stripe).or_default().push((record.invoke, record.complete));
    }
    let stripes: Vec<StripeRef> = layout
        .volume_ids()
        .into_iter()
        .flat_map(|volume| layout.stripe_ids().into_iter().map(move |stripe| StripeRef::new(volume, stripe)))
        .collect();
    for step in steps {
        for stripe in &stripes {
            // a write or discard of it still unanswered
            let in_flight = asked.get(stripe).is_some_and(|list| {
                list.iter().any(|(invoke, complete)| *invoke <= step && complete.is_none_or(|done| done > step))
            });
            if in_flight {
                continue;
            }
            // a dirty tract
            if truth.row_at(stripe.volume, step).dirty.contains(&layout.tract_of(stripe.stripe)) {
                continue;
            }
            // every current position's slice holds what the first does
            let state = truth.pg_at(layout.pg_of(stripe.stripe), step);
            let current: Vec<(u8, SliceId)> = state
                .pos_ids()
                .into_iter()
                .filter(|pos| state.current(*pos))
                .map(|pos| (pos.0, state.positions[usize::from(pos.0)]))
                .collect();
            let Some((first_pos, first_slice)) = current.first().copied() else {
                continue;
            };
            let held = &truth.held_at(first_slice, *stripe, step).0;
            for (pos, slice) in current.iter().skip(1) {
                let other = &truth.held_at(*slice, *stripe, step).0;
                if other != held {
                    first.note(step, || {
                        format!(
                            "quiet stripe {stripe} holds {} at position {first_pos} on slice {} and {} at position {pos} on slice {}",
                            describe(held),
                            first_slice.0,
                            describe(other),
                            slice.0
                        )
                    });
                    break;
                }
            }
        }
    }
    first.done()
}

/// The newest label below a writer number among a stripe's current positions, block by block
///
/// # Arguments
///
/// * `truth` - The ground truth
/// * `stripe` - The stripe
/// * `number` - The writer number
/// * `step` - The step
/// * `durable` - Whether to read what a crash would leave rather than what a read sees
///
/// None when no position is current: what a touch was shown then is no position's to say.
fn shown_below(truth: &Truth, stripe: StripeRef, number: WriterNo, step: u64, durable: bool) -> Option<Vec<Label>> {
    let layout = truth.layout();
    let state = truth.pg_at(layout.pg_of(stripe.stripe), step);
    let current: Vec<Pos> = state.pos_ids().into_iter().filter(|pos| state.current(*pos)).collect();
    if current.is_empty() {
        return None;
    }
    let mut shown = vec![Label::ABSENT; layout.block_ids().len()];
    for pos in current {
        let (written, kept) = truth.held_at(state.positions[usize::from(pos.0)], stripe, step);
        let held = if durable { kept } else { written };
        for (index, label) in held.blocks.iter().enumerate() {
            if label.writer < number && *label > shown[index] {
                shown[index] = *label;
            }
        }
    }
    Some(shown)
}

/// P31: the successor sees every acknowledged write, and only blocks some writer wrote
///
/// At each first touch, and for every stripe at each completed takeover, every current position
/// holds every write a writer below the successor was told was written. Every read by a writer
/// meets every such write. A label below a writer number that is newer than what that writer's
/// touch or reads showed never reaches it or a later writer: a superseded write brought back. A read
/// from a slice returns a label some slice journalled for that block, or zeros.
///
/// # Arguments
///
/// * `truth` - The ground truth
pub fn p31(truth: &Truth) -> Option<Violation> {
    let layout = truth.layout();
    let mut first = First::new(Property::P31);
    // every write acknowledged below a number is held at every current position of a stripe
    let check = |first: &mut First, stripe: StripeRef, number: WriterNo, step: u64, at: &str| {
        let state = truth.pg_at(layout.pg_of(stripe.stripe), step);
        for write in truth.acked.iter().filter(|write| {
            write.stripe == stripe
                && write.label.writer < number
                && write.step < step
                && !truth.lost(write.stripe, write.label, write.step, step)
        }) {
            let alloc = truth.alloc_of(stripe.volume, write.label);
            for pos in state.pos_ids().into_iter().filter(|pos| state.current(*pos)) {
                let slice = state.positions[usize::from(pos.0)];
                if !holds_write(&truth.held_at(slice, stripe, step).0, alloc, write) {
                    first.note(step, || {
                        format!(
                            "at writer {}'s {at}, current position {} of {stripe} on slice {} lacks write {} acknowledged to writer {}",
                            number.0,
                            pos.0,
                            slice.0,
                            write.label,
                            write.label.writer.0
                        )
                    });
                }
            }
        }
    };
    // what each writer number was shown of each block below it, when, and what a crash would have left
    let mut views: BTreeMap<(StripeRef, BlockIx), Vec<(WriterNo, u64, Label, Label)>> = BTreeMap::new();
    for (step, fact) in &truth.history.facts {
        match fact {
            Fact::Touched { number, stripe, .. } => {
                check(&mut first, *stripe, *number, *step, "first touch");
                // the touch shows the writer every block's newest label below it
                let (Some(shown), Some(kept)) = (
                    shown_below(truth, *stripe, *number, *step, false),
                    shown_below(truth, *stripe, *number, *step, true),
                ) else {
                    continue;
                };
                for (index, label) in shown.into_iter().enumerate() {
                    views
                        .entry((*stripe, BlockIx(index as u8)))
                        .or_default()
                        .push((*number, *step, label, kept[index]));
                }
            }
            Fact::TakeoverComplete { volume, number, .. } => {
                for stripe in layout.stripe_ids() {
                    check(&mut first, StripeRef::new(*volume, stripe), *number, *step, "completed takeover");
                }
            }
            _ => {}
        }
    }
    for read in reads(truth) {
        let Some(number) = truth.number_of(read.writer) else {
            continue;
        };
        // every write a writer below it was told was written before the read was asked
        let mut floor = Floor::NONE;
        for write in &truth.acked {
            if write.label.writer < number
                && write.stripe == read.stripe
                && write.blocks.contains(&read.block)
                && write.step < read.invoke
                && !truth.lost(write.stripe, write.label, write.step, read.invoke)
            {
                floor.raise(write.label, write.discard);
            }
        }
        if !floor.met_at(truth, read.stripe, read.label, None, read.complete) {
            first.note(read.complete, || {
                format!(
                    "writer {} read block {} of {} as {}, older than {} acknowledged before it",
                    number.0,
                    read.block.0,
                    read.stripe,
                    read.label,
                    floor.describe()
                )
            });
        }
        // a label a writer at or below this one was shown superseded never comes back
        let key = (read.stripe, read.block);
        if !read.label.is_absent() {
            for (shown_to, at, shown, kept) in views.get(&key).into_iter().flatten() {
                // under write-back a loss of power at every position may take what the touch showed
                // back to what was durable then, which is what is left, not a write brought back
                let powered_off = truth.durability() == Durability::WriteBack
                    && read.label <= *kept
                    && truth
                        .pg_at(layout.pg_of(read.stripe.stripe), *at)
                        .all_slices()
                        .into_iter()
                        .all(|slice| truth.crashed_between(layout.node_of(slice), *at, read.invoke));
                if *shown_to <= number
                    && *at < read.invoke
                    && read.label.writer < *shown_to
                    && read.label > *shown
                    && !powered_off
                {
                    first.note(read.complete, || {
                        format!(
                            "writer {} read block {} of {} as {}, a write writer {} had been shown superseded by {}",
                            number.0,
                            read.block.0,
                            read.stripe,
                            read.label,
                            shown_to.0,
                            shown
                        )
                    });
                }
            }
        }
        // a slice returns only a block some slice journalled
        if matches!(read.from, ReadFrom::Slice(_))
            && !read.label.is_absent()
            && !truth.was_written(read.stripe, read.block, read.label)
        {
            first.note(read.complete, || {
                format!(
                    "writer {} read block {} of {} as {}, which no slice ever journalled for it",
                    number.0, read.block.0, read.stripe, read.label
                )
            });
        }
        // and what it read below it is what it was shown
        if read.label.writer < number {
            // what a crash would have left then is what the current positions held durably
            let kept = shown_below(truth, read.stripe, number, read.complete, true)
                .map_or(read.label, |kept| kept[usize::from(read.block.0)]);
            views.entry(key).or_default().push((number, read.complete, read.label, kept));
        }
    }
    first.done()
}

/// P32: a write acknowledged during a move is on the arrival after the switch, or the position is
/// marked there
///
/// # Arguments
///
/// * `truth` - The ground truth
pub fn p32(truth: &Truth) -> Option<Violation> {
    let layout = truth.layout();
    let mut first = First::new(Property::P32);
    // when each move began, by group, position and arrival
    let mut begun: BTreeMap<(crate::volume::ids::PgIx, crate::volume::ids::Pos, SliceId), u64> = BTreeMap::new();
    for (step, fact) in &truth.history.facts {
        let Fact::GroupCommitted { cmd, .. } = fact else {
            continue;
        };
        match cmd {
            GroupCommand::MoveBegin { pg, pos, to, .. } => {
                begun.insert((*pg, *pos, *to), *step);
            }
            GroupCommand::MoveSwitch { pg, pos, to, .. } => {
                let Some(start) = begun.get(&(*pg, *pos, *to)).copied() else {
                    continue;
                };
                // a position marked at the switch is excused
                if truth.pg_at(*pg, *step).marks.contains_key(pos) {
                    continue;
                }
                for write in truth.acked.iter().filter(|write| {
                    layout.pg_of(write.stripe.stripe) == *pg && write.step >= start && write.step <= *step
                }) {
                    if !answered(truth, *to, write, *step) {
                        first.note(*step, || {
                            format!(
                                "position {} of group {} switched to slice {} without write {} of {} acknowledged during the move",
                                pos.0, pg.0, to.0, write.label, write.stripe
                            )
                        });
                    }
                }
            }
            _ => {}
        }
    }
    first.done()
}

/// P33: a complete snapshot holds, for every block, the newest write at or below its boundary and
/// nothing above it, and never changes; an incomplete one answers no read
///
/// # Arguments
///
/// * `truth` - The ground truth
pub fn p33(truth: &Truth) -> Option<Violation> {
    let mut first = First::new(Property::P33);
    // every snapshot read answered, in the order answered
    let mut answered: Vec<(u64, VolumeIx, SnapshotIx, StripeIx, BlockIx, Label)> = truth
        .ops()
        .values()
        .filter_map(|record| {
            let OpKind::SnapshotRead { volume, snapshot, stripe, block } = &record.kind else {
                return None;
            };
            let (Some(Outcome::Read { label, .. }), Some(step)) = (&record.outcome, record.complete) else {
                return None;
            };
            Some((step, *volume, *snapshot, *stripe, *block, *label))
        })
        .collect();
    answered.sort();
    let mut seen: BTreeMap<(VolumeIx, SnapshotIx, StripeIx, BlockIx), Label> = BTreeMap::new();
    for (step, volume, snapshot, stripe, block, label) in answered {
        let stripe_ref = StripeRef::new(volume, stripe);
        // the snapshot as the row names it, and the step it completed at
        let row = truth.row_at(volume, step);
        let Some(snap) = row.snapshots.iter().find(|snap| snap.id == snapshot).copied() else {
            first.note(step, || format!("snapshot {} of volume {} answered a read the row never named", snapshot.0, volume.0));
            continue;
        };
        if !snap.complete {
            first.note(step, || {
                format!("snapshot {} of volume {} answered a read of {stripe_ref} before it was complete", snapshot.0, volume.0)
            });
        }
        let completed = truth
            .row_timeline(volume)
            .versions()
            .iter()
            .find(|(_, state)| state.snapshots.iter().any(|s| s.id == snapshot && s.complete))
            .map(|(at, _)| *at)
            .unwrap_or(step);
        // nothing above its boundary
        if !label.is_absent() && label > snap.boundary {
            first.note(step, || {
                format!(
                    "snapshot {} of volume {} read block {} of {stripe_ref} as {label}, past its boundary {}",
                    snapshot.0, volume.0, block.0, snap.boundary
                )
            });
        }
        // the newest write at or below its boundary its writers were told was written
        let mut floor = Floor::NONE;
        for write in &truth.acked {
            if write.stripe == stripe_ref
                && write.blocks.contains(&block)
                && write.label <= snap.boundary
                && !truth.lost(write.stripe, write.label, write.step, completed)
            {
                floor.raise(write.label, write.discard);
            }
        }
        if !floor.met_at(truth, stripe_ref, label, Some(snap.boundary), step) {
            first.note(step, || {
                format!(
                    "snapshot {} of volume {} read block {} of {stripe_ref} as {label}, older than {} at or below its boundary {}",
                    snapshot.0,
                    volume.0,
                    block.0,
                    floor.describe(),
                    snap.boundary
                )
            });
        }
        // and every read of a block of it returns the same
        match seen.get(&(volume, snapshot, stripe, block)) {
            Some(before) if *before != label => {
                let before = *before;
                first.note(step, || {
                    format!(
                        "snapshot {} of volume {} read block {} of {stripe_ref} as {label} after reading it as {before}",
                        snapshot.0, volume.0, block.0
                    )
                });
            }
            Some(_) => {}
            None => {
                seen.insert((volume, snapshot, stripe, block), label);
            }
        }
    }
    first.done()
}

/// P34: a discarded block reads zeros, and a stripe written after a whole discard never shows its
/// former blocks
///
/// A read asked after a discard of its stripe was acknowledged returns zeros or a label above the
/// discard's.
///
/// # Arguments
///
/// * `truth` - The ground truth
pub fn p34(truth: &Truth) -> Option<Violation> {
    let mut first = First::new(Property::P34);
    for read in reads(truth) {
        if read.label.is_absent() {
            continue;
        }
        for discard in truth.acked.iter().filter(|write| {
            write.discard
                && write.stripe == read.stripe
                && write.step < read.invoke
                && !truth.lost(write.stripe, write.label, write.step, read.invoke)
        }) {
            if read.label < discard.label {
                first.note(read.complete, || {
                    format!(
                        "writer {} read block {} of {} as {}, from before the discard {} acknowledged before it",
                        read.writer.0, read.block.0, read.stripe, read.label, discard.label
                    )
                });
            }
        }
    }
    first.done()
}
