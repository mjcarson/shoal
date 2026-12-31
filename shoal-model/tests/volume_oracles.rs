//! The volume model's oracles (X23): each fails a history written by hand to break its property
//!
//! Every test writes a history that keeps its property and shows the oracle passes it, then breaks
//! the property in one place and shows the oracle names it, at the step it broke
//! ([W26](../../docs/src/future-work/volumes/model.md#what-it-checks)). The histories are written on
//! `ThreeOnThree`: placement group 0 on slices 0, 2 and 4, stripe 0 in it, and group 0 holding it.

use std::collections::BTreeMap;

use shoal_model::ids::OpId;
use shoal_model::invariants::{Property, Violation};
use shoal_model::volume::group::GroupCommand;
use shoal_model::volume::history::{Fact, Held, OpKind, Outcome, ReadFrom, VolumeHistory};
use shoal_model::volume::ids::{
    AllocCount, BlockIx, Epoch, GroupIx, Label, PgIx, Pos, SliceId, SnapshotIx, StripeIx, StripeRef, Tract, VolumeIx,
    WriterId, WriterNo,
};
use shoal_model::volume::layout::VolumeLayout;
use shoal_model::volume::oracle::{judge, p27, p28, p29, p30, p31, p32, p33, p34, VolumeVerdict};
use shoal_model::volume::progress::judge_progress;
use shoal_model::volume::row::{Durability, RowCommand};
use shoal_model::volume::schedule::VolumeParams;
use shoal_model::volume::truth::Truth;

/// The one volume every history writes
const VOLUME: VolumeIx = VolumeIx(0);

/// A history written by hand, with what every slice holds kept as it is written
struct Hand {
    /// The world it runs in
    params: VolumeParams,
    /// The history so far
    history: VolumeHistory,
    /// The next operation's identity
    next_op: u32,
    /// The row's version after its last commit
    row_version: u32,
    /// What each slice holds of each stripe, written and durable alike
    held: BTreeMap<(u8, u8), Held>,
    /// The step the run ends at: one past the last step written
    end: u64,
}

impl Hand {
    /// A history in which writer process 1 attached the volume at step 1, as writer number 1
    fn attached() -> Self {
        let mut hand = Hand {
            params: VolumeParams::by_hand(VolumeLayout::ThreeOnThree, Durability::WriteThrough),
            history: VolumeHistory::default(),
            next_op: 1,
            row_version: 0,
            held: BTreeMap::new(),
            end: 0,
        };
        hand.row(1, RowCommand::Attach { writer: WriterId(1), version: 0 });
        hand
    }

    /// Record a fact
    ///
    /// # Arguments
    ///
    /// * `step` - When
    /// * `fact` - What happened
    fn fact(&mut self, step: u64, fact: Fact) {
        self.end = self.end.max(step + 1);
        self.history.fact(step, fact);
    }

    /// Commit a change to the volume row
    ///
    /// # Arguments
    ///
    /// * `step` - When
    /// * `cmd` - The change
    fn row(&mut self, step: u64, cmd: RowCommand) {
        self.row_version += 1;
        let version = self.row_version;
        self.fact(step, Fact::RowCommitted { volume: VOLUME, cmd, version });
    }

    /// Writer process `writer` takes the volume over from `from`
    ///
    /// # Arguments
    ///
    /// * `step` - When
    /// * `writer` - The new writer process
    /// * `from` - The attachment it supersedes
    fn takeover(&mut self, step: u64, writer: u8, from: u8) {
        let version = self.row_version;
        self.row(step, RowCommand::Takeover { writer: WriterId(writer), from: WriterId(from), version });
    }

    /// Commit a change to tablet group 0
    ///
    /// # Arguments
    ///
    /// * `step` - When
    /// * `cmd` - The change
    fn group(&mut self, step: u64, cmd: GroupCommand) {
        self.fact(step, Fact::GroupCommitted { group: GroupIx(0), cmd });
    }

    /// An operation asked for, and answered if `answer` says when and how
    ///
    /// # Arguments
    ///
    /// * `kind` - What it asks for
    /// * `invoke` - When it was asked
    /// * `answer` - When it was answered and what it was told, if it was
    fn op(&mut self, kind: OpKind, invoke: u64, answer: Option<(u64, Outcome)>) -> OpId {
        let op = OpId(self.next_op);
        self.next_op += 1;
        self.end = self.end.max(invoke + 1);
        self.history.invoke(op, kind, invoke);
        if let Some((step, outcome)) = answer {
            self.end = self.end.max(step + 1);
            self.history.complete(op, outcome, step);
        }
        op
    }

    /// A slice journals a write or a discard, and holds it at once, written and durable
    ///
    /// # Arguments
    ///
    /// * `step` - When
    /// * `slice` - The slice
    /// * `stripe` - The stripe
    /// * `label` - The write's label
    /// * `alloc` - The count it carried
    /// * `blocks` - The blocks it wrote, none for a discard
    fn lay(&mut self, step: u64, slice: u8, stripe: u8, label: Label, alloc: u32, blocks: &[u8]) {
        let discard = blocks.is_empty();
        let stripe_ref = StripeRef::new(VOLUME, StripeIx(stripe));
        self.fact(
            step,
            Fact::Accepted {
                slice: SliceId(slice),
                stripe: stripe_ref,
                label,
                alloc: AllocCount(alloc),
                blocks: blocks.iter().map(|block| BlockIx(*block)).collect(),
                discard,
            },
        );
        // the slice lays it the way a chunk does: a higher count starts the stripe again
        let held = self.held.entry((slice, stripe)).or_insert_with(Held::empty);
        if AllocCount(alloc) > held.alloc {
            *held = Held { alloc: AllocCount(alloc), ..Held::empty() };
        }
        for block in blocks {
            let index = usize::from(*block);
            held.blocks[index] = held.blocks[index].max(label);
        }
        let held = held.clone();
        self.holds(step, slice, stripe, held);
    }

    /// Say what a slice holds of a stripe, written and durable alike
    ///
    /// # Arguments
    ///
    /// * `step` - When
    /// * `slice` - The slice
    /// * `stripe` - The stripe
    /// * `held` - What it holds
    fn holds(&mut self, step: u64, slice: u8, stripe: u8, held: Held) {
        self.held.insert((slice, stripe), held.clone());
        let stripe = StripeRef::new(VOLUME, StripeIx(stripe));
        self.fact(step, Fact::Holds { slice: SliceId(slice), stripe, written: held.clone(), durable: held });
    }

    /// A host write of blocks of a stripe, journalled by some slices a step after it is asked
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer process asked
    /// * `stripe` - The stripe
    /// * `blocks` - The blocks
    /// * `label` - The label its writer gives it
    /// * `invoke` - When it is asked
    /// * `slices` - The slices that journal it
    /// * `acked` - When it is acknowledged, if it is
    #[allow(clippy::too_many_arguments)]
    fn write(&mut self, writer: u8, stripe: u8, blocks: &[u8], label: Label, invoke: u64, slices: &[u8], acked: Option<u64>) -> OpId {
        let kind = OpKind::Write {
            writer: WriterId(writer),
            volume: VOLUME,
            stripe: StripeIx(stripe),
            blocks: blocks.iter().map(|block| BlockIx(*block)).collect(),
        };
        let op = self.op(kind, invoke, acked.map(|step| (step, Outcome::Written { label })));
        for slice in slices {
            self.lay(invoke + 1, *slice, stripe, label, 0, blocks);
        }
        op
    }

    /// A host read of a block, answered from a slice
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer process asked
    /// * `stripe` - The stripe
    /// * `block` - The block
    /// * `invoke` - When it is asked
    /// * `complete` - When it is answered
    /// * `label` - What it returns
    fn read(&mut self, writer: u8, stripe: u8, block: u8, invoke: u64, complete: u64, label: Label) -> OpId {
        let kind = OpKind::Read { writer: WriterId(writer), volume: VOLUME, stripe: StripeIx(stripe), block: BlockIx(block) };
        let outcome = Outcome::Read { label, from: ReadFrom::Slice(SliceId(0)) };
        self.op(kind, invoke, Some((complete, outcome)))
    }

    /// The ground truth of the history so far
    fn truth(&self) -> Truth<'_> {
        Truth::new(&self.history, &self.params, self.end)
    }

    /// Every oracle's and the progress check's verdict on the history so far
    fn judge(&self) -> VolumeVerdict {
        judge(&self.history, &self.params, self.end)
    }
}

/// The violation an oracle found, which must be of its property, at the step expected
///
/// # Arguments
///
/// * `found` - What the oracle returned
/// * `property` - Its property
/// * `step` - The step the history broke it at
/// * `names` - A piece of the detail it must say
fn broke(found: Option<Violation>, property: Property, step: u64, names: &str) {
    let violation = found.unwrap_or_else(|| panic!("{property:?} was not found"));
    assert_eq!(violation.property, property, "{violation}");
    assert_eq!(violation.step, step, "{violation}");
    assert!(violation.detail.contains(names), "{violation}");
}

/// P27: a write of the superseded writer accepted at a current position after the new writer first
/// touched its stripe breaks the cut, as does one accepted anywhere after the takeover completes and
/// a mark committed below its group's bar
#[test]
fn the_p27_oracle_fails_a_barred_write_accepted_after_first_touch() {
    let stripe = StripeRef::new(VOLUME, StripeIx(0));
    // writer 2 takes over and touches stripe 0, and writer 1's write is accepted before the touch
    let mut hand = Hand::attached();
    hand.takeover(10, 2, 1);
    hand.lay(11, 0, 0, Label::new(1, 5), 0, &[0]);
    hand.fact(12, Fact::Touched { writer: WriterId(2), number: WriterNo(2), stripe });
    assert_eq!(p27(&hand.truth()), None);
    // the same write accepted after the touch is a superseded writer not cut
    let mut late = Hand::attached();
    late.takeover(10, 2, 1);
    late.fact(12, Fact::Touched { writer: WriterId(2), number: WriterNo(2), stripe });
    late.lay(13, 0, 0, Label::new(1, 5), 0, &[0]);
    broke(p27(&late.truth()), Property::P27, 13, "slice 0 accepted write 1.5 at current position 0");
    // after the takeover completes, no slice anywhere takes the old writer
    let mut done = Hand::attached();
    done.takeover(10, 2, 1);
    done.fact(12, Fact::TakeoverComplete { writer: WriterId(2), volume: VOLUME, number: WriterNo(2) });
    done.lay(14, 3, 1, Label::new(1, 6), 0, &[1]);
    broke(p27(&done.truth()), Property::P27, 14, "after writer 2's takeover completed");
    // and a group commits no mark of a writer below its bar
    let mut marked = Hand::attached();
    marked.takeover(10, 2, 1);
    marked.group(11, GroupCommand::Bar { volume: VOLUME, below: WriterNo(2) });
    let mark = GroupCommand::Mark {
        volume: VOLUME,
        writer: WriterNo(1),
        pg: PgIx(0),
        pos: Pos(1),
        since: Label::new(1, 7),
        epoch: Epoch(0),
        restarted: false,
        relies: Vec::new(),
    };
    marked.group(12, mark);
    broke(p27(&marked.truth()), Property::P27, 12, "below volume 0's bar 2");
}

/// P28: a write acknowledged while a current position neither holds it nor is marked is not
/// durable at acknowledgement; one whose missing position is marked by a committed mark is
#[test]
fn the_p28_oracle_fails_an_acknowledgement_with_a_position_neither_holding_nor_marked() {
    // every position holds the write when it is acknowledged
    let mut hand = Hand::attached();
    hand.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
    assert!(hand.judge().holds(), "{:?}", hand.judge());
    // slice 4 is marked missed before the acknowledgement, so two positions holding it suffice
    let mut excused = Hand::attached();
    let mark = GroupCommand::Mark {
        volume: VOLUME,
        writer: WriterNo(1),
        pg: PgIx(0),
        pos: Pos(2),
        since: Label::new(1, 1),
        epoch: Epoch(0),
        restarted: false,
        relies: Vec::new(),
    };
    excused.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2], None);
    excused.group(3, mark);
    let op = OpId(1);
    excused.history.complete(op, Outcome::Written { label: Label::new(1, 1) }, 4);
    assert_eq!(p28(&excused.truth()), None);
    // slice 4 never took it and nothing marked it
    let mut broken = Hand::attached();
    broken.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2], Some(4));
    broke(p28(&broken.truth()), Property::P28, 4, "current position 2 on slice 4 neither holding it nor marked");
    // a write held at acknowledgement and lost after, at a current position, did not survive
    let mut lost = Hand::attached();
    lost.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
    lost.holds(6, 4, 0, Held::empty());
    broke(p28(&lost.truth()), Property::P28, 6, "is not durable at current position 2 on slice 4");
}

/// P29: a writer's read of a block older than a write it had acknowledged returns an older block
#[test]
fn the_p29_oracle_fails_a_read_older_than_an_acknowledged_write() {
    // the read returns the acknowledged write
    let mut hand = Hand::attached();
    hand.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
    hand.read(1, 0, 0, 5, 6, Label::new(1, 1));
    assert!(hand.judge().holds(), "{:?}", hand.judge());
    // a read asked after the acknowledgement returns zeros
    let mut broken = Hand::attached();
    broken.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
    broken.read(1, 0, 0, 5, 6, Label::ABSENT);
    broke(p29(&broken.truth()), Property::P29, 6, "writer 1 read block 0 of v0/s0 as 0.0 after 1.1");
}

/// P30: a stripe with nothing in flight in a clean tract whose current positions differ
#[test]
fn the_p30_oracle_fails_a_quiet_stripe_whose_positions_differ() {
    // a write every position took, its writer barred, and its tract cleared after
    let mut hand = Hand::attached();
    hand.row(2, RowCommand::MarkTract { tract: Tract(0), writer: WriterNo(1) });
    let op = hand.write(1, 0, &[0], Label::new(1, 1), 3, &[0, 2, 4], None);
    hand.history.complete(op, Outcome::Barred, 6);
    hand.row(7, RowCommand::ClearTracts { tracts: vec![Tract(0)], writer: WriterNo(1), version: 2 });
    assert!(hand.judge().holds(), "{:?}", hand.judge());
    // the same write taken by two positions only
    let mut broken = Hand::attached();
    broken.row(2, RowCommand::MarkTract { tract: Tract(0), writer: WriterNo(1) });
    let op = broken.write(1, 0, &[0], Label::new(1, 1), 3, &[0, 2], None);
    broken.history.complete(op, Outcome::Barred, 6);
    broken.row(7, RowCommand::ClearTracts { tracts: vec![Tract(0)], writer: WriterNo(1), version: 2 });
    broke(p30(&broken.truth()), Property::P30, 7, "at position 2 on slice 4");
}

/// P31: the successor's first touch finds a current position lacking a write the old writer had
/// acknowledged, and the successor reads a block older than it
#[test]
fn the_p31_oracle_fails_a_takeover_missing_an_acknowledged_write() {
    let stripe = StripeRef::new(VOLUME, StripeIx(0));
    // writer 2 touches a stripe every position of which holds writer 1's write, and reads it back
    let mut hand = Hand::attached();
    hand.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
    hand.takeover(5, 2, 1);
    hand.fact(6, Fact::Touched { writer: WriterId(2), number: WriterNo(2), stripe });
    hand.read(2, 0, 0, 7, 8, Label::new(1, 1));
    assert!(hand.judge().holds(), "{:?}", hand.judge());
    // slice 4 lost the write before the touch
    let mut lost = Hand::attached();
    lost.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
    lost.holds(5, 4, 0, Held::empty());
    lost.takeover(5, 2, 1);
    lost.fact(6, Fact::Touched { writer: WriterId(2), number: WriterNo(2), stripe });
    broke(p31(&lost.truth()), Property::P31, 6, "current position 2 of v0/s0 on slice 4 lacks write 1.1");
    // writer 2 reads zeros where writer 1 acknowledged a write
    let mut stale = Hand::attached();
    stale.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
    stale.takeover(5, 2, 1);
    stale.read(2, 0, 0, 7, 8, Label::ABSENT);
    broke(p31(&stale.truth()), Property::P31, 8, "older than 1.1 acknowledged before it");
}

/// P32: a write acknowledged during a move missing from the arrival when the move switches
#[test]
fn the_p32_oracle_fails_an_arrival_missing_a_write_acknowledged_during_the_move() {
    let begin = GroupCommand::MoveBegin { pg: PgIx(0), pos: Pos(2), to: SliceId(1), epoch: Epoch(0) };
    let switch = GroupCommand::MoveSwitch { pg: PgIx(0), pos: Pos(2), to: SliceId(1), epoch: Epoch(1) };
    // position 2 moves from slice 4 to slice 1, and the write reaches both
    let mut hand = Hand::attached();
    hand.group(2, begin.clone());
    hand.write(1, 0, &[0], Label::new(1, 1), 3, &[0, 2, 4, 1], Some(5));
    hand.group(6, switch.clone());
    assert!(hand.judge().holds(), "{:?}", hand.judge());
    // the arrival never took it
    let mut broken = Hand::attached();
    broken.group(2, begin);
    broken.write(1, 0, &[0], Label::new(1, 1), 3, &[0, 2, 4], Some(5));
    broken.group(6, switch);
    broke(p32(&broken.truth()), Property::P32, 6, "switched to slice 1 without write 1.1");
}

/// P33: a complete snapshot read past its boundary, or read before it is complete
#[test]
fn the_p33_oracle_fails_a_snapshot_read_past_its_boundary() {
    let read = OpKind::SnapshotRead { volume: VOLUME, snapshot: SnapshotIx(0), stripe: StripeIx(0), block: BlockIx(0) };
    let answer = |label| Outcome::Read { label, from: ReadFrom::Slice(SliceId(0)) };
    // a snapshot at 1.1, complete, read back as 1.1 after a later write
    let snapshot = |hand: &mut Hand| {
        hand.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
        hand.row(5, RowCommand::Snapshot { boundary: Label::new(1, 1), writer: WriterNo(1) });
        hand.row(6, RowCommand::CompleteSnapshot { id: SnapshotIx(0), writer: WriterNo(1) });
        hand.write(1, 0, &[0], Label::new(1, 2), 7, &[0, 2, 4], Some(9));
    };
    let mut hand = Hand::attached();
    snapshot(&mut hand);
    hand.op(read.clone(), 10, Some((11, answer(Label::new(1, 1)))));
    assert!(hand.judge().holds(), "{:?}", hand.judge());
    // the later write read through the snapshot
    let mut past = Hand::attached();
    snapshot(&mut past);
    past.op(read.clone(), 10, Some((11, answer(Label::new(1, 2)))));
    broke(p33(&past.truth()), Property::P33, 11, "as 1.2, past its boundary 1.1");
    // a snapshot read answered before it was complete
    let mut early = Hand::attached();
    early.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
    early.row(5, RowCommand::Snapshot { boundary: Label::new(1, 1), writer: WriterNo(1) });
    early.op(read, 6, Some((7, answer(Label::new(1, 1)))));
    broke(p33(&early.truth()), Property::P33, 7, "before it was complete");
}

/// P34: a read after an acknowledged discard returns the block the discard took away
#[test]
fn the_p34_oracle_fails_a_former_block_read_after_a_discard() {
    // a write, then a whole-stripe discard at the next count, then a read of zeros
    let discard = |hand: &mut Hand| {
        hand.write(1, 0, &[0], Label::new(1, 1), 2, &[0, 2, 4], Some(4));
        let kind = OpKind::Discard { writer: WriterId(1), volume: VOLUME, stripe: StripeIx(0) };
        hand.op(kind, 5, Some((7, Outcome::Written { label: Label::new(1, 2) })));
        for slice in [0, 2, 4] {
            hand.lay(6, slice, 0, Label::new(1, 2), 1, &[]);
        }
    };
    let mut hand = Hand::attached();
    discard(&mut hand);
    hand.read(1, 0, 0, 8, 9, Label::ABSENT);
    assert!(hand.judge().holds(), "{:?}", hand.judge());
    // the read returns the discarded write
    let mut broken = Hand::attached();
    discard(&mut broken);
    broken.read(1, 0, 0, 8, 9, Label::new(1, 1));
    broke(p34(&broken.truth()), Property::P34, 9, "from before the discard 1.2");
}

/// Progress: a write still unanswered a bound after the network healed with every node up
#[test]
fn the_progress_check_fails_a_write_unanswered_after_the_calm() {
    let kind = OpKind::Write { writer: WriterId(1), volume: VOLUME, stripe: StripeIx(0), blocks: vec![BlockIx(0)] };
    // a calm from step 10 with a bound of 20 steps, in a run of 100
    let calm = |hand: &mut Hand| {
        hand.params.calm_from = 10;
        hand.params.progress_bound = 20;
        hand.end = 100;
    };
    // answered by step 30
    let mut hand = Hand::attached();
    calm(&mut hand);
    hand.op(kind.clone(), 2, Some((25, Outcome::Barred)));
    assert_eq!(judge_progress(&hand.truth()), None);
    // never answered
    let mut broken = Hand::attached();
    calm(&mut broken);
    broken.op(kind, 2, None);
    let failure = judge_progress(&broken.truth()).expect("the write is unanswered");
    assert_eq!((failure.bound.as_str(), failure.limit), ("write", 20), "{failure:?}");
}
