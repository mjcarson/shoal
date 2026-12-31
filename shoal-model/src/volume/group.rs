//! The stripe table's tablet groups: placement groups' state, their marks, and every volume's bar
//!
//! A placement group's state is its tablet group's: its epoch, its positions, a move in flight
//! ([F88](../../../docs/src/features/recovery-and-moves.md)), and for the lane the positions marked
//! missed, each mark a group's and not a stripe's
//! ([W17](../../../docs/src/future-work/volumes/writer-lane.md#a-position-that-does-not-answer)).
//! Every tablet group of the stripe table also keeps a bar for each volume ever taken over by force,
//! below which it commits no lane command
//! ([W18](../../../docs/src/future-work/volumes/attach-and-takeover.md#the-three-bars)), and no
//! rebuild whose copies carried a lower writer number, so no slice is brought current below it. A
//! rebuild begins by moving the epoch and flagging its position, which every writer then waits on,
//! and commits only at the epoch its begin moved to, so no write is acknowledged past the position
//! once the rebuild's sources have installed it
//! ([W20](../../../docs/src/future-work/volumes/placement-under-a-writer.md#rebuilding-a-marked-position)).
//! A recovery of a group whose every position restarted begins alike, moving the epoch and flagging
//! nothing, since no position is current to acknowledge on, and lifts its marks only at the epoch its
//! begin moved to, so a writer whose view kept a restart mark the recovery lifts is refused at every
//! position once the recovery has installed the epoch there
//! ([W17](../../../docs/src/future-work/volumes/writer-lane.md#durability)).
//! Like the volume row's, each group is an atomic object read strongly and not modelled again.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::volume::ids::{Epoch, Label, PgIx, Pos, SliceId, VolumeIx, WriterNo};

/// A move of one position in flight: the old slice and the arrival both hold the position
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Moving {
    /// The position that moves
    pub pos: Pos,
    /// The slice it moves to
    pub to: SliceId,
}

/// A position marked missed
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Mark {
    /// For each volume, the label from which the position may lack its writes
    #[serde(with = "crate::volume::pairs")]
    pub since: BTreeMap<VolumeIx, Label>,
    /// Whether every mark merged into this one was of a write-back position's restart, which a
    /// recovery of every position may lift ([W17](../../../docs/src/future-work/volumes/writer-lane.md#durability))
    pub restarted: bool,
    /// Whether a rebuild has begun on the position at the group's epoch: a writer waits on it for
    /// every write as on a current position, though nothing reads it, until the rebuild commits or a
    /// later mark gives it up
    /// ([W20](../../../docs/src/future-work/volumes/placement-under-a-writer.md#rebuilding-a-marked-position)).
    /// A recovery's begin flags none of its positions: none is current, so no writer that reads the
    /// begun state acknowledges anything until the recovery commits
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rebuilding: bool,
}

/// A placement group's state, as its tablet group holds it
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PgState {
    /// The epoch, moved by every move's begin, switch and abort, and by every rebuild's and recovery's
    /// begin
    pub epoch: Epoch,
    /// The slice each position is on
    pub positions: Vec<SliceId>,
    /// The move in flight, if any
    pub moving: Option<Moving>,
    /// The positions marked missed
    #[serde(with = "crate::volume::pairs")]
    pub marks: BTreeMap<Pos, Mark>,
    /// Each position's mark version, moved by every mark that changes it; a rebuild's commit is
    /// conditioned on it ([W20](../../../docs/src/future-work/volumes/placement-under-a-writer.md#rebuilding-a-marked-position))
    pub versions: Vec<u32>,
}

impl PgState {
    /// A placement group on its first positions, at epoch zero, nothing marked
    ///
    /// # Arguments
    ///
    /// * `positions` - The slice of each position
    pub fn new(positions: Vec<SliceId>) -> Self {
        let width = positions.len();
        Self {
            epoch: Epoch(0),
            positions,
            moving: None,
            marks: BTreeMap::new(),
            versions: vec![0; width],
        }
    }

    /// Every position, in order
    pub fn pos_ids(&self) -> Vec<Pos> {
        (0..self.positions.len()).map(|pos| Pos(pos as u8)).collect()
    }

    /// Whether a position is current: not marked missed
    ///
    /// # Arguments
    ///
    /// * `pos` - The position
    pub fn current(&self, pos: Pos) -> bool {
        !self.marks.contains_key(&pos)
    }

    /// Whether a position's rebuild has begun: it is marked, and its mark is flagged rebuilding
    ///
    /// # Arguments
    ///
    /// * `pos` - The position
    pub fn rebuilding(&self, pos: Pos) -> bool {
        self.marks.get(&pos).is_some_and(|mark| mark.rebuilding)
    }

    /// Whether a writer waits on a position for a write: it is current, or its rebuild has begun
    ///
    /// # Arguments
    ///
    /// * `pos` - The position
    pub fn awaited(&self, pos: Pos) -> bool {
        self.current(pos) || self.rebuilding(pos)
    }

    /// The slices that hold a position: its slice, and its arrival while it moves
    ///
    /// # Arguments
    ///
    /// * `pos` - The position
    pub fn slices(&self, pos: Pos) -> Vec<SliceId> {
        let mut slices = vec![self.positions[usize::from(pos.0)]];
        // a moving position is held by both its slices until the switch
        if let Some(moving) = self.moving {
            if moving.pos == pos {
                slices.push(moving.to);
            }
        }
        slices
    }

    /// Every slice a write to the group goes to
    pub fn all_slices(&self) -> Vec<SliceId> {
        self.pos_ids().into_iter().flat_map(|pos| self.slices(pos)).collect()
    }

    /// The position a slice holds in this group, as its slice or as an arrival
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    pub fn pos_of(&self, slice: SliceId) -> Option<Pos> {
        self.pos_ids()
            .into_iter()
            .find(|pos| self.slices(*pos).contains(&slice))
    }

    /// Whether a slice is told marked by this state: it holds a marked position
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    pub fn marks_slice(&self, slice: SliceId) -> bool {
        self.pos_of(slice).is_some_and(|pos| !self.current(pos))
    }

    /// Whether a recovery naming some positions may begin on this state, or has begun: no position is
    /// current, and every position it names is marked for a restart at the version it read
    ///
    /// # Arguments
    ///
    /// * `positions` - Each position the recovery names, with the mark version it read
    pub fn recoverable(&self, positions: &[(Pos, u32)]) -> bool {
        // nothing current, so no writer that reads the state acknowledges a write until the recovery
        // commits
        let none_current = self.pos_ids().into_iter().all(|pos| !self.current(pos));
        // and every named position still marked for its restart, at the version the recovery read
        let marked = positions.iter().all(|(pos, version)| {
            self.versions.get(usize::from(pos.0)) == Some(version)
                && self.marks.get(pos).is_some_and(|mark| mark.restarted)
        });
        !positions.is_empty() && none_current && marked
    }
}

/// A tablet group of the stripe table: the placement groups it keeps, and every volume's bar
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct GroupState {
    /// How many changes the group has committed, so a reader keeps the newer of two states
    pub version: u32,
    /// The placement groups it keeps
    #[serde(with = "crate::volume::pairs")]
    pub pgs: BTreeMap<PgIx, PgState>,
    /// Each volume's bar: a lane command of a writer below it is refused
    #[serde(with = "crate::volume::pairs")]
    pub bars: BTreeMap<VolumeIx, WriterNo>,
}

impl GroupState {
    /// A volume's bar, zero for a volume never barred
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    pub fn bar(&self, volume: VolumeIx) -> WriterNo {
        self.bars.get(&volume).copied().unwrap_or_default()
    }

    /// A placement group's state
    ///
    /// # Arguments
    ///
    /// * `pg` - The placement group, which this tablet group must keep
    pub fn pg(&self, pg: PgIx) -> &PgState {
        &self.pgs[&pg]
    }
}

/// What a tablet group of the stripe table is asked to commit
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupCommand {
    /// Bar a volume below a writer number: a forced takeover's, in every group before anything else
    Bar {
        /// The volume
        volume: VolumeIx,
        /// The new writer's number; every writer below it is refused
        below: WriterNo,
    },
    /// Mark a position missed, a lane command conditioned on the bar, the epoch, and every position
    /// its proposer relies on still being current
    /// ([W17](../../../docs/src/future-work/volumes/writer-lane.md#a-position-that-does-not-answer))
    Mark {
        /// The volume whose writer asks
        volume: VolumeIx,
        /// The writer number of the writer asking
        writer: WriterNo,
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
        /// The label from which it may lack the volume's writes
        since: Label,
        /// The epoch the writer last read
        epoch: Epoch,
        /// Whether it is a write-back position's restart
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        restarted: bool,
        /// The positions its proposer relies on, each to be current when it commits: a straggler's
        /// holders, or the positions a first touch adopts from; a restart's mark relies on none, since
        /// a group whose every position restarted is recovered from its last flush
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        relies: Vec<Pos>,
    },
    /// A rebuild begins on a marked position, conditioned on the mark's version, the epoch and another
    /// position being current: the epoch moves and the position is flagged rebuilding, so a writer
    /// that reads the new state waits on it, and one that has not is refused at every holder once the
    /// rebuild has installed the epoch there
    RebuildBegin {
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
        /// The mark version the rebuild read
        version: u32,
        /// The epoch the rebuild read
        epoch: Epoch,
    },
    /// A rebuild commits a marked position current, conditioned on the mark's version, on the epoch
    /// its begin moved to with the position still rebuilding, and on each volume's bar being at most
    /// the writer number the rebuild's copies carried
    RebuildCommit {
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
        /// The mark version the rebuild read
        version: u32,
        /// The epoch the rebuild's begin moved to
        epoch: Epoch,
        /// The writer number each volume's copies carried, to which each raised its target's bar:
        /// a bar above it refuses the commit, so a rebuild that read the row before a takeover never
        /// brings a slice current below the group's bar
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "crate::volume::pairs")]
        writers: BTreeMap<VolumeIx, WriterNo>,
    },
    /// A recovery begins on a group whose every position restarted under write-back, conditioned on the
    /// epoch, no move in flight, no position current and every position it names marked for a restart
    /// at the version it read: the epoch moves, so a writer whose view kept a restart mark the recovery
    /// lifts is refused at every position once the recovery has installed the epoch there
    /// ([W17](../../../docs/src/future-work/volumes/writer-lane.md#durability))
    RecoverBegin {
        /// The placement group
        pg: PgIx,
        /// Each position to recover, with the mark version the recovery read
        positions: Vec<(Pos, u32)>,
        /// The epoch the recovery read
        epoch: Epoch,
    },
    /// Every position restarted under write-back: lift the marks of those that are back, conditioned
    /// on the epoch the recovery's begin moved to, and as a rebuild's commit is on each mark version
    /// and each volume's bar
    RecoverAll {
        /// The placement group
        pg: PgIx,
        /// Each position recovered, with the mark version the recovery read
        positions: Vec<(Pos, u32)>,
        /// The epoch the recovery's begin moved to
        epoch: Epoch,
        /// The writer number each volume's copies carried, as a rebuild's commit names it
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "crate::volume::pairs")]
        writers: BTreeMap<VolumeIx, WriterNo>,
    },
    /// Begin a move of a position to another slice
    MoveBegin {
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
        /// The arrival
        to: SliceId,
        /// The epoch the mover read
        epoch: Epoch,
    },
    /// Switch a move: the arrival holds the position from here on
    MoveSwitch {
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
        /// The arrival
        to: SliceId,
        /// The epoch the move began at
        epoch: Epoch,
    },
    /// Abort a move: the old slice keeps the position
    MoveAbort {
        /// The placement group
        pg: PgIx,
        /// The position
        pos: Pos,
        /// The arrival
        to: SliceId,
        /// The epoch the move began at
        epoch: Epoch,
    },
}

/// A tablet group of the stripe table: every state it has committed, in order
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TabletGroup {
    /// Each committed state, the first the pool as bootstrapped
    pub history: Vec<GroupState>,
}

impl TabletGroup {
    /// A group keeping some placement groups at their first positions
    ///
    /// # Arguments
    ///
    /// * `pgs` - Each placement group it keeps, with its first positions
    pub fn new(pgs: Vec<(PgIx, Vec<SliceId>)>) -> Self {
        let pgs = pgs
            .into_iter()
            .map(|(pg, positions)| (pg, PgState::new(positions)))
            .collect();
        Self {
            history: vec![GroupState {
                version: 0,
                pgs,
                bars: BTreeMap::new(),
            }],
        }
    }

    /// The latest committed state, which a strong read answers with
    pub fn latest(&self) -> &GroupState {
        self.history.last().expect("a group always has its first state")
    }

    /// Decide a command against the latest state, committing it if its condition holds
    ///
    /// A command whose effect the group already has is committed again without a change, so a
    /// proposal delivered twice is answered alike both times.
    ///
    /// # Arguments
    ///
    /// * `cmd` - The command
    pub fn propose(&mut self, cmd: &GroupCommand) -> (bool, GroupState) {
        let latest = self.latest().clone();
        let mut next = latest.clone();
        // whether the command's condition holds, and whether it changes anything
        let (holds, changes) = match cmd {
            GroupCommand::Bar { volume, below } => {
                // a bar only rises
                let raise = *below > latest.bar(*volume);
                if raise {
                    next.bars.insert(*volume, *below);
                }
                (true, raise)
            }
            GroupCommand::Mark {
                volume,
                writer,
                pg,
                pos,
                since,
                epoch,
                restarted,
                relies,
            } => match next.pgs.get_mut(pg) {
                // no lane command of a writer below the bar commits, nor one at another epoch
                Some(state)
                    if *writer >= latest.bar(*volume)
                        && *epoch == state.epoch
                        && usize::from(pos.0) < state.positions.len() =>
                {
                    // whether the mark would change the position: a mark already there keeps the
                    // earliest label of each volume, loses its restart once a missed mark lands, and
                    // gives up a rebuild begun on it
                    let changes = match state.marks.get(pos) {
                        Some(mark) => {
                            mark.since.get(volume).is_none_or(|old| *since < *old)
                                || (mark.restarted && !*restarted)
                                || mark.rebuilding
                        }
                        None => true,
                    };
                    // a mark that changes the group commits only while every position its proposer
                    // relies on is current, so marks proposed from views gone stale never leave the
                    // group without a current position to rebuild from
                    let relied = relies.iter().all(|relied| state.current(*relied));
                    if changes && relied {
                        match state.marks.get_mut(pos) {
                            Some(mark) => {
                                // a mark already there keeps the earliest label of each volume
                                if mark.since.get(volume).is_none_or(|old| *since < *old) {
                                    mark.since.insert(*volume, *since);
                                }
                                // and is a restart's no longer once a missed mark lands on it
                                if !*restarted {
                                    mark.restarted = false;
                                }
                                // a rebuild begun on it is given up: writers stop waiting on the
                                // position, and the version this mark moves refuses its commit
                                mark.rebuilding = false;
                            }
                            None => {
                                state.marks.insert(
                                    *pos,
                                    Mark {
                                        since: BTreeMap::from([(*volume, *since)]),
                                        restarted: *restarted,
                                        rebuilding: false,
                                    },
                                );
                            }
                        }
                        // every mark that changes the position moves its version
                        state.versions[usize::from(pos.0)] += 1;
                    }
                    // a mark that changes nothing is this mark answered again, whatever else moved
                    (!changes || relied, changes && relied)
                }
                _ => (false, false),
            },
            GroupCommand::RebuildBegin { pg, pos, version, epoch } => match next.pgs.get_mut(pg) {
                // begun already by this proposal: the epoch it moved to, the position still rebuilding
                Some(state)
                    if state.epoch == epoch.next()
                        && state.rebuilding(*pos)
                        && state.versions.get(usize::from(pos.0)) == Some(version) =>
                {
                    (true, false)
                }
                // a marked position at the version and epoch the rebuild read, no move in flight,
                // and another position current to copy from
                Some(state)
                    if *epoch == state.epoch
                        && state.moving.is_none()
                        && state.versions.get(usize::from(pos.0)) == Some(version)
                        && state.marks.contains_key(pos)
                        && state.pos_ids().into_iter().any(|other| other != *pos && state.current(other)) =>
                {
                    // writers wait on the position from here, and the epoch moves so that one which
                    // has not read this state is refused at every holder the rebuild installs it at
                    state.marks.get_mut(pos).expect("just found").rebuilding = true;
                    state.epoch = state.epoch.next();
                    (true, true)
                }
                _ => (false, false),
            },
            GroupCommand::RebuildCommit {
                pg,
                pos,
                version,
                epoch,
                writers,
            } => match next.pgs.get_mut(pg) {
                // no rebuild commits but at the epoch its begin moved to, the position still waited
                // on, nor while a volume's bar is above the number its copies carried
                Some(state)
                    if *epoch == state.epoch
                        && state.versions.get(usize::from(pos.0)) == Some(version)
                        && state.marks.get(pos).is_none_or(|mark| mark.rebuilding)
                        && writers.iter().all(|(volume, writer)| latest.bar(*volume) <= *writer) =>
                {
                    // committed current; a position no longer marked at the same version is this
                    // commit answered again
                    let changes = state.marks.remove(pos).is_some();
                    (true, changes)
                }
                _ => (false, false),
            },
            GroupCommand::RecoverBegin { pg, positions, epoch } => match next.pgs.get_mut(pg) {
                // begun already by this proposal: the epoch it moved to, every position as it read them
                Some(state) if state.epoch == epoch.next() && state.moving.is_none() && state.recoverable(positions) => {
                    (true, false)
                }
                // the epoch the recovery read, no move in flight, nothing current, and every position it
                // names marked for a restart at the version it read
                Some(state) if *epoch == state.epoch && state.moving.is_none() && state.recoverable(positions) => {
                    // the epoch moves, so a writer whose view is older is refused at every position the
                    // recovery installs it at; nothing is flagged, as nothing is current to acknowledge on
                    state.epoch = state.epoch.next();
                    (true, true)
                }
                _ => (false, false),
            },
            GroupCommand::RecoverAll {
                pg,
                positions,
                epoch,
                writers,
            } => match next.pgs.get_mut(pg) {
                // nor a recovery but at the epoch its begin moved to, whose copies raised every recovered
                // slice's bar alike
                Some(state)
                    if *epoch == state.epoch
                        && positions.iter().all(|(pos, version)| {
                            state.versions.get(usize::from(pos.0)) == Some(version)
                                && state.marks.get(pos).is_none_or(|mark| mark.restarted)
                        })
                        && writers.iter().all(|(volume, writer)| latest.bar(*volume) <= *writer) =>
                {
                    let mut changes = false;
                    // lift every recovered position's restart mark
                    for (pos, _) in positions {
                        changes |= state.marks.remove(pos).is_some();
                    }
                    (true, changes)
                }
                _ => (false, false),
            },
            GroupCommand::MoveBegin { pg, pos, to, epoch } => match next.pgs.get_mut(pg) {
                Some(state) if state.moving == Some(Moving { pos: *pos, to: *to }) && state.epoch == epoch.next() => {
                    // begun already by this proposal
                    (true, false)
                }
                Some(state)
                    if *epoch == state.epoch
                        && state.moving.is_none()
                        && !state.positions.contains(to)
                        && usize::from(pos.0) < state.positions.len() =>
                {
                    state.moving = Some(Moving { pos: *pos, to: *to });
                    state.epoch = state.epoch.next();
                    (true, true)
                }
                _ => (false, false),
            },
            GroupCommand::MoveSwitch { pg, pos, to, epoch } => match next.pgs.get_mut(pg) {
                Some(state)
                    if state.moving.is_none()
                        && state.positions.get(usize::from(pos.0)) == Some(to)
                        && state.epoch == epoch.next() =>
                {
                    (true, false)
                }
                Some(state)
                    if *epoch == state.epoch && state.moving == Some(Moving { pos: *pos, to: *to }) =>
                {
                    // the arrival holds the position, with whatever mark the position had
                    state.positions[usize::from(pos.0)] = *to;
                    state.moving = None;
                    state.epoch = state.epoch.next();
                    (true, true)
                }
                _ => (false, false),
            },
            GroupCommand::MoveAbort { pg, pos, to, epoch } => match next.pgs.get_mut(pg) {
                Some(state)
                    if state.moving.is_none()
                        && state.positions.get(usize::from(pos.0)) != Some(to)
                        && state.epoch == epoch.next() =>
                {
                    (true, false)
                }
                Some(state)
                    if *epoch == state.epoch && state.moving == Some(Moving { pos: *pos, to: *to }) =>
                {
                    state.moving = None;
                    state.epoch = state.epoch.next();
                    (true, true)
                }
                _ => (false, false),
            },
        };
        // a change is committed as a new state; a refusal and an answer again change nothing
        if holds && changes {
            // every change moves the version
            next.version = latest.version + 1;
            self.history.push(next.clone());
            (true, next)
        } else {
            (holds, latest)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::volume::ids::PgIx;

    /// A group keeping one placement group on slices 0 to 2
    fn group() -> TabletGroup {
        TabletGroup::new(vec![(PgIx(0), vec![SliceId(0), SliceId(1), SliceId(2)])])
    }

    /// A mark of position 2 by a writer, at an epoch
    fn mark(writer: u32, epoch: u32) -> GroupCommand {
        GroupCommand::Mark {
            volume: VolumeIx(0),
            writer: WriterNo(writer),
            pg: PgIx(0),
            pos: Pos(2),
            since: Label::new(writer, 5),
            epoch: Epoch(epoch),
            restarted: false,
            relies: Vec::new(),
        }
    }

    /// A group refuses a mark below its bar for the volume, and one at another epoch
    #[test]
    fn a_group_refuses_a_mark_below_its_bar_or_at_another_epoch() {
        let mut group = group();
        // the bar rises to 8, and a lower bar never lowers it
        assert!(group.propose(&GroupCommand::Bar { volume: VolumeIx(0), below: WriterNo(8) }).0);
        assert!(group.propose(&GroupCommand::Bar { volume: VolumeIx(0), below: WriterNo(3) }).0);
        assert_eq!(group.latest().bar(VolumeIx(0)), WriterNo(8));
        // writer 7's mark is refused, writer 8's at another epoch too, and at the epoch it commits
        assert!(!group.propose(&mark(7, 0)).0);
        assert!(!group.propose(&mark(8, 1)).0);
        let (ok, state) = group.propose(&mark(8, 0));
        assert!(ok);
        assert!(!state.pg(PgIx(0)).current(Pos(2)));
        // a bar is per volume: another volume's writer 1 may still mark
        let other = GroupCommand::Mark {
            volume: VolumeIx(1),
            writer: WriterNo(1),
            pg: PgIx(0),
            pos: Pos(1),
            since: Label::new(1, 1),
            epoch: Epoch(0),
            restarted: false,
            relies: Vec::new(),
        };
        assert!(group.propose(&other).0);
    }

    /// Begin a rebuild of a position of placement group 0 at the group's latest mark version and
    /// epoch, returning the version and the epoch its commit names
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `pos` - The position
    fn begin(group: &mut TabletGroup, pos: u8) -> (u32, Epoch) {
        // the version and epoch the rebuild reads
        let state = group.latest().pg(PgIx(0)).clone();
        let version = state.versions[usize::from(pos)];
        let cmd = GroupCommand::RebuildBegin { pg: PgIx(0), pos: Pos(pos), version, epoch: state.epoch };
        assert!(group.propose(&cmd).0, "the rebuild of position {pos} begins");
        // the commit names the epoch the begin moved to
        (version, state.epoch.next())
    }

    /// A rebuild begins on a marked position at the version and epoch it read, moving the epoch and
    /// flagging the position, and commits only at the epoch its begin moved to
    #[test]
    fn a_rebuild_begins_by_moving_the_epoch() {
        let mut group = group();
        // a rebuild's begin of position 2 at a version and an epoch
        let begin_at = |version: u32, epoch: u32| GroupCommand::RebuildBegin {
            pg: PgIx(0),
            pos: Pos(2),
            version,
            epoch: Epoch(epoch),
        };
        // a position not marked has no rebuild to begin
        assert!(!group.propose(&begin_at(0, 0)).0);
        assert!(group.propose(&mark(1, 0)).0);
        let version = group.latest().pg(PgIx(0)).versions[2];
        // nor does one at another version or epoch than the group's
        assert!(!group.propose(&begin_at(version + 1, 0)).0);
        assert!(!group.propose(&begin_at(version, 1)).0);
        // a commit with no begin is refused, since no writer waited on the position
        let commit = |epoch: u32| GroupCommand::RebuildCommit {
            pg: PgIx(0),
            pos: Pos(2),
            version,
            epoch: Epoch(epoch),
            writers: BTreeMap::new(),
        };
        assert!(!group.propose(&commit(0)).0);
        // the begin moves the epoch and flags the position, waited on and still not current
        assert!(group.propose(&begin_at(version, 0)).0);
        let state = group.latest().pg(PgIx(0)).clone();
        assert_eq!(state.epoch, Epoch(1));
        assert!(state.rebuilding(Pos(2)) && state.awaited(Pos(2)) && !state.current(Pos(2)));
        assert_eq!(state.versions[2], version);
        // delivered again it is answered alike, and changes nothing
        let before = group.history.len();
        assert!(group.propose(&begin_at(version, 0)).0);
        assert_eq!(group.history.len(), before);
        // a lane command at the epoch before the begin is refused now
        assert!(!group.propose(&mark(1, 0)).0);
        // the commit is refused at the epoch the rebuild read, and commits at the one it moved to
        assert!(!group.propose(&commit(0)).0);
        assert!(group.propose(&commit(1)).0);
        let state = group.latest().pg(PgIx(0)).clone();
        assert!(state.current(Pos(2)) && !state.rebuilding(Pos(2)));
        // and no rebuild begins while a move is in flight
        let move_begin = GroupCommand::MoveBegin { pg: PgIx(0), pos: Pos(0), to: SliceId(5), epoch: Epoch(1) };
        assert!(group.propose(&move_begin).0);
        assert!(group.propose(&mark(1, 2)).0);
        let version = group.latest().pg(PgIx(0)).versions[2];
        assert!(!group.propose(&begin_at(version, 2)).0);
    }

    /// A rebuild's commit is refused once a newer mark moved the position's version, and a mark that
    /// lands on a begun rebuild gives it up
    #[test]
    fn a_rebuild_commit_is_refused_on_a_newer_mark_version() {
        let mut group = group();
        assert!(group.propose(&mark(1, 0)).0);
        let (read, epoch) = begin(&mut group, 2);
        // a second outage's mark of another volume lands between the copy and the commit
        let later = GroupCommand::Mark {
            volume: VolumeIx(1),
            writer: WriterNo(1),
            pg: PgIx(0),
            pos: Pos(2),
            since: Label::new(1, 9),
            epoch,
            restarted: false,
            relies: Vec::new(),
        };
        assert!(group.propose(&later).0);
        // and gives the rebuild up: no writer waits on the position any more
        assert!(!group.latest().pg(PgIx(0)).rebuilding(Pos(2)));
        let commit = |version, epoch| GroupCommand::RebuildCommit {
            pg: PgIx(0),
            pos: Pos(2),
            version,
            epoch,
            writers: BTreeMap::new(),
        };
        assert!(!group.propose(&commit(read, epoch)).0);
        // a rebuild begun again at the version now commits, and once more is answered alike
        let (now, epoch) = begin(&mut group, 2);
        assert!(group.propose(&commit(now, epoch)).0);
        assert!(group.propose(&commit(now, epoch)).0);
        assert!(group.latest().pg(PgIx(0)).current(Pos(2)));
        // the same mark again changes nothing, so it moves no version
        let before = group.history.len();
        assert!(group.propose(&mark(1, epoch.0)).0);
        assert!(group.propose(&mark(1, epoch.0)).0);
        assert_eq!(group.history.len(), before + 1);
    }

    /// A mark that changes the group commits only while every position it relies on is current; a
    /// restart's mark relies on none, and a mark that changes nothing is answered alike
    #[test]
    fn a_group_refuses_a_mark_that_relies_on_a_marked_position() {
        let mut group = group();
        // a mark of a position by a volume's writer at an epoch, relying on some others
        let mark = |volume: u8, pos: u8, relies: &[u8], restarted: bool, epoch: Epoch| GroupCommand::Mark {
            volume: VolumeIx(volume),
            writer: WriterNo(1),
            pg: PgIx(0),
            pos: Pos(pos),
            since: Label::new(1, 5),
            epoch,
            restarted,
            relies: relies.iter().map(|pos| Pos(*pos)).collect(),
        };
        // position 2 is marked while 0 and 1, which the mark relies on, are current
        let first = mark(0, 2, &[0, 1], false, Epoch(0));
        assert!(group.propose(&first).0);
        // a mark of 0 from a view that still shows 2 current is refused, and changes nothing
        let stale = mark(1, 0, &[1, 2], false, Epoch(0));
        let before = group.history.len();
        let (ok, state) = group.propose(&stale);
        assert!(!ok);
        assert!(state.pg(PgIx(0)).current(Pos(0)));
        assert_eq!(group.history.len(), before);
        // the first mark delivered again is answered alike though nothing it relied on moved
        assert!(group.propose(&first).0);
        assert_eq!(group.history.len(), before);
        // once 2 is rebuilt current the same mark, at the epoch the rebuild moved to, commits, leaving
        // 1 and 2 current
        let (version, epoch) = begin(&mut group, 2);
        let rebuilt = GroupCommand::RebuildCommit {
            pg: PgIx(0),
            pos: Pos(2),
            version,
            epoch,
            writers: BTreeMap::new(),
        };
        assert!(group.propose(&rebuilt).0);
        assert!(group.propose(&mark(1, 0, &[1, 2], false, epoch)).0);
        assert!(!group.latest().pg(PgIx(0)).current(Pos(0)));
        // and once 0 is marked, the first mark proposed again is refused: it would change the group
        // and relies on 0
        assert!(!group.propose(&mark(0, 2, &[0, 1], false, epoch)).0);
        // a restart's mark relies on nothing, so every position may be marked by restarts
        assert!(group.propose(&mark(0, 1, &[], true, epoch)).0);
        assert!(group.propose(&mark(0, 2, &[], true, epoch)).0);
        let state = group.latest().pg(PgIx(0)).clone();
        assert!(state.pos_ids().into_iter().all(|pos| !state.current(pos)));
    }

    /// A rebuild's and a recovery's commit are refused while a volume's bar is above the writer number
    /// their copies carried, and commit once a rebuild carries the bar's number
    #[test]
    fn a_rebuild_commit_is_refused_below_the_groups_bar() {
        let mut group = group();
        // position 2 is marked by writer 3, and a takeover bars the volume below 4
        assert!(group.propose(&mark(3, 0)).0);
        assert!(group.propose(&GroupCommand::Bar { volume: VolumeIx(0), below: WriterNo(4) }).0);
        let (version, epoch) = begin(&mut group, 2);
        // a rebuild whose copies carried a volume's writer number, and another volume's
        let commit = |writer: u32, other: u32| GroupCommand::RebuildCommit {
            pg: PgIx(0),
            pos: Pos(2),
            version,
            epoch,
            writers: BTreeMap::from([(VolumeIx(0), WriterNo(writer)), (VolumeIx(1), WriterNo(other))]),
        };
        // a rebuild that read the row before the takeover is refused, and changes nothing
        let before = group.history.len();
        assert!(!group.propose(&commit(3, 1)).0);
        assert_eq!(group.history.len(), before);
        assert!(!group.latest().pg(PgIx(0)).current(Pos(2)));
        // one that carried the new number commits; another volume's lower number, never barred, holds
        assert!(group.propose(&commit(4, 1)).0);
        assert!(group.latest().pg(PgIx(0)).current(Pos(2)));
        // a recovery is held to the bar alike: position 1 is marked for a restart, by writer 4
        let restart = GroupCommand::Mark {
            volume: VolumeIx(0),
            writer: WriterNo(4),
            pg: PgIx(0),
            pos: Pos(1),
            since: Label::new(4, 1),
            epoch,
            restarted: true,
            relies: Vec::new(),
        };
        assert!(group.propose(&restart).0);
        let version = group.latest().pg(PgIx(0)).versions[1];
        let recover = |writer: u32| GroupCommand::RecoverAll {
            pg: PgIx(0),
            positions: vec![(Pos(1), version)],
            epoch,
            writers: BTreeMap::from([(VolumeIx(0), WriterNo(writer))]),
        };
        assert!(!group.propose(&recover(3)).0);
        assert!(!group.latest().pg(PgIx(0)).current(Pos(1)));
        assert!(group.propose(&recover(4)).0);
        assert!(group.latest().pg(PgIx(0)).current(Pos(1)));
    }

    /// A recovery begins on a group with nothing current, at the mark versions and epoch it read, moving
    /// the epoch with nothing flagged, and lifts its restart marks only at the epoch its begin moved to
    #[test]
    fn a_recovery_begins_by_moving_the_epoch() {
        let mut group = group();
        // a restart's mark of a position at an epoch, relying on nothing
        let restart = |pos: u8, epoch: u32| GroupCommand::Mark {
            volume: VolumeIx(0),
            writer: WriterNo(1),
            pg: PgIx(0),
            pos: Pos(pos),
            since: Label::new(1, 3),
            epoch: Epoch(epoch),
            restarted: true,
            relies: Vec::new(),
        };
        // a recovery's begin of some positions at the mark versions a group holds now, at an epoch
        let begin_at = |group: &TabletGroup, positions: &[u8], epoch: u32| {
            let state = group.latest().pg(PgIx(0));
            GroupCommand::RecoverBegin {
                pg: PgIx(0),
                positions: positions.iter().map(|pos| (Pos(*pos), state.versions[usize::from(*pos)])).collect(),
                epoch: Epoch(epoch),
            }
        };
        // no recovery begins while a position is current
        assert!(group.propose(&restart(2, 0)).0);
        let early = begin_at(&group, &[2], 0);
        assert!(!group.propose(&early).0);
        // position 1 is marked missed rather than for a restart, and position 0 restarts too
        let missed = GroupCommand::Mark {
            volume: VolumeIx(0),
            writer: WriterNo(1),
            pg: PgIx(0),
            pos: Pos(1),
            since: Label::new(1, 4),
            epoch: Epoch(0),
            restarted: false,
            relies: Vec::new(),
        };
        assert!(group.propose(&missed).0);
        assert!(group.propose(&restart(0, 0)).0);
        // a begin naming the missed position, at a version not the group's, or at another epoch is refused
        let with_missed = begin_at(&group, &[0, 1, 2], 0);
        assert!(!group.propose(&with_missed).0);
        let stale = GroupCommand::RecoverBegin { pg: PgIx(0), positions: vec![(Pos(0), 0)], epoch: Epoch(0) };
        assert!(!group.propose(&stale).0);
        let later = begin_at(&group, &[0, 2], 1);
        assert!(!group.propose(&later).0);
        // the begin moves the epoch and nothing else: every position still marked, none waited on
        let begin = begin_at(&group, &[0, 2], 0);
        let before = group.latest().pg(PgIx(0)).clone();
        assert!(group.propose(&begin).0);
        let state = group.latest().pg(PgIx(0)).clone();
        assert_eq!(state.epoch, Epoch(1));
        assert_eq!((&state.marks, &state.versions), (&before.marks, &before.versions));
        assert!(state.pos_ids().into_iter().all(|pos| !state.awaited(pos)));
        // delivered again it is answered alike, and changes nothing
        let len = group.history.len();
        assert!(group.propose(&begin).0);
        assert_eq!(group.history.len(), len);
        // a lane command at the epoch before the begin is refused now
        assert!(!group.propose(&restart(1, 0)).0);
        // the recovery's commit is refused at the epoch it read, and lifts the restart marks at the
        // epoch its begin moved to, leaving the missed mark to be rebuilt
        let GroupCommand::RecoverBegin { positions, .. } = begin else {
            unreachable!("just built");
        };
        let recover = |epoch: u32| GroupCommand::RecoverAll {
            pg: PgIx(0),
            positions: positions.clone(),
            epoch: Epoch(epoch),
            writers: BTreeMap::new(),
        };
        assert!(!group.propose(&recover(0)).0);
        assert!(group.propose(&recover(1)).0);
        let state = group.latest().pg(PgIx(0)).clone();
        assert!(state.current(Pos(0)) && state.current(Pos(2)) && !state.current(Pos(1)));
        // and no recovery begins while a move is in flight
        let mut moving = self::group();
        for pos in 0..3 {
            assert!(moving.propose(&restart(pos, 0)).0);
        }
        let move_begin = GroupCommand::MoveBegin { pg: PgIx(0), pos: Pos(0), to: SliceId(5), epoch: Epoch(0) };
        assert!(moving.propose(&move_begin).0);
        let during = begin_at(&moving, &[0, 1, 2], 1);
        assert!(!moving.propose(&during).0);
    }

    /// A move begins, switches and moves the epoch at each, and an abort leaves the old slice
    #[test]
    fn a_move_moves_the_epoch_at_its_begin_and_its_switch() {
        let mut group = group();
        let begin = GroupCommand::MoveBegin { pg: PgIx(0), pos: Pos(0), to: SliceId(5), epoch: Epoch(0) };
        assert!(group.propose(&begin).0);
        assert!(group.propose(&begin).0);
        let state = group.latest().pg(PgIx(0)).clone();
        assert_eq!(state.epoch, Epoch(1));
        assert_eq!(state.slices(Pos(0)), vec![SliceId(0), SliceId(5)]);
        assert_eq!(state.pos_of(SliceId(5)), Some(Pos(0)));
        let switch = GroupCommand::MoveSwitch { pg: PgIx(0), pos: Pos(0), to: SliceId(5), epoch: Epoch(1) };
        assert!(group.propose(&switch).0);
        assert!(group.propose(&switch).0);
        let state = group.latest().pg(PgIx(0)).clone();
        assert_eq!(state.epoch, Epoch(2));
        assert_eq!(state.positions[0], SliceId(5));
        // an abort of the finished move is refused
        let abort = GroupCommand::MoveAbort { pg: PgIx(0), pos: Pos(1), to: SliceId(4), epoch: Epoch(2) };
        assert!(!group.propose(&abort).0);
    }
}
