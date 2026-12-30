//! What a run exercised: a count of each kind of thing that happened
//!
//! A model whose generator never reaches a takeover's completion or a move's switch checks nothing
//! about them, so the counts are kept beside the history and a test holds each above zero across a
//! block of seeds.

use serde::{Deserialize, Serialize};

/// Counts of what happened in a run
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeCoverage {
    /// Writes acknowledged to their host
    pub writes_acked: u32,
    /// Writes acknowledged with a position excused by a mark
    pub writes_acked_past_a_mark: u32,
    /// Reads served from the writer's buffer
    pub reads_from_buffer: u32,
    /// Reads served by a slice
    pub reads_from_slice: u32,
    /// Reads a slice refused, which the writer took elsewhere
    pub reads_refused: u32,
    /// Positions marked missed
    pub marks: u32,
    /// Marks of a write-back position's restart
    pub restart_marks: u32,
    /// Tracts made dirty
    pub tracts_marked: u32,
    /// Tracts cleared
    pub tracts_cleared: u32,
    /// Attaches committed
    pub attaches: u32,
    /// Takeovers committed
    pub takeovers: u32,
    /// Takeovers whose every dirty tract was reconciled
    pub takeovers_completed: u32,
    /// Groups barred below a writer number
    pub groups_barred: u32,
    /// Slices that raised a bar
    pub bars_raised: u32,
    /// Lane requests refused `Barred`
    pub barred_refusals: u32,
    /// Lane writes refused `Placement`
    pub placement_refusals: u32,
    /// First touches finished
    pub first_touches: u32,
    /// Copies a first touch laid
    pub touch_copies: u32,
    /// Writers that learned they are superseded
    pub writers_barred: u32,
    /// Epochs installed at slices
    pub installs: u32,
    /// Moves switched
    pub moves_switched: u32,
    /// Moves aborted
    pub moves_aborted: u32,
    /// Rebuilds committed
    pub rebuilds: u32,
    /// Rebuilds whose commit was refused
    pub rebuilds_refused: u32,
    /// Groups recovered once every position restarted
    pub recoveries: u32,
    /// Snapshots named
    pub snapshots: u32,
    /// Snapshots completed
    pub snapshots_completed: u32,
    /// Snapshot reads answered by a slice
    pub snapshot_reads: u32,
    /// FLUSHes completed
    pub flushes: u32,
    /// Whole-stripe discards acknowledged
    pub discards: u32,
    /// Lane writes superseded by a later discard
    pub superseded: u32,
    /// Detaches committed
    pub detaches: u32,
    /// Node crashes
    pub crashes: u32,
    /// Node restarts
    pub restarts: u32,
    /// Writer processes that died
    pub writer_crashes: u32,
    /// Partitions
    pub partitions: u32,
    /// Heals
    pub heals: u32,
}

impl VolumeCoverage {
    /// Every count, by name, in declaration order
    pub fn counts(&self) -> Vec<(&'static str, u32)> {
        vec![
            ("writes_acked", self.writes_acked),
            ("writes_acked_past_a_mark", self.writes_acked_past_a_mark),
            ("reads_from_buffer", self.reads_from_buffer),
            ("reads_from_slice", self.reads_from_slice),
            ("reads_refused", self.reads_refused),
            ("marks", self.marks),
            ("restart_marks", self.restart_marks),
            ("tracts_marked", self.tracts_marked),
            ("tracts_cleared", self.tracts_cleared),
            ("attaches", self.attaches),
            ("takeovers", self.takeovers),
            ("takeovers_completed", self.takeovers_completed),
            ("groups_barred", self.groups_barred),
            ("bars_raised", self.bars_raised),
            ("barred_refusals", self.barred_refusals),
            ("placement_refusals", self.placement_refusals),
            ("first_touches", self.first_touches),
            ("touch_copies", self.touch_copies),
            ("writers_barred", self.writers_barred),
            ("installs", self.installs),
            ("moves_switched", self.moves_switched),
            ("moves_aborted", self.moves_aborted),
            ("rebuilds", self.rebuilds),
            ("rebuilds_refused", self.rebuilds_refused),
            ("recoveries", self.recoveries),
            ("snapshots", self.snapshots),
            ("snapshots_completed", self.snapshots_completed),
            ("snapshot_reads", self.snapshot_reads),
            ("flushes", self.flushes),
            ("discards", self.discards),
            ("superseded", self.superseded),
            ("detaches", self.detaches),
            ("crashes", self.crashes),
            ("restarts", self.restarts),
            ("writer_crashes", self.writer_crashes),
            ("partitions", self.partitions),
            ("heals", self.heals),
        ]
    }

    /// Add another run's counts to these
    ///
    /// # Arguments
    ///
    /// * `other` - The other run's
    pub fn add(&mut self, other: &VolumeCoverage) {
        // every count is a plain sum
        self.writes_acked += other.writes_acked;
        self.writes_acked_past_a_mark += other.writes_acked_past_a_mark;
        self.reads_from_buffer += other.reads_from_buffer;
        self.reads_from_slice += other.reads_from_slice;
        self.reads_refused += other.reads_refused;
        self.marks += other.marks;
        self.restart_marks += other.restart_marks;
        self.tracts_marked += other.tracts_marked;
        self.tracts_cleared += other.tracts_cleared;
        self.attaches += other.attaches;
        self.takeovers += other.takeovers;
        self.takeovers_completed += other.takeovers_completed;
        self.groups_barred += other.groups_barred;
        self.bars_raised += other.bars_raised;
        self.barred_refusals += other.barred_refusals;
        self.placement_refusals += other.placement_refusals;
        self.first_touches += other.first_touches;
        self.touch_copies += other.touch_copies;
        self.writers_barred += other.writers_barred;
        self.installs += other.installs;
        self.moves_switched += other.moves_switched;
        self.moves_aborted += other.moves_aborted;
        self.rebuilds += other.rebuilds;
        self.rebuilds_refused += other.rebuilds_refused;
        self.recoveries += other.recoveries;
        self.snapshots += other.snapshots;
        self.snapshots_completed += other.snapshots_completed;
        self.snapshot_reads += other.snapshot_reads;
        self.flushes += other.flushes;
        self.discards += other.discards;
        self.superseded += other.superseded;
        self.detaches += other.detaches;
        self.crashes += other.crashes;
        self.restarts += other.restarts;
        self.writer_crashes += other.writer_crashes;
        self.partitions += other.partitions;
        self.heals += other.heals;
    }

    /// The names of the counts still at zero
    pub fn missing(&self) -> Vec<&'static str> {
        self.counts()
            .into_iter()
            .filter(|(_, count)| *count == 0)
            .map(|(name, _)| name)
            .collect()
    }
}
