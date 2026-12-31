//! Making, saving and replaying volume schedules
//!
//! A schedule is a world's parameters, a policy and a list of events; replaying it is applying the
//! events in order to a fresh world, and nothing else, so a saved schedule reproduces its history on
//! any machine for as long as this model exists. The generator walks a seeded random path through
//! what the world says could happen next, recording each event as it applies it.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::ids::{NodeId, OpId};
use crate::rng::SplitMix64;
use crate::volume::event::{Endpoint, Message, VolumeEvent};
use crate::volume::ids::{HostId, PgIx, Place, Pos, SliceId, SnapshotIx, StripeIx, VolumeIx, WriteNo, WriterId};
use crate::volume::layout::WIDTH;
use crate::volume::world::{VolumeWorld, READER_HOST};
use crate::volume::writer::Phase;
use crate::volume::layout::VolumeLayout;
use crate::volume::policy::VolumePolicy;
use crate::volume::row::Durability;

/// The format of a saved volume schedule; a change that would replay an old file differently moves it
pub const VOLUME_SCHEDULE_FORMAT: u32 = 1;

/// A volume schedule: a world and the events to apply to it, in order
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeSchedule {
    /// The format it was saved in
    pub format: u32,
    /// Its name, which a saved file is named by
    pub name: String,
    /// The seed that generated it, zero for one built by hand
    pub seed: u64,
    /// The world it runs in
    pub params: VolumeParams,
    /// The rules it runs under
    pub policy: VolumePolicy,
    /// The events, in order
    pub events: Vec<VolumeEvent>,
}

/// How often the generator picks each kind of event, among those that could happen
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeWeights {
    /// Deliver a message in flight
    pub deliver: u32,
    /// Drop one
    pub drop: u32,
    /// Deliver one again
    pub duplicate: u32,
    /// A host write
    pub write: u32,
    /// A host read
    pub read: u32,
    /// A host FLUSH
    pub flush: u32,
    /// A host snapshot
    pub snapshot: u32,
    /// A whole-stripe discard
    pub discard: u32,
    /// A detach
    pub detach: u32,
    /// A read of a snapshot by a read-only attachment
    pub snapshot_read: u32,
    /// An attach of a free volume
    pub attach: u32,
    /// A forced takeover
    pub takeover: u32,
    /// A writer process's death
    pub writer_crash: u32,
    /// A straggler bound passing
    pub straggler: u32,
    /// A first touch's listing timing out
    pub touch_timeout: u32,
    /// An actor's resend
    pub resend: u32,
    /// A batch of tract clears
    pub clear: u32,
    /// A background first touch
    pub reconcile: u32,
    /// A partition
    pub partition: u32,
    /// A heal
    pub heal: u32,
    /// A slice's sync
    pub sync: u32,
    /// A slice's apply
    pub apply: u32,
    /// A node's crash
    pub crash: u32,
    /// A node's restart
    pub restart: u32,
    /// A rebuild
    pub rebuild: u32,
    /// A move
    pub moves: u32,
    /// A move given up
    pub abort: u32,
}

impl Default for VolumeWeights {
    /// The weights the tests and the search use
    fn default() -> Self {
        Self {
            deliver: 60,
            drop: 2,
            duplicate: 2,
            write: 10,
            read: 6,
            flush: 3,
            snapshot: 1,
            discard: 1,
            detach: 1,
            snapshot_read: 2,
            attach: 20,
            takeover: 1,
            writer_crash: 1,
            straggler: 4,
            touch_timeout: 2,
            resend: 4,
            clear: 3,
            reconcile: 4,
            partition: 1,
            heal: 3,
            sync: 12,
            apply: 6,
            crash: 1,
            restart: 4,
            rebuild: 3,
            moves: 1,
            abort: 1,
        }
    }
}

/// The world a schedule runs in, and the bounds a generated one is held to
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeParams {
    /// The cluster and its volumes
    pub layout: VolumeLayout,
    /// What every volume's writes are durable at
    pub durability: Durability,
    /// How many steps a generated run takes
    pub steps: u32,
    /// The step its faults stop at; zero for no calm phase
    pub calm_from: u32,
    /// How many host operations it may ask for before the calm phase
    pub ops: u32,
    /// How many host operations a writer may have unanswered at once
    pub max_active: u8,
    /// How many nodes may be down at once
    pub max_down: u8,
    /// How many forced takeovers of a running writer a run may ask for
    pub max_takeovers: u8,
    /// How many writer processes may die in a run
    pub max_writer_crashes: u8,
    /// How many snapshots each volume may take
    pub max_snapshots: u8,
    /// How many moves a run may begin
    pub max_moves: u8,
    /// The weights
    pub weights: VolumeWeights,
    /// How many steps past the calm, or past its own start, a write, a takeover or a mark has to be
    /// answered, completed or lifted in ([`crate::volume::progress`])
    #[serde(default = "default_progress_bound")]
    pub progress_bound: u32,
}

/// The progress bound of a schedule saved before it was a parameter
fn default_progress_bound() -> u32 {
    PROGRESS_BOUND
}

/// How many steps the progress check allows past the calm, or past a piece of work's own start
///
/// Measured on the safe policy's sixteen seeds of each layout and durability at 2,000 steps
/// (2026-12-31): every write, discard and mark that finished did so within 532 steps of the calm
/// but one write, at 738. A run stops once nothing is enabled, most of them stuck or not near step
/// 1,700, and a deadline past a run's end is never judged, so the bound is kept short of that: 600.
pub const PROGRESS_BOUND: u32 = 600;

impl VolumeParams {
    /// The parameters the tests use: a fault phase and then a calm one
    ///
    /// # Arguments
    ///
    /// * `layout` - The cluster
    /// * `durability` - What every volume's writes are durable at
    pub fn default_small(layout: VolumeLayout, durability: Durability) -> Self {
        Self {
            layout,
            durability,
            steps: 2000,
            calm_from: 1000,
            ops: 60,
            max_active: 3,
            max_down: 1,
            max_takeovers: 2,
            max_writer_crashes: 1,
            max_snapshots: 2,
            max_moves: 2,
            weights: VolumeWeights::default(),
            progress_bound: PROGRESS_BOUND,
        }
    }

    /// The parameters a schedule built by hand runs in: no generated steps, no calm phase
    ///
    /// # Arguments
    ///
    /// * `layout` - The cluster
    /// * `durability` - What every volume's writes are durable at
    pub fn by_hand(layout: VolumeLayout, durability: Durability) -> Self {
        Self {
            steps: 0,
            calm_from: 0,
            ops: 0,
            ..Self::default_small(layout, durability)
        }
    }
}

/// How many of the latest messages a duplicate is drawn from
const DUP_WINDOW: usize = 16;

impl VolumeSchedule {
    /// The schedule as pretty JSON
    pub fn to_json(&self) -> String {
        serde_json::to_string_pretty(self).expect("a schedule serializes")
    }

    /// A schedule from JSON
    ///
    /// # Arguments
    ///
    /// * `text` - The JSON
    pub fn from_json(text: &str) -> Result<Self, serde_json::Error> {
        let schedule: Self = serde_json::from_str(text)?;
        assert!(
            schedule.format <= VOLUME_SCHEDULE_FORMAT,
            "schedule format {} is newer than this model's {VOLUME_SCHEDULE_FORMAT}",
            schedule.format
        );
        Ok(schedule)
    }

    /// Where volume schedules are saved
    pub fn dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("schedules").join("volume")
    }

    /// Load one schedule
    ///
    /// # Arguments
    ///
    /// * `path` - The file
    pub fn load(path: &Path) -> Self {
        let text = std::fs::read_to_string(path)
            .unwrap_or_else(|error| panic!("reading {}: {error}", path.display()));
        Self::from_json(&text).unwrap_or_else(|error| panic!("parsing {}: {error}", path.display()))
    }

    /// Save this schedule
    ///
    /// # Arguments
    ///
    /// * `path` - The file
    pub fn save(&self, path: &Path) {
        std::fs::write(path, self.to_json() + "\n")
            .unwrap_or_else(|error| panic!("writing {}: {error}", path.display()));
    }

    /// Every saved volume schedule, in file name order; none while the directory is absent
    pub fn load_all() -> Vec<(PathBuf, VolumeSchedule)> {
        let dir = Self::dir();
        // no schedule is saved until x23-schedules adds the first
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return Vec::new();
        };
        let mut paths: Vec<PathBuf> = entries
            .map(|entry| entry.expect("a directory entry").path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .collect();
        paths.sort();
        paths
            .into_iter()
            .map(|path| {
                let schedule = Self::load(&path);
                (path, schedule)
            })
            .collect()
    }
}

/// The events a world could take next, for the generator
#[derive(Debug, Clone, Default)]
pub struct VolumeEnabled {
    /// Messages in flight that could be delivered now
    pub deliver: Vec<Message>,
    /// Messages sent lately that could arrive again now
    pub duplicate: Vec<Message>,
    /// Serving writers with room for another host operation
    pub serving: Vec<WriterId>,
    /// Serving writers that have not been asked to detach
    pub detachable: Vec<WriterId>,
    /// Running writers
    pub running: Vec<WriterId>,
    /// Writes past their straggler bound with a silent position
    pub stragglers: Vec<(WriterId, WriteNo)>,
    /// First touches waiting on a listing
    pub touch_waits: Vec<(WriterId, StripeIx)>,
    /// Actors with a request unanswered
    pub resend: Vec<Endpoint>,
    /// Writers with tracts to clear
    pub clear: Vec<WriterId>,
    /// Stripes of dirty tracts a writer could touch in the background
    pub reconcile: Vec<(WriterId, StripeIx)>,
    /// Volumes free to attach
    pub attachable: Vec<VolumeIx>,
    /// Volumes attached, with the attachment a takeover would supersede and whether it runs
    pub attached: Vec<(VolumeIx, WriterId, bool)>,
    /// Complete snapshots, by volume
    pub snapshots: Vec<(VolumeIx, SnapshotIx)>,
    /// Slices with something to sync
    pub sync: Vec<SliceId>,
    /// Slices with synced records to apply
    pub apply: Vec<SliceId>,
    /// Nodes up
    pub up: Vec<NodeId>,
    /// Nodes down
    pub down: Vec<NodeId>,
    /// Marked positions a rebuild could bring current
    pub rebuildable: Vec<(PgIx, Pos)>,
    /// Positions that could move, with an arrival
    pub movable: Vec<(PgIx, Pos, SliceId)>,
    /// Moves that could be given up
    pub abortable: Vec<OpId>,
    /// Whether the network is split
    pub partitioned: bool,
}

impl VolumeWorld {
    /// What could happen next
    ///
    /// # Arguments
    ///
    /// * `max_active` - How many host operations a writer may have unanswered
    pub fn enabled(&self, max_active: u8) -> VolumeEnabled {
        let layout = self.layout();
        let mut enabled = VolumeEnabled {
            partitioned: self.net.partition.is_some(),
            ..VolumeEnabled::default()
        };
        // messages in flight, and the latest sent, that could cross now
        enabled.deliver = self.net.in_flight.iter().filter(|m| self.deliverable(m)).cloned().collect();
        enabled.deliver.dedup();
        let start = self.net.sent.len().saturating_sub(DUP_WINDOW);
        enabled.duplicate = self.net.sent[start..].iter().filter(|m| self.deliverable(m)).cloned().collect();
        // the writers
        for (id, writer) in &self.writers {
            if !writer.runs() {
                continue;
            }
            enabled.running.push(*id);
            if writer.phase == Phase::Serving {
                if writer.host_ops.len() < usize::from(max_active) {
                    enabled.serving.push(*id);
                }
                if writer.detach.is_none() {
                    enabled.detachable.push(*id);
                }
            }
            if writer.has_outstanding() {
                enabled.resend.push(Endpoint::Writer(*id));
            }
            if !writer.active() {
                continue;
            }
            for (number, write) in &writer.writes {
                if !writer.stragglers(write).is_empty() {
                    enabled.stragglers.push((*id, *number));
                }
            }
            for (stripe, touch) in &writer.touches {
                if touch.times_out() {
                    enabled.touch_waits.push((*id, *stripe));
                }
            }
            if !writer.clearable().is_empty() {
                enabled.clear.push(*id);
            }
            for stripe in writer.untouched() {
                enabled.reconcile.push((*id, stripe));
            }
        }
        // the volumes, free or attached
        for volume in layout.volume_ids() {
            let row = self.rows[&volume].latest();
            let starting = self
                .writers
                .values()
                .any(|w| w.volume == volume && matches!(w.phase, Phase::Attaching | Phase::Barring));
            match row.attachment {
                None if !starting => enabled.attachable.push(volume),
                Some(writer) if !starting => {
                    let runs = self.writers.get(&writer).is_some_and(|w| w.runs());
                    enabled.attached.push((volume, writer, runs));
                }
                _ => {}
            }
            for snapshot in row.snapshots.iter().filter(|s| s.complete) {
                enabled.snapshots.push((volume, snapshot.id));
            }
        }
        // the slices and the nodes
        for (id, slice) in &self.slices {
            if !self.nodes[&slice.node].up {
                continue;
            }
            if slice.unsynced() {
                enabled.sync.push(*id);
            }
            if slice.unapplied() {
                enabled.apply.push(*id);
            }
            if !slice.fetching.is_empty() || !slice.verifying.is_empty() {
                enabled.resend.push(Endpoint::Slice(*id));
            }
        }
        for (id, node) in &self.nodes {
            if node.up {
                enabled.up.push(*id);
            } else {
                enabled.down.push(*id);
            }
        }
        // the drivers, and the work they could start
        for (op, driver) in &self.drivers {
            if !driver.outstanding.is_empty() {
                enabled.resend.push(Endpoint::Driver(*op));
            }
            if driver.abortable() {
                enabled.abortable.push(*op);
            }
        }
        for (op, reader) in &self.readers {
            if !reader.outstanding.is_empty() {
                enabled.resend.push(Endpoint::Reader(*op));
            }
        }
        for pg in layout.pg_ids() {
            if self.drivers.values().any(|d| d.pg == pg) {
                continue;
            }
            let state = self.groups[&layout.group_of(pg)].latest().pg(pg);
            if state.moving.is_some() {
                continue;
            }
            for pos in state.pos_ids() {
                if !state.current(pos) {
                    enabled.rebuildable.push((pg, pos));
                }
                for to in layout.move_targets(&state.positions, pos) {
                    enabled.movable.push((pg, pos, to));
                }
            }
        }
        enabled
    }
}

/// The kinds of event the generator picks among
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Category {
    Deliver,
    Drop,
    Duplicate,
    Write,
    Read,
    Flush,
    Snapshot,
    Discard,
    Detach,
    SnapshotRead,
    Attach,
    Takeover,
    WriterCrash,
    Straggler,
    TouchTimeout,
    Resend,
    Clear,
    Reconcile,
    Partition,
    Heal,
    Sync,
    Apply,
    Crash,
    Restart,
    Rebuild,
    Move,
    Abort,
}

/// Pick one of a list by the seed
///
/// # Arguments
///
/// * `rng` - The seeded generator
/// * `items` - The list, never empty
fn pick<T: Clone>(rng: &mut SplitMix64, items: &[T]) -> T {
    items[rng.below(items.len() as u64) as usize].clone()
}

/// Generate a schedule by a seeded random walk
///
/// At every step the world says what could happen, a kind is picked by weight among those with a
/// candidate, and a candidate of that kind by the seed. Before `calm_from` the faults run; from
/// it no new fault starts, every node comes back and the network heals, and the writers serving
/// go on writing and reading. A drop records nothing: it is the absence of a delivery.
///
/// # Arguments
///
/// * `name` - What to call it
/// * `seed` - The seed
/// * `params` - The world and its bounds
/// * `policy` - The policy
pub fn generate(name: &str, seed: u64, params: &VolumeParams, policy: VolumePolicy) -> VolumeSchedule {
    let mut rng = SplitMix64::new(seed);
    let mut world = VolumeWorld::new(params, policy);
    let mut events = Vec::new();
    let layout = params.layout;
    let mut next_op = 1u32;
    let mut next_writer = 1u8;
    let mut host_ops = 0u32;
    let mut calm_ops = 0u32;
    let mut takeovers = 0u8;
    let mut writer_crashes = 0u8;
    let mut moves = 0u8;
    for step in 0..params.steps {
        let calm = params.calm_from > 0 && step >= params.calm_from;
        let faults = !calm;
        let enabled = world.enabled(params.max_active);
        let w = &params.weights;
        // in the calm phase the writers go on once everything is back
        let settled = enabled.down.is_empty() && !enabled.partitioned;
        let ops_left = if calm {
            settled && calm_ops < params.ops / 3
        } else {
            host_ops < params.ops
        };
        let host_room = ops_left && !enabled.serving.is_empty();
        let down_room = enabled.down.len() < usize::from(params.max_down);
        // a volume with room for another snapshot
        let snapshot_room: Vec<WriterId> = enabled
            .serving
            .iter()
            .copied()
            .filter(|id| {
                let writer = &world.writers[id];
                let taken = world.rows[&writer.volume].latest().snapshots.len() + writer.snapshot_ops.len();
                taken < usize::from(params.max_snapshots)
            })
            .collect();
        // a takeover of an attachment that died at any time, and of a running one by force before
        // the calm phase
        let takeable: Vec<(VolumeIx, WriterId)> = enabled
            .attached
            .iter()
            .filter(|(_, _, runs)| !*runs || (faults && takeovers < params.max_takeovers))
            .map(|(volume, from, _)| (*volume, *from))
            .collect();
        let writer_room = usize::from(next_writer) < usize::from(READER_HOST.0);
        let candidates: Vec<(Category, u32)> = [
            (Category::Deliver, w.deliver, !enabled.deliver.is_empty()),
            (Category::Drop, w.drop, faults && !enabled.deliver.is_empty()),
            (Category::Duplicate, w.duplicate, faults && !enabled.duplicate.is_empty()),
            (Category::Write, w.write, host_room),
            (Category::Read, w.read, host_room),
            (Category::Flush, w.flush, host_room),
            (Category::Snapshot, w.snapshot, ops_left && faults && !snapshot_room.is_empty()),
            (Category::Discard, w.discard, host_room && faults),
            (Category::Detach, w.detach, faults && ops_left && !enabled.detachable.is_empty()),
            (Category::SnapshotRead, w.snapshot_read, ops_left && !enabled.snapshots.is_empty()),
            (Category::Attach, w.attach, writer_room && !enabled.attachable.is_empty()),
            (Category::Takeover, w.takeover, writer_room && !takeable.is_empty()),
            (
                Category::WriterCrash,
                w.writer_crash,
                faults && writer_crashes < params.max_writer_crashes && !enabled.running.is_empty(),
            ),
            (Category::Straggler, w.straggler, !enabled.stragglers.is_empty()),
            (Category::TouchTimeout, w.touch_timeout, faults && !enabled.touch_waits.is_empty()),
            (Category::Resend, w.resend, !enabled.resend.is_empty()),
            (Category::Clear, w.clear, !enabled.clear.is_empty()),
            (Category::Reconcile, w.reconcile, !enabled.reconcile.is_empty()),
            (Category::Partition, w.partition, faults && !enabled.partitioned),
            (Category::Heal, w.heal, enabled.partitioned),
            (Category::Sync, w.sync, !enabled.sync.is_empty()),
            (Category::Apply, w.apply, !enabled.apply.is_empty()),
            (Category::Crash, w.crash, faults && down_room && !enabled.up.is_empty()),
            (Category::Restart, w.restart, !enabled.down.is_empty()),
            (Category::Rebuild, w.rebuild, !enabled.rebuildable.is_empty()),
            (Category::Move, w.moves, faults && moves < params.max_moves && !enabled.movable.is_empty()),
            (Category::Abort, w.abort, faults && !enabled.abortable.is_empty()),
        ]
        .into_iter()
        .filter(|(_, weight, possible)| *possible && *weight > 0)
        .map(|(category, weight, _)| (category, weight))
        .collect();
        if candidates.is_empty() {
            break;
        }
        let weights: Vec<u32> = candidates.iter().map(|(_, weight)| *weight).collect();
        let category = candidates[rng.weighted(&weights)].0;
        // a new operation's identity, counted against the phase's budget
        let mut new_op = |host: bool| {
            let op = OpId(next_op);
            next_op += 1;
            if host {
                if calm {
                    calm_ops += 1;
                } else {
                    host_ops += 1;
                }
            }
            op
        };
        let stripes = layout.stripe_ids();
        let event = match category {
            Category::Deliver => VolumeEvent::Deliver { msg: pick(&mut rng, &enabled.deliver) },
            Category::Drop => {
                // dropped, and nothing recorded
                let msg = pick(&mut rng, &enabled.deliver);
                world.net.drop_message(&msg);
                continue;
            }
            Category::Duplicate => VolumeEvent::Deliver { msg: pick(&mut rng, &enabled.duplicate) },
            Category::Write => {
                let writer = pick(&mut rng, &enabled.serving);
                let stripe = pick(&mut rng, &stripes);
                // one block, or the whole stripe now and then
                let blocks = if rng.below(3) == 0 {
                    layout.block_ids()
                } else {
                    vec![pick(&mut rng, &layout.block_ids())]
                };
                VolumeEvent::Write { op: new_op(true), writer, stripe, blocks }
            }
            Category::Read => {
                let writer = pick(&mut rng, &enabled.serving);
                let stripe = pick(&mut rng, &stripes);
                let block = pick(&mut rng, &layout.block_ids());
                let pos = Pos(rng.below(WIDTH as u64) as u8);
                VolumeEvent::Read { op: new_op(true), writer, stripe, block, pos }
            }
            Category::Flush => VolumeEvent::Flush { op: new_op(true), writer: pick(&mut rng, &enabled.serving) },
            Category::Snapshot => VolumeEvent::Snapshot { op: new_op(true), writer: pick(&mut rng, &snapshot_room) },
            Category::Discard => {
                let writer = pick(&mut rng, &enabled.serving);
                VolumeEvent::Discard { op: new_op(true), writer, stripe: pick(&mut rng, &stripes) }
            }
            Category::Detach => VolumeEvent::Detach { op: new_op(true), writer: pick(&mut rng, &enabled.detachable) },
            Category::SnapshotRead => {
                let (volume, snapshot) = pick(&mut rng, &enabled.snapshots);
                VolumeEvent::SnapshotRead {
                    op: new_op(true),
                    volume,
                    snapshot,
                    stripe: pick(&mut rng, &stripes),
                    block: pick(&mut rng, &layout.block_ids()),
                    pos: Pos(rng.below(WIDTH as u64) as u8),
                }
            }
            Category::Attach => {
                let writer = WriterId(next_writer);
                next_writer += 1;
                VolumeEvent::Attach { op: new_op(false), writer, volume: pick(&mut rng, &enabled.attachable) }
            }
            Category::Takeover => {
                let (volume, from) = pick(&mut rng, &takeable);
                let writer = WriterId(next_writer);
                next_writer += 1;
                // only a takeover of a running writer counts against the bound
                if world.writers.get(&from).is_some_and(|w| w.runs()) {
                    takeovers += 1;
                }
                VolumeEvent::Takeover { op: new_op(false), writer, volume, from }
            }
            Category::WriterCrash => {
                writer_crashes += 1;
                VolumeEvent::WriterCrash { writer: pick(&mut rng, &enabled.running) }
            }
            Category::Straggler => {
                let (writer, write) = pick(&mut rng, &enabled.stragglers);
                VolumeEvent::Straggler { writer, write }
            }
            Category::TouchTimeout => {
                let (writer, stripe) = pick(&mut rng, &enabled.touch_waits);
                VolumeEvent::TouchTimeout { writer, stripe }
            }
            Category::Resend => VolumeEvent::Resend { who: pick(&mut rng, &enabled.resend) },
            Category::Clear => VolumeEvent::ClearTracts { writer: pick(&mut rng, &enabled.clear) },
            Category::Reconcile => {
                let (writer, stripe) = pick(&mut rng, &enabled.reconcile);
                VolumeEvent::Reconcile { writer, stripe }
            }
            Category::Partition => {
                // any proper subset of the nodes and the running writers' hosts on one side
                let mut places: Vec<Place> = layout.node_ids().into_iter().map(Place::Node).collect();
                places.extend(enabled.running.iter().map(|w| Place::Host(HostId(w.0))));
                let mut side: Vec<Place> = places.iter().copied().filter(|_| rng.below(2) == 0).collect();
                if side.is_empty() {
                    side.push(pick(&mut rng, &places));
                } else if side.len() == places.len() {
                    let out = pick(&mut rng, &places);
                    side.retain(|place| *place != out);
                }
                VolumeEvent::Partition { side }
            }
            Category::Heal => VolumeEvent::Heal,
            Category::Sync => VolumeEvent::Sync { slice: pick(&mut rng, &enabled.sync) },
            Category::Apply => VolumeEvent::ApplyStep { slice: pick(&mut rng, &enabled.apply) },
            Category::Crash => VolumeEvent::Crash { node: pick(&mut rng, &enabled.up) },
            Category::Restart => VolumeEvent::Restart { node: pick(&mut rng, &enabled.down) },
            Category::Rebuild => {
                let (pg, pos) = pick(&mut rng, &enabled.rebuildable);
                VolumeEvent::Rebuild { op: new_op(false), pg, pos }
            }
            Category::Move => {
                let (pg, pos, to) = pick(&mut rng, &enabled.movable);
                moves += 1;
                VolumeEvent::Move { op: new_op(false), pg, pos, to }
            }
            Category::Abort => VolumeEvent::AbortMove { op: pick(&mut rng, &enabled.abortable) },
        };
        world.apply(&event);
        events.push(event);
    }
    VolumeSchedule {
        format: VOLUME_SCHEDULE_FORMAT,
        name: name.to_string(),
        seed,
        params: params.clone(),
        policy,
        events,
    }
}

/// Builds a volume schedule by hand, event by event, applying each to a world as it goes so the
/// messages to deliver can be named
#[derive(Debug, Clone)]
pub struct VolumeBuilder {
    /// What to call the schedule
    name: String,
    /// The world as the events so far leave it
    pub world: VolumeWorld,
    /// The events so far
    events: Vec<VolumeEvent>,
    /// The next operation's identity
    next_op: u32,
}

impl VolumeBuilder {
    /// A builder for a world
    ///
    /// # Arguments
    ///
    /// * `name` - What to call the schedule
    /// * `params` - The world
    /// * `policy` - The policy
    pub fn new(name: &str, params: &VolumeParams, policy: VolumePolicy) -> Self {
        Self {
            name: name.to_string(),
            world: VolumeWorld::new(params, policy),
            events: Vec::new(),
            next_op: 1,
        }
    }

    /// A fresh operation identity
    pub fn op(&mut self) -> OpId {
        let op = OpId(self.next_op);
        self.next_op += 1;
        op
    }

    /// Apply an event and record it; return whether it fit
    ///
    /// # Arguments
    ///
    /// * `event` - The event
    pub fn apply(&mut self, event: VolumeEvent) -> bool {
        let applied = self.world.apply(&event);
        self.events.push(event);
        applied
    }

    /// Deliver every message in flight that can cross, and sync every slice, until nothing is left
    /// to do; return how many events it added
    pub fn settle(&mut self) -> usize {
        let mut added = 0;
        // bounded, as a resend loop could otherwise run forever
        for _ in 0..10_000 {
            let enabled = self.world.enabled(u8::MAX);
            let event = if let Some(msg) = enabled.deliver.first() {
                VolumeEvent::Deliver { msg: msg.clone() }
            } else if let Some(slice) = enabled.sync.first() {
                VolumeEvent::Sync { slice: *slice }
            } else {
                break;
            };
            self.apply(event);
            added += 1;
        }
        added
    }

    /// Deliver the first message in flight that matches, if any can cross; return whether one did
    ///
    /// # Arguments
    ///
    /// * `matches` - Which message
    pub fn deliver(&mut self, matches: impl Fn(&Message) -> bool) -> bool {
        let found = self
            .world
            .net
            .in_flight
            .iter()
            .find(|m| matches(m) && self.world.deliverable(m))
            .cloned();
        match found {
            Some(msg) => self.apply(VolumeEvent::Deliver { msg }),
            None => false,
        }
    }

    /// Drop every message in flight that matches; nothing is recorded
    ///
    /// # Arguments
    ///
    /// * `matches` - Which messages
    pub fn drop_matching(&mut self, matches: impl Fn(&Message) -> bool) {
        self.world.net.in_flight.retain(|m| !matches(m));
    }

    /// The schedule
    pub fn build(self) -> VolumeSchedule {
        VolumeSchedule {
            format: VOLUME_SCHEDULE_FORMAT,
            name: self.name,
            seed: 0,
            params: self.world.params.clone(),
            policy: self.world.policy,
            events: self.events,
        }
    }
}
