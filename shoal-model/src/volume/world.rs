//! The volume model: volume rows, the stripe table's groups, slices, writers and drivers
//!
//! [`VolumeWorld::apply`] is the only way the model moves, and it is total, as the other models'
//! are: an event that does not fit the state - a delivery of a message never sent or across a
//! partition, a restart of a node that is up, a sync of a slice with nothing to sync - is skipped and
//! counted, so every subsequence of a schedule is a schedule.
//!
//! The network carries every message an actor sends. Any message ever sent may be delivered, once
//! or again, in any order; a partition puts some places on one side and the rest on the other, and
//! a message crosses it only once it heals. A volume row's group, a tablet group of the stripe table
//! and a group leader's driver are replicated: each is reachable from the side holding a majority of
//! its replicas.

use std::collections::{BTreeMap, BTreeSet};

use crate::ids::{NodeId, OpId};
use crate::volume::coverage::VolumeCoverage;
use crate::volume::drivers::{Driver, SnapReader};
use crate::volume::event::{Body, Endpoint, Message, VolumeEvent};
use crate::volume::group::{GroupCommand, TabletGroup};
use crate::volume::history::{Fact, Held, VolumeHistory};
use crate::volume::holder::{Node, Slice, SliceOut};
use crate::volume::ids::{GroupIx, HostId, Place, SliceId, StripeRef, VolumeIx};
use crate::volume::layout::VolumeLayout;
use crate::volume::policy::VolumePolicy;
use crate::volume::row::{Durability, RowCommand, RowGroup};
use crate::volume::schedule::VolumeParams;
use crate::volume::writer::Writer;

/// The host every read-only attachment reading a snapshot runs on
pub const READER_HOST: HostId = HostId(200);

/// The messages sent, the ones still in flight, and the partition in force
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Network {
    /// Every message ever sent, in order
    pub sent: Vec<Message>,
    /// The same messages, to tell quickly whether one was sent
    pub known: BTreeSet<Message>,
    /// The ones not yet delivered, in send order
    pub in_flight: Vec<Message>,
    /// One side of the partition in force, if the network is split
    pub partition: Option<BTreeSet<Place>>,
}

impl Network {
    /// Drop a message in flight, so it is never delivered unless delivered again later
    ///
    /// # Arguments
    ///
    /// * `msg` - The message
    pub fn drop_message(&mut self, msg: &Message) -> bool {
        match self.in_flight.iter().position(|m| m == msg) {
            Some(position) => {
                self.in_flight.remove(position);
                true
            }
            None => false,
        }
    }
}

/// The model
#[derive(Debug, Clone)]
pub struct VolumeWorld {
    /// What the schedule was built with
    pub params: VolumeParams,
    /// The policy in force
    pub policy: VolumePolicy,
    /// The step the next event will be applied at
    pub step: u64,
    /// The network
    pub net: Network,
    /// Each volume's row group
    pub rows: BTreeMap<VolumeIx, RowGroup>,
    /// The stripe table's tablet groups
    pub groups: BTreeMap<GroupIx, TabletGroup>,
    /// The nodes
    pub nodes: BTreeMap<NodeId, Node>,
    /// The slices
    pub slices: BTreeMap<SliceId, Slice>,
    /// Every writer process ever started, the dead included
    pub writers: BTreeMap<crate::volume::ids::WriterId, Writer>,
    /// Every driver, while it runs
    pub drivers: BTreeMap<OpId, Driver>,
    /// Every snapshot reader, while it runs
    pub readers: BTreeMap<OpId, SnapReader>,
    /// The history
    pub history: VolumeHistory,
    /// What the run exercised
    pub coverage: VolumeCoverage,
    /// How many events did not fit the state and were skipped
    pub skipped: u32,
    /// Messages to send at the end of this step
    pub outbox: Vec<Message>,
    /// What each slice was last recorded holding of each stripe, written and durable
    pub held: BTreeMap<(SliceId, StripeRef), (Held, Held)>,
    /// The slices this step handed something to, whose holdings are recorded at its end
    pub touched: BTreeSet<SliceId>,
}

/// What replaying a volume schedule produced
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeOutcomeOfRun {
    /// The history
    pub history: VolumeHistory,
    /// What the run exercised
    pub coverage: VolumeCoverage,
    /// How many events were skipped
    pub skipped: u32,
    /// How many steps were applied
    pub steps: u64,
}

impl VolumeWorld {
    /// Build a fresh world: every volume created and free, every slice empty
    ///
    /// # Arguments
    ///
    /// * `params` - The layout, the durability and the bounds
    /// * `policy` - The policy
    pub fn new(params: &VolumeParams, policy: VolumePolicy) -> Self {
        let layout = params.layout;
        // a row a volume, at the run's durability
        let rows = layout
            .volume_ids()
            .into_iter()
            .map(|volume| (volume, RowGroup::new(params.durability)))
            .collect();
        // a tablet group of the stripe table a placement group, at its first positions
        let groups = layout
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
        let write_back: BTreeSet<VolumeIx> = match params.durability {
            Durability::WriteBack => layout.volume_ids().into_iter().collect(),
            Durability::WriteThrough => BTreeSet::new(),
        };
        let mut nodes = BTreeMap::new();
        let mut slices = BTreeMap::new();
        for node in layout.node_ids() {
            let served: Vec<SliceId> = layout
                .slices()
                .into_iter()
                .filter(|slice| layout.node_of(*slice) == node)
                .collect();
            for slice in &served {
                // a slice holds epoch zero of every group it is a first position of
                let pgs = layout
                    .pg_ids()
                    .into_iter()
                    .filter(|pg| layout.initial_positions(*pg).contains(slice))
                    .collect();
                slices.insert(*slice, Slice::new(*slice, node, write_back.clone(), pgs));
            }
            nodes.insert(node, Node { id: node, up: true, slices: served });
        }
        Self {
            params: params.clone(),
            policy,
            step: 0,
            net: Network::default(),
            rows,
            groups,
            nodes,
            slices,
            writers: BTreeMap::new(),
            drivers: BTreeMap::new(),
            readers: BTreeMap::new(),
            history: VolumeHistory::default(),
            coverage: VolumeCoverage::default(),
            skipped: 0,
            outbox: Vec::new(),
            held: BTreeMap::new(),
            touched: BTreeSet::new(),
        }
    }

    /// The cluster
    pub fn layout(&self) -> VolumeLayout {
        self.params.layout
    }

    /// Queue a message to send at the end of this step
    ///
    /// # Arguments
    ///
    /// * `from` - The sender
    /// * `to` - The receiver
    /// * `body` - What it says
    pub fn send(&mut self, from: Endpoint, to: Endpoint, body: Body) {
        self.outbox.push(Message { from, to, body });
    }

    /// Record a fact at this step
    ///
    /// # Arguments
    ///
    /// * `fact` - What happened
    pub fn fact(&mut self, fact: Fact) {
        self.history.fact(self.step, fact);
    }

    /// Where an endpoint runs, if it runs in one place: a replicated group runs on a majority
    ///
    /// # Arguments
    ///
    /// * `endpoint` - The endpoint
    pub fn place_of(&self, endpoint: Endpoint) -> Option<Place> {
        match endpoint {
            Endpoint::Writer(writer) => Some(Place::Host(HostId(writer.0))),
            Endpoint::Slice(slice) => Some(Place::Node(self.layout().node_of(slice))),
            Endpoint::Reader(_) => Some(Place::Host(READER_HOST)),
            Endpoint::Row(_) | Endpoint::Group(_) | Endpoint::Driver(_) => None,
        }
    }

    /// Whether a place is on the partition's named side
    ///
    /// # Arguments
    ///
    /// * `side` - The named side
    /// * `place` - The place
    fn on_side(side: &BTreeSet<Place>, place: Place) -> bool {
        side.contains(&place)
    }

    /// Whether the named side holds a majority of the tablet groups' replicas
    ///
    /// # Arguments
    ///
    /// * `side` - The named side
    fn majority_on(&self, side: &BTreeSet<Place>) -> bool {
        let replicas = self.layout().replicas();
        let held = replicas
            .iter()
            .filter(|node| side.contains(&Place::Node(**node)))
            .count();
        held * 2 > replicas.len()
    }

    /// Whether a message can cross the network as it is split now
    ///
    /// # Arguments
    ///
    /// * `from` - The sender
    /// * `to` - The receiver
    pub fn reachable(&self, from: Endpoint, to: Endpoint) -> bool {
        let Some(side) = &self.net.partition else {
            return true;
        };
        // a replicated group is on the side holding a majority of its replicas
        let side_of = |endpoint: Endpoint| match self.place_of(endpoint) {
            Some(place) => Self::on_side(side, place),
            None => self.majority_on(side),
        };
        side_of(from) == side_of(to)
    }

    /// Whether an endpoint can take a message now: a slice's node is up, an actor still runs
    ///
    /// # Arguments
    ///
    /// * `endpoint` - The endpoint
    pub fn alive(&self, endpoint: Endpoint) -> bool {
        match endpoint {
            Endpoint::Slice(slice) => self.nodes[&self.layout().node_of(slice)].up,
            Endpoint::Writer(writer) => self.writers.get(&writer).is_some_and(|w| w.runs()),
            Endpoint::Driver(op) => self.drivers.contains_key(&op),
            Endpoint::Reader(op) => self.readers.contains_key(&op),
            Endpoint::Row(_) | Endpoint::Group(_) => true,
        }
    }

    /// Whether a message could be delivered now
    ///
    /// # Arguments
    ///
    /// * `msg` - The message
    pub fn deliverable(&self, msg: &Message) -> bool {
        self.reachable(msg.from, msg.to) && self.alive(msg.to)
    }

    /// Apply one event; return whether it fit the state
    ///
    /// # Arguments
    ///
    /// * `event` - The event
    pub fn apply(&mut self, event: &VolumeEvent) -> bool {
        let applied = match event {
            VolumeEvent::Write { op, writer, stripe, blocks } => {
                self.invoke_write(*op, *writer, *stripe, blocks, false)
            }
            VolumeEvent::Discard { op, writer, stripe } => {
                let blocks = self.layout().block_ids();
                self.invoke_write(*op, *writer, *stripe, &blocks, true)
            }
            VolumeEvent::Read { op, writer, stripe, block, pos } => {
                self.invoke_read(*op, *writer, *stripe, *block, *pos)
            }
            VolumeEvent::Flush { op, writer } => self.invoke_flush(*op, *writer),
            VolumeEvent::Snapshot { op, writer } => self.invoke_snapshot(*op, *writer),
            VolumeEvent::Detach { op, writer } => self.invoke_detach(*op, *writer),
            VolumeEvent::SnapshotRead {
                op,
                volume,
                snapshot,
                stripe,
                block,
                pos,
            } => self.invoke_snapshot_read(*op, *volume, *snapshot, *stripe, *block, *pos),
            VolumeEvent::Attach { op, writer, volume } => {
                self.invoke_attach(*op, *writer, *volume, None)
            }
            VolumeEvent::Takeover {
                op,
                writer,
                volume,
                from,
            } => self.invoke_attach(*op, *writer, *volume, Some(*from)),
            VolumeEvent::Straggler { writer, write } => self.straggler(*writer, *write),
            VolumeEvent::TouchTimeout { writer, stripe } => self.touch_timeout(*writer, *stripe),
            VolumeEvent::Resend { who } => self.resend(*who),
            VolumeEvent::ClearTracts { writer } => self.clear_tracts(*writer),
            VolumeEvent::Reconcile { writer, stripe } => self.reconcile(*writer, *stripe),
            VolumeEvent::WriterCrash { writer } => self.writer_crash(*writer),
            VolumeEvent::Deliver { msg } => self.deliver(msg),
            VolumeEvent::Partition { side } => self.partition(side),
            VolumeEvent::Heal => self.heal(),
            VolumeEvent::Sync { slice } => self.sync(*slice),
            VolumeEvent::ApplyStep { slice } => self.apply_step(*slice),
            VolumeEvent::Crash { node } => self.crash(*node),
            VolumeEvent::Restart { node } => self.restart(*node),
            VolumeEvent::Rebuild { op, pg, pos } => self.invoke_rebuild(*op, *pg, *pos),
            VolumeEvent::Move { op, pg, pos, to } => self.invoke_move(*op, *pg, *pos, *to),
            VolumeEvent::AbortMove { op } => self.abort_move(*op),
        };
        if !applied {
            self.skipped += 1;
        }
        // what every slice the step touched now holds is a fact, where it changed
        self.record_holds();
        // what the step sent goes on the network
        for msg in std::mem::take(&mut self.outbox) {
            if self.net.known.insert(msg.clone()) {
                self.net.sent.push(msg.clone());
            }
            self.net.in_flight.push(msg);
        }
        self.step += 1;
        applied
    }

    /// Record what every slice this step touched holds of each stripe, where it changed since the
    /// last record
    fn record_holds(&mut self) {
        let layout = self.layout();
        // every stripe of every volume, since a slice may hold any of them
        let stripes: Vec<StripeRef> = layout
            .volume_ids()
            .into_iter()
            .flat_map(|volume| layout.stripe_ids().into_iter().map(move |stripe| StripeRef::new(volume, stripe)))
            .collect();
        for slice in std::mem::take(&mut self.touched) {
            for stripe in &stripes {
                // what a read sees, and what a crash would leave
                let state = &self.slices[&slice];
                let written = state.effective(*stripe);
                let durable = state.durable(*stripe);
                let now = (
                    Held { alloc: written.alloc, blocks: written.blocks },
                    Held { alloc: durable.alloc, blocks: durable.blocks },
                );
                // a stripe never recorded is held empty
                let before = self
                    .held
                    .get(&(slice, *stripe))
                    .cloned()
                    .unwrap_or_else(|| (Held::empty(), Held::empty()));
                if now != before {
                    self.held.insert((slice, *stripe), now.clone());
                    self.fact(Fact::Holds { slice, stripe: *stripe, written: now.0, durable: now.1 });
                }
            }
        }
    }

    /// Deliver a message, if it was sent and can cross the network now
    ///
    /// # Arguments
    ///
    /// * `msg` - The message
    fn deliver(&mut self, msg: &Message) -> bool {
        if !self.net.known.contains(msg) || !self.reachable(msg.from, msg.to) {
            return false;
        }
        // a message to a node that is down waits; one to an actor that died is lost
        if let Endpoint::Slice(slice) = msg.to {
            if !self.nodes[&self.layout().node_of(slice)].up {
                return false;
            }
        }
        // it is delivered: one copy leaves the network if one is still in flight
        self.net.drop_message(msg);
        match msg.to {
            Endpoint::Row(volume) => self.row_receive(volume, msg),
            Endpoint::Group(group) => self.group_receive(group, msg),
            Endpoint::Slice(slice) => self.slice_receive(slice, msg),
            Endpoint::Writer(writer) => self.writer_receive(writer, msg),
            Endpoint::Driver(op) => self.driver_receive(op, msg),
            Endpoint::Reader(op) => self.reader_receive(op, msg),
        }
        true
    }

    /// A volume row's group answers a read or decides a proposal
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `msg` - The message
    fn row_receive(&mut self, volume: VolumeIx, msg: &Message) {
        match &msg.body {
            Body::RowRead => {
                let state = self.rows[&volume].latest().clone();
                self.send(msg.to, msg.from, Body::RowAnswer { volume, state });
            }
            Body::RowPropose(cmd) => {
                let row = self.rows.get_mut(&volume).expect("every volume has a row");
                let before = row.history.len();
                let (committed, state) = row.propose(cmd);
                // a commit that changed the row is a fact, and counted
                if row.history.len() > before {
                    let version = state.version;
                    match cmd {
                        RowCommand::Attach { .. } => self.coverage.attaches += 1,
                        RowCommand::Takeover { .. } => self.coverage.takeovers += 1,
                        RowCommand::MarkTract { .. } => self.coverage.tracts_marked += 1,
                        RowCommand::ClearTracts { tracts, .. } => {
                            self.coverage.tracts_cleared += tracts.len() as u32
                        }
                        RowCommand::Snapshot { .. } => self.coverage.snapshots += 1,
                        RowCommand::CompleteSnapshot { .. } => self.coverage.snapshots_completed += 1,
                        RowCommand::Detach { .. } => self.coverage.detaches += 1,
                    }
                    self.fact(Fact::RowCommitted { volume, cmd: cmd.clone(), version });
                }
                self.send(
                    msg.to,
                    msg.from,
                    Body::RowDecided { volume, cmd: cmd.clone(), committed, state },
                );
            }
            _ => {}
        }
    }

    /// A tablet group of the stripe table answers a read or decides a proposal
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `msg` - The message
    fn group_receive(&mut self, group: GroupIx, msg: &Message) {
        match &msg.body {
            Body::GroupRead => {
                let state = self.groups[&group].latest().clone();
                self.send(msg.to, msg.from, Body::GroupAnswer { group, state });
            }
            Body::GroupPropose(cmd) => {
                let tablet = self.groups.get_mut(&group).expect("every group exists");
                let before = tablet.history.len();
                let (committed, state) = tablet.propose(cmd);
                // a commit that changed the group is a fact, and counted
                if tablet.history.len() > before {
                    match cmd {
                        GroupCommand::Bar { .. } => self.coverage.groups_barred += 1,
                        GroupCommand::Mark { restarted, .. } => {
                            self.coverage.marks += 1;
                            if *restarted {
                                self.coverage.restart_marks += 1;
                            }
                        }
                        GroupCommand::RebuildBegin { .. } | GroupCommand::RecoverBegin { .. } => {}
                        GroupCommand::RebuildCommit { .. } => self.coverage.rebuilds += 1,
                        GroupCommand::RecoverAll { .. } => self.coverage.recoveries += 1,
                        GroupCommand::MoveBegin { .. } => {}
                        GroupCommand::MoveSwitch { .. } => self.coverage.moves_switched += 1,
                        GroupCommand::MoveAbort { .. } => self.coverage.moves_aborted += 1,
                    }
                    self.fact(Fact::GroupCommitted { group, cmd: cmd.clone() });
                }
                self.send(
                    msg.to,
                    msg.from,
                    Body::GroupDecided { group, cmd: cmd.clone(), committed, state },
                );
            }
            _ => {}
        }
    }

    /// Hand a message to a slice and send what it answers
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    /// * `msg` - The message
    fn slice_receive(&mut self, slice: SliceId, msg: &Message) {
        let mut out = SliceOut::default();
        self.slices
            .get_mut(&slice)
            .expect("every slice exists")
            .receive(msg.from, &msg.body, &mut out);
        self.touched.insert(slice);
        self.slice_out(slice, out);
    }

    /// Send what a slice answered and record what it did
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    /// * `out` - What it did
    fn slice_out(&mut self, slice: SliceId, out: SliceOut) {
        for fact in out.facts {
            match &fact {
                Fact::BarRaised { .. } => self.coverage.bars_raised += 1,
                Fact::Installed { .. } => self.coverage.installs += 1,
                _ => {}
            }
            self.fact(fact);
        }
        for (to, body) in out.sends {
            self.send(Endpoint::Slice(slice), to, body);
        }
    }

    /// The network splits
    ///
    /// # Arguments
    ///
    /// * `side` - The places on one side
    fn partition(&mut self, side: &[Place]) -> bool {
        if self.net.partition.is_some() || side.is_empty() {
            return false;
        }
        self.net.partition = Some(side.iter().copied().collect());
        self.coverage.partitions += 1;
        self.fact(Fact::Partitioned { side: side.to_vec() });
        true
    }

    /// The network heals
    fn heal(&mut self) -> bool {
        if self.net.partition.take().is_none() {
            return false;
        }
        self.coverage.heals += 1;
        self.fact(Fact::Healed);
        true
    }

    /// A slice's committer syncs
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    fn sync(&mut self, slice: SliceId) -> bool {
        let up = self.nodes[&self.layout().node_of(slice)].up;
        let state = self.slices.get_mut(&slice).expect("every slice exists");
        if !up || !state.unsynced() {
            return false;
        }
        let mut out = SliceOut::default();
        state.sync(&mut out);
        self.touched.insert(slice);
        self.slice_out(slice, out);
        true
    }

    /// A slice applies its synced records
    ///
    /// # Arguments
    ///
    /// * `slice` - The slice
    fn apply_step(&mut self, slice: SliceId) -> bool {
        let up = self.nodes[&self.layout().node_of(slice)].up;
        let state = self.slices.get_mut(&slice).expect("every slice exists");
        if !up || !state.unapplied() {
            return false;
        }
        state.apply_records(None);
        self.touched.insert(slice);
        true
    }

    /// A node stops
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    fn crash(&mut self, node: NodeId) -> bool {
        let Some(state) = self.nodes.get_mut(&node) else {
            return false;
        };
        if !state.up {
            return false;
        }
        state.up = false;
        for slice in state.slices.clone() {
            self.slices.get_mut(&slice).expect("every slice exists").crash();
            self.touched.insert(slice);
        }
        self.coverage.crashes += 1;
        self.fact(Fact::Crashed { node });
        true
    }

    /// A node starts again
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    fn restart(&mut self, node: NodeId) -> bool {
        let layout = self.layout();
        let Some(state) = self.nodes.get_mut(&node) else {
            return false;
        };
        if state.up {
            return false;
        }
        state.up = true;
        for slice in state.slices.clone() {
            let mut out = SliceOut::default();
            self.slices
                .get_mut(&slice)
                .expect("every slice exists")
                .restart(layout, &mut out);
            self.slice_out(slice, out);
        }
        self.coverage.restarts += 1;
        self.fact(Fact::Restarted { node });
        true
    }

    /// Replay a schedule from a fresh world
    ///
    /// # Arguments
    ///
    /// * `schedule` - The schedule
    pub fn replay(schedule: &crate::volume::schedule::VolumeSchedule) -> VolumeOutcomeOfRun {
        Self::replay_world(schedule).finish()
    }

    /// Replay a schedule and keep the world it leaves
    ///
    /// # Arguments
    ///
    /// * `schedule` - The schedule
    pub fn replay_world(schedule: &crate::volume::schedule::VolumeSchedule) -> Self {
        let mut world = Self::new(&schedule.params, schedule.policy);
        for event in &schedule.events {
            world.apply(event);
        }
        world
    }

    /// What the run produced
    pub fn finish(self) -> VolumeOutcomeOfRun {
        VolumeOutcomeOfRun {
            history: self.history,
            coverage: self.coverage,
            skipped: self.skipped,
            steps: self.step,
        }
    }
}
