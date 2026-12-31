//! The volume model (X23): a seed replays to the same history, every actor acts across the seeds,
//! the history says what every slice holds, the safe policy breaks nothing across the seeds but the
//! holes filed as X23's found nodes, and the crate adds no dependency for it
//!
//! Each oracle failing a history written to break its property is `volume_oracles.rs`'s; the
//! unsafe settings and saved schedules are `x23-schedules`'s, and the search `x23-search`'s. These
//! tests hold what every one of them stands on: that a schedule is a reproducible run of every actor,
//! judged by oracles that pass the rules as written.

use std::collections::BTreeMap;
use std::ops::Range;

use shoal_model::ids::{NodeId, OpId};
use shoal_model::invariants::Property;

use shoal_model::volume::coverage::VolumeCoverage;
use shoal_model::volume::drivers::DriverPhase;
use shoal_model::volume::event::{Body, Endpoint, Message, Refusal, Role, VolumeEvent};
use shoal_model::volume::group::GroupCommand;
use shoal_model::volume::history::{Fact, Held, Outcome, ReadFrom};
use shoal_model::volume::ids::{BlockIx, GroupIx, PgIx, Pos, SliceId, SnapshotIx, StripeIx, StripeRef, VolumeIx, WriterId};
use shoal_model::volume::layout::VolumeLayout;
use shoal_model::volume::oracle::{answered, holds_write};
use shoal_model::volume::policy::VolumePolicy;
use shoal_model::volume::row::Durability;
use shoal_model::volume::schedule::{generate, VolumeBuilder, VolumeParams, VolumeSchedule};
use shoal_model::volume::truth::Truth;
use shoal_model::volume::world::VolumeWorld;

/// How many seeds each configuration replays
const SEEDS: u64 = 8;

/// How many seeds each configuration runs for coverage: a recovery of every position is rare
/// enough that eight seeds of a layout can miss it (`TwoVolumes` first recovers at seed 11)
const COVERAGE_SEEDS: u64 = 16;

/// Every configuration the search runs: each layout under each durability
fn configurations() -> Vec<VolumeParams> {
    let mut all = Vec::new();
    for layout in VolumeLayout::ALL {
        for durability in [Durability::WriteThrough, Durability::WriteBack] {
            all.push(VolumeParams::default_small(layout, durability));
        }
    }
    all
}

/// A seed generates the same schedule twice, replays to the history the generator saw with nothing
/// skipped, and replays the same again after a trip through JSON
#[test]
fn a_seed_replays_to_the_same_history() {
    for params in configurations() {
        for seed in 0..SEEDS {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            // the generator is deterministic
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            assert_eq!(schedule, generate(&name, seed, &params, VolumePolicy::safe()), "{name}");
            // replaying it applies every event the generator picked
            let first = VolumeWorld::replay(&schedule);
            assert_eq!(first.skipped, 0, "{name}: a generated event did not fit on replay");
            assert_eq!(first.steps, schedule.events.len() as u64, "{name}");
            // and a second replay, and one through JSON, make the same history
            let again = VolumeWorld::replay(&schedule);
            assert_eq!(first, again, "{name}");
            let parsed = VolumeSchedule::from_json(&schedule.to_json()).expect("a schedule parses");
            assert_eq!(parsed, schedule, "{name}");
            assert_eq!(VolumeWorld::replay(&parsed), first, "{name}");
        }
    }
}

/// Across a block of seeds each layout exercises every actor and every rule: no count stays zero
#[test]
fn every_actor_acts_across_the_seeds() {
    for layout in VolumeLayout::ALL {
        let mut total = VolumeCoverage::default();
        for params in configurations().into_iter().filter(|p| p.layout == layout) {
            for seed in 0..COVERAGE_SEEDS {
                let schedule = generate("coverage", seed, &params, VolumePolicy::safe());
                total.add(&VolumeWorld::replay(&schedule).coverage);
            }
        }
        println!("{layout:?}: {:?}", total.counts());
        assert!(total.missing().is_empty(), "{layout:?} never reached {:?}", total.missing());
    }
}

/// The last `Holds` the history records of each slice and stripe is what the slice holds when the run
/// ends, written and durable, so the oracles judge what the slices did
#[test]
fn the_history_holds_what_every_slice_holds() {
    for params in configurations() {
        for seed in 0..SEEDS {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            let world = VolumeWorld::replay_world(&schedule);
            // the last record of each slice and stripe
            let mut last: BTreeMap<(SliceId, StripeRef), (Held, Held)> = BTreeMap::new();
            for (_, fact) in &world.history.facts {
                if let Fact::Holds { slice, stripe, written, durable } = fact {
                    last.insert((*slice, *stripe), (written.clone(), durable.clone()));
                }
            }
            // every slice's every stripe, the ones never recorded held empty
            for (slice, state) in &world.slices {
                for volume in params.layout.volume_ids() {
                    for stripe in params.layout.stripe_ids() {
                        let stripe = StripeRef::new(volume, stripe);
                        let written = state.effective(stripe);
                        let durable = state.durable(stripe);
                        let recorded = last
                            .get(&(*slice, stripe))
                            .cloned()
                            .unwrap_or_else(|| (Held::empty(), Held::empty()));
                        assert_eq!(recorded.0, Held { alloc: written.alloc, blocks: written.blocks }, "{name} slice {} {stripe}", slice.0);
                        assert_eq!(recorded.1, Held { alloc: durable.alloc, blocks: durable.blocks }, "{name} slice {} {stripe}", slice.0);
                    }
                }
            }
        }
    }
}

/// No missed mark leaves its placement group without a current position across the coverage seeds:
/// with every position marked missed, no rebuild has a source and the group's writes wait for ever
///
/// A restart's mark is left out, since a group whose every position restarted under write-back is
/// recovered from the positions current at its last flush (choice 6 of W26's page)
#[test]
fn no_missed_mark_leaves_a_group_nothing_current() {
    // every missed mark that left nothing current, by its run
    let mut stranded = Vec::new();
    for params in configurations() {
        for seed in 0..COVERAGE_SEEDS {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            let outcome = VolumeWorld::replay(&schedule);
            let truth = Truth::new(&outcome.history, &params, outcome.steps);
            // every missed mark the stripe table's groups committed, and the group just after it
            for (step, fact) in &outcome.history.facts {
                if let Fact::GroupCommitted { cmd: GroupCommand::Mark { writer, pg, pos, restarted: false, .. }, .. } = fact {
                    let state = truth.pg_at(*pg, *step);
                    if !state.pos_ids().into_iter().any(|p| state.current(p)) {
                        stranded.push(format!(
                            "{name}: writer {}'s mark of position {} at step {step} left group {} nothing current",
                            writer.0, pos.0, pg.0
                        ));
                    }
                }
            }
        }
    }
    assert!(stranded.is_empty(), "missed marks left a group nothing current:\n{}", stranded.join("\n"));
}

/// No rebuild or recovery brings a position current while its slice's bar for a volume is below its
/// group's bar across the coverage seeds: such a slice, current again, accepts the superseded writer's
/// resent writes after its successor touched the stripe, which P27 forbids (`x23-rebuild-below-bar`)
#[test]
fn no_rebuild_commits_a_slice_below_its_groups_bar() {
    // every slice a commit brought current below its group's bar, by its run
    let mut below = Vec::new();
    for params in configurations() {
        let layout = params.layout;
        for seed in 0..COVERAGE_SEEDS {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            let outcome = VolumeWorld::replay(&schedule);
            let truth = Truth::new(&outcome.history, &params, outcome.steps);
            // each slice's bar for each volume, as the history raises it
            let mut bars = BTreeMap::new();
            for (step, fact) in &outcome.history.facts {
                // a rebuild's or a recovery's commit: its group, placement group and positions
                let (group, pg, positions) = match fact {
                    Fact::BarRaised { slice, volume, to } => {
                        bars.insert((*slice, *volume), *to);
                        continue;
                    }
                    Fact::GroupCommitted { group, cmd: GroupCommand::RebuildCommit { pg, pos, .. } } => {
                        (*group, *pg, vec![*pos])
                    }
                    Fact::GroupCommitted { group, cmd: GroupCommand::RecoverAll { pg, positions, .. } } => {
                        (*group, *pg, positions.iter().map(|(pos, _)| *pos).collect())
                    }
                    _ => continue,
                };
                // the group as the commit found it, and every volume with a stripe in the placement group
                let before = truth.group_before(group, *step);
                let state = before.pg(pg);
                let volumes: Vec<_> = layout.stripes_of(pg).into_iter().map(|stripe| stripe.volume).collect();
                // every slice of a position the commit brought current is at or above each bar
                for pos in positions.into_iter().filter(|pos| !state.current(*pos)) {
                    for slice in state.slices(pos) {
                        for volume in &volumes {
                            let bar = bars.get(&(slice, *volume)).copied().unwrap_or_default();
                            if bar < before.bar(*volume) {
                                below.push(format!(
                                    "{name}: group {}'s commit at step {step} brought position {} current on slice {} at bar {} for volume {}, below the group's {}",
                                    pg.0, pos.0, slice.0, bar.0, volume.0, before.bar(*volume).0
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    below.sort();
    below.dedup();
    assert!(below.is_empty(), "rebuilds committed slices below their group's bar:\n{}", below.join("\n"));
}

/// No move installs its arrival while the arrival's bar for a volume is below its group's bar as the
/// move's begin left it, across the coverage seeds: no first touch that finished before the move
/// listed the arrival, and the move's copy may carry a number from before a takeover, so such an
/// arrival, a current position's slice from its install, accepts the superseded writer's resent writes
/// after its successor touched the stripe, which P27 forbids (`x23-move-below-bar`)
#[test]
fn no_move_installs_an_arrival_below_its_groups_bar() {
    // every arrival installed below its group's bar, by its run
    let mut below = Vec::new();
    for params in configurations() {
        let layout = params.layout;
        for seed in 0..COVERAGE_SEEDS {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            let outcome = VolumeWorld::replay(&schedule);
            let truth = Truth::new(&outcome.history, &params, outcome.steps);
            // each slice's bar for each volume, as the history raises it
            let mut bars = BTreeMap::new();
            for (step, fact) in &outcome.history.facts {
                // an arrival's install of its move's begin: its slice, placement group and epoch
                let (slice, pg, epoch) = match fact {
                    Fact::BarRaised { slice, volume, to } => {
                        bars.insert((*slice, *volume), *to);
                        continue;
                    }
                    Fact::Installed { slice, pg, epoch, role: Role::Arriving } => (*slice, *pg, *epoch),
                    _ => continue,
                };
                // the group as the move's begin left it: the first version at that epoch moving there
                let group = layout.group_of(pg);
                let begun = truth
                    .group_timeline(group)
                    .versions()
                    .iter()
                    .map(|(_, state)| state)
                    .find(|state| {
                        let state_pg = state.pg(pg);
                        state_pg.epoch == epoch && state_pg.moving.is_some_and(|moving| moving.to == slice)
                    })
                    .expect("an arrival is installed at an epoch its move's begin committed");
                // every volume with a stripe in the placement group is barred at the arrival at or above it
                let volumes: Vec<_> = layout.stripes_of(pg).into_iter().map(|stripe| stripe.volume).collect();
                for volume in volumes {
                    let bar = bars.get(&(slice, volume)).copied().unwrap_or_default();
                    if bar < begun.bar(volume) {
                        below.push(format!(
                            "{name}: group {}'s arrival on slice {} was installed at step {step} at bar {} for volume {}, below the group's {}",
                            pg.0, slice.0, bar.0, volume.0, begun.bar(volume).0
                        ));
                    }
                }
            }
        }
    }
    below.sort();
    below.dedup();
    assert!(below.is_empty(), "moves installed arrivals below their group's bar:\n{}", below.join("\n"));
}

/// Which commit a check judges: a rebuild's of one position, or a recovery's of every restarted one
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Commit {
    /// A rebuild's commit (`RebuildCommit`)
    Rebuild,
    /// A recovery's commit (`RecoverAll`)
    Recovery,
}

/// Every slice a rebuild's or a recovery's commit brought current lacking, durably, a write that had
/// to survive by the commit, a line each, across a block of seeds of every configuration
///
/// A write counts once it must survive: under write-through from its acknowledgement, under
/// write-back from the first flush to cover it.
///
/// # Arguments
///
/// * `commit` - Which commit to judge
/// * `seeds` - The seeds each configuration runs
fn commits_lacking_a_write(commit: Commit, seeds: Range<u64>) -> Vec<String> {
    // every slice that lacked a write at its commit, by its run
    let mut lacking = Vec::new();
    for params in configurations() {
        let layout = params.layout;
        for seed in seeds.clone() {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            let outcome = VolumeWorld::replay(&schedule);
            let truth = Truth::new(&outcome.history, &params, outcome.steps);
            for (step, fact) in &outcome.history.facts {
                // a commit of the kind judged: its group, its placement group and the positions it names
                let (group, pg, positions) = match (commit, fact) {
                    (Commit::Rebuild, Fact::GroupCommitted { group, cmd: GroupCommand::RebuildCommit { pg, pos, .. } }) => {
                        (*group, *pg, vec![*pos])
                    }
                    (Commit::Recovery, Fact::GroupCommitted { group, cmd: GroupCommand::RecoverAll { pg, positions, .. } }) => {
                        (*group, *pg, positions.iter().map(|(pos, _)| *pos).collect::<Vec<Pos>>())
                    }
                    _ => continue,
                };
                // the group as the commit found it; a position current already was brought nothing
                let state = truth.group_before(group, *step).pg(pg);
                for pos in positions.into_iter().filter(|pos| !state.current(*pos)) {
                    // every write of the placement group's stripes that must have survived by the commit
                    for write in &truth.acked {
                        if layout.pg_of(write.stripe.stripe) != pg || write.step > *step {
                            continue;
                        }
                        let due = match params.durability {
                            Durability::WriteThrough => true,
                            Durability::WriteBack => truth
                                .flush_covering(write.stripe.volume, write.label)
                                .is_some_and(|flushed| flushed <= *step),
                        };
                        if !due {
                            continue;
                        }
                        // is held, durably, by every slice of the position the commit brought current
                        let alloc = truth.alloc_of(write.stripe.volume, write.label);
                        for slice in state.slices(pos) {
                            if !holds_write(&truth.held_at(slice, write.stripe, *step).1, alloc, write) {
                                lacking.push(format!(
                                    "{name}: group {}'s {commit:?} at step {step} brought position {} current on slice {} lacking write {} of {}, acknowledged at step {}",
                                    pg.0, pos.0, slice.0, write.label, write.stripe, write.step
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    lacking.sort();
    lacking.dedup();
    lacking
}

/// What last made a position current by a step: the command its group committed and the step it
/// committed at, or the world's start for a position never marked by then
///
/// # Arguments
///
/// * `truth` - The ground truth
/// * `group` - The tablet group keeping the placement group
/// * `pg` - The placement group
/// * `pos` - The position, current at the step
/// * `by` - The step
fn made_current(truth: &Truth, group: GroupIx, pg: PgIx, pos: Pos, by: u64) -> String {
    // every version of the group by the step, and the last of them that held the position marked
    let versions: Vec<_> = truth
        .group_timeline(group)
        .versions()
        .iter()
        .take_while(|(step, _)| *step <= by)
        .collect();
    let Some(marked) = versions.iter().rposition(|(_, state)| !state.pg(pg).current(pos)) else {
        return "the start".to_string();
    };
    // the version after it brought the position current, by the command committed at its step
    let step = versions[marked + 1].0;
    let cmd = truth.history.facts.iter().find_map(|(at, fact)| match fact {
        Fact::GroupCommitted { group: committed, cmd } if *at == step && *committed == group => Some(cmd),
        _ => None,
    });
    // named by its kind alone
    let kind = match cmd {
        Some(GroupCommand::RebuildCommit { .. }) => "RebuildCommit",
        Some(GroupCommand::RecoverAll { .. }) => "RecoverAll",
        Some(_) => "another command",
        None => "no command",
    };
    format!("{kind} at step {step}")
}

/// Every write acknowledged while a position its group held current had not answered it, a line each
/// naming the command and the step that last made that position current, across a block of seeds of
/// every configuration
///
/// # Arguments
///
/// * `seeds` - The seeds each configuration runs
fn acks_past_a_current_position(seeds: Range<u64>) -> Vec<String> {
    // every acknowledgement past a current position that had not answered, by its run
    let mut past = Vec::new();
    for params in configurations() {
        let layout = params.layout;
        for seed in seeds.clone() {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            let outcome = VolumeWorld::replay(&schedule);
            let truth = Truth::new(&outcome.history, &params, outcome.steps);
            for write in &truth.acked {
                // the write's group as it stood at the acknowledgement
                let pg = layout.pg_of(write.stripe.stripe);
                let group = layout.group_of(pg);
                let state = truth.pg_at(pg, write.step);
                // every position it held current had answered the write
                for pos in state.pos_ids().into_iter().filter(|pos| state.current(*pos)) {
                    let slice = state.positions[usize::from(pos.0)];
                    if !answered(&truth, slice, write, write.step) {
                        past.push(format!(
                            "{name}: write {} of {} was acknowledged at step {} with position {} of group {} on slice {} current and not answering it, current since {}",
                            write.label,
                            write.stripe,
                            write.step,
                            pos.0,
                            pg.0,
                            slice.0,
                            made_current(&truth, group, pg, pos, write.step)
                        ));
                    }
                }
            }
        }
    }
    past.sort();
    past.dedup();
    past
}

/// The runs whose acknowledgements past a current position another hole makes, each with the node that
/// holds it: a write-through slice answered a resent write superseded against a discard it had not
/// synced, which its writer counted as held, and `KNOWN` holds as the run's P28
const KNOWN_ACKS: &[(&str, &str)] = &[("TwoVolumes-WriteThrough-7", "x23-superseded-before-sync")];

/// No write is acknowledged while a position its group holds current has not answered it, across the
/// coverage seeds: P28's first clause at every acknowledgement rather than its first break, each line
/// naming the rebuild's or the recovery's commit that made the position current behind the writer's
/// view (`x23-view-keeps-lifted-marks`); a run `KNOWN_ACKS` names is held to still break by its hole
#[test]
fn no_write_is_acknowledged_past_a_current_position() {
    let past = acks_past_a_current_position(0..COVERAGE_SEEDS);
    // the lines of a run another hole holds, and every other
    let known_run = |line: &String| KNOWN_ACKS.iter().any(|(run, _)| line.starts_with(&format!("{run}: ")));
    let (known, unknown): (Vec<String>, Vec<String>) = past.into_iter().partition(known_run);
    // a known run that no longer breaks
    let fixed: Vec<String> = KNOWN_ACKS
        .iter()
        .filter(|(run, _)| !known.iter().any(|line| line.starts_with(&format!("{run}: "))))
        .map(|(run, node)| format!("{run} ({node})"))
        .collect();
    assert!(
        unknown.is_empty() && fixed.is_empty(),
        "writes were acknowledged past a current position that had not answered:\n{}\nand no longer are:\n{}",
        unknown.join("\n"),
        fixed.join("\n")
    );
}

/// No rebuild brings a position current while its target lacks, durably, a write acknowledged before
/// the commit across the coverage seeds: the mark excused the target, the copy missed the write, and
/// the position, current, breaks P28 (`x23-rebuild-races-excused-writes`)
///
/// A recovery's commit is judged alike by `no_recovery_commits_a_position_lacking_an_acknowledged_write`.
#[test]
fn no_rebuild_commits_a_position_lacking_an_acknowledged_write() {
    let lacking = commits_lacking_a_write(Commit::Rebuild, 0..COVERAGE_SEEDS);
    assert!(
        lacking.is_empty(),
        "rebuilds committed positions lacking an acknowledged write:\n{}",
        lacking.join("\n")
    );
}

/// No recovery brings a position current while it lacks, durably, a write that had to survive by the
/// commit across the coverage seeds: a writer whose view kept a restart mark acknowledged a write the
/// recovery's listing missed, and the recovered position, current, breaks P28
/// (`x23-view-keeps-lifted-marks`)
#[test]
fn no_recovery_commits_a_position_lacking_an_acknowledged_write() {
    let lacking = commits_lacking_a_write(Commit::Recovery, 0..COVERAGE_SEEDS);
    assert!(
        lacking.is_empty(),
        "recoveries committed positions lacking an acknowledged write:\n{}",
        lacking.join("\n")
    );
}

/// A writer whose view kept a restart mark that a recovery lifted acknowledges nothing past the
/// recovered position (`x23-view-keeps-lifted-marks`)
///
/// Two volumes share placement group 0 under write-back. Writer 0's read marks position 0 restarted;
/// positions 1 and 2 restart, and writer 1's read marks both behind writer 0's back; a rebuild
/// recovers all three. Writer 0, its view still marking position 0 alone, writes, and its write
/// reaches positions 1 and 2 first: acknowledged then, position 0 is current and has not answered it,
/// which P28 forbids. A recovery's begin moves the epoch, so positions 1 and 2 refuse the write and
/// writer 0 reads the group again, waits on all three, and acknowledges once position 0 answers.
#[test]
fn a_recovery_fences_a_writer_that_kept_a_restart_mark() {
    let params = VolumeParams::by_hand(VolumeLayout::TwoVolumes, Durability::WriteBack);
    let mut built = VolumeBuilder::new("a-recovery-fences-a-writer", &params, VolumePolicy::safe());
    // placement group 0 is on slices 0, 2 and 4, one a node, and stripe 0 of each volume is in it
    let (first, second) = (WriterId(0), WriterId(1));
    let pg = PgIx(0);
    // each volume attached to a writer of its own
    for (writer, volume) in [(first, VolumeIx(0)), (second, VolumeIx(1))] {
        let op = built.op();
        assert!(built.apply(VolumeEvent::Attach { op, writer, volume }), "writer {} attaches", writer.0);
        built.settle();
    }
    // writer 0 writes stripe 0, and every position holds it
    let op = built.op();
    assert!(built.apply(VolumeEvent::Write { op, writer: first, stripe: StripeIx(0), blocks: vec![BlockIx(0)] }));
    built.settle();
    assert!(built.world.history.answered(op), "writer 0's first write is acknowledged");
    // position 0's node restarts, and writer 0's read of it marks it restarted
    assert!(built.apply(VolumeEvent::Crash { node: NodeId(0) }));
    assert!(built.apply(VolumeEvent::Restart { node: NodeId(0) }));
    built.settle();
    let op = built.op();
    assert!(built.apply(VolumeEvent::Read { op, writer: first, stripe: StripeIx(0), block: BlockIx(0), pos: Pos(0) }));
    built.settle();
    // positions 1 and 2 restart, and writer 1's read marks both, which writer 0 does not hear of
    for node in [NodeId(1), NodeId(2)] {
        assert!(built.apply(VolumeEvent::Crash { node }));
        assert!(built.apply(VolumeEvent::Restart { node }));
    }
    built.settle();
    let op = built.op();
    assert!(built.apply(VolumeEvent::Read { op, writer: second, stripe: StripeIx(0), block: BlockIx(0), pos: Pos(1) }));
    built.settle();
    // every position is marked for a restart, and writer 0's view marks position 0 alone
    let state = built.world.groups[&GroupIx(0)].latest().pg(pg).clone();
    assert!(
        state.pos_ids().iter().all(|pos| state.marks.get(pos).is_some_and(|mark| mark.restarted)),
        "every position is marked restarted: {state:?}"
    );
    let view = built.world.writers[&first].pg(pg).expect("writer 0 read the group").clone();
    assert!(!view.current(Pos(0)) && view.current(Pos(1)) && view.current(Pos(2)), "writer 0's view: {view:?}");
    // a rebuild recovers all three
    let op = built.op();
    assert!(built.apply(VolumeEvent::Rebuild { op, pg, pos: Pos(0) }));
    built.settle();
    let state = built.world.groups[&GroupIx(0)].latest().pg(pg).clone();
    assert!(state.pos_ids().iter().all(|pos| state.current(*pos)), "the recovery lifted every mark: {state:?}");
    // writer 0 writes stripe 0 again, and its write reaches positions 1 and 2, and is answered, first
    let write = built.op();
    assert!(built.apply(VolumeEvent::Write { op: write, writer: first, stripe: StripeIx(0), blocks: vec![BlockIx(1)] }));
    for slice in [SliceId(2), SliceId(4)] {
        let sent = |m: &Message| m.from == Endpoint::Writer(first) && m.to == Endpoint::Slice(slice) && matches!(m.body, Body::LaneWrite { .. });
        assert!(built.deliver(sent), "writer 0's write reaches slice {}", slice.0);
    }
    for slice in [SliceId(2), SliceId(4)] {
        let answer = |m: &Message| m.from == Endpoint::Slice(slice) && m.to == Endpoint::Writer(first) && matches!(m.body, Body::LaneAnswer { .. });
        assert!(built.deliver(answer), "slice {} answers writer 0's write", slice.0);
    }
    built.settle();
    // the write is acknowledged, every event fits on replay, and P28 holds
    let schedule = built.build();
    let outcome = VolumeWorld::replay(&schedule);
    assert_eq!(outcome.skipped, 0, "every built event fits on replay");
    assert!(
        matches!(outcome.history.ops[&write].outcome, Some(Outcome::Written { .. })),
        "writer 0's second write is acknowledged: {:?}",
        outcome.history.ops[&write]
    );
    let verdict = outcome.judge(&params);
    assert!(verdict.of(Property::P28).is_none(), "P28 broke: {}", verdict.of(Property::P28).expect("just found"));
}

/// A takeover completes no snapshot before it reconciles the tracts it inherited dirty
/// (`x23-snapshot-before-reconcile`): writer 0's write reaches two of stripe 0's three positions and
/// is lost to the third before writer 0 dies, writer 1 takes the volume over with tract 0 dirty and
/// takes a snapshot above the write, and a read of the snapshot at the position lacking the write and
/// one at a position holding it would answer differently, which P33 forbids. The snapshot completes
/// only once writer 1's first touches have made the positions agree, so both reads before them are
/// declined and both after them answer alike.
#[test]
fn a_takeover_completes_no_snapshot_before_reconciling() {
    let params = VolumeParams::by_hand(VolumeLayout::ThreeOnThree, Durability::WriteThrough);
    let mut built = VolumeBuilder::new("a-takeover-completes-no-snapshot-before-reconciling", &params, VolumePolicy::safe());
    // stripe 0 is in placement group 0, on slices 0, 2 and 4
    let (first, second) = (WriterId(0), WriterId(1));
    let volume = VolumeIx(0);
    // writer 0 attaches the volume
    let op = built.op();
    assert!(built.apply(VolumeEvent::Attach { op, writer: first, volume }), "writer 0 attaches");
    built.settle();
    // writer 0 writes block 0 of stripe 0, and its write reaches slices 0 and 2 and is lost to slice 4
    let write = built.op();
    assert!(built.apply(VolumeEvent::Write { op: write, writer: first, stripe: StripeIx(0), blocks: vec![BlockIx(0)] }));
    let lost = |m: &Message| m.from == Endpoint::Writer(first) && m.to == Endpoint::Slice(SliceId(4)) && matches!(m.body, Body::LaneWrite { .. });
    while built.deliver(|m| !lost(m)) {}
    built.drop_matching(lost);
    built.settle();
    assert!(!built.world.history.answered(write), "writer 0's write is not acknowledged");
    // writer 0 dies, and writer 1 takes the volume over with tract 0 dirty
    assert!(built.apply(VolumeEvent::WriterCrash { writer: first }));
    let op = built.op();
    assert!(built.apply(VolumeEvent::Takeover { op, writer: second, volume, from: first }), "writer 1 takes over");
    built.settle();
    let inherited = built.world.writers[&second].untouched();
    assert!(inherited.contains(&StripeIx(0)), "writer 1 inherited stripe 0's tract dirty: {inherited:?}");
    // writer 1 takes a snapshot, its boundary above writer 0's write
    let op = built.op();
    assert!(built.apply(VolumeEvent::Snapshot { op, writer: second }));
    built.settle();
    // whether the snapshot completed before any first touch
    let early = built.world.rows[&volume].latest().snapshots.iter().any(|snap| snap.complete);
    // a read of the snapshot at the position lacking the write, then at one holding it
    let mut reads = Vec::new();
    for pos in [Pos(2), Pos(0)] {
        let op = built.op();
        assert!(built.apply(VolumeEvent::SnapshotRead { op, volume, snapshot: SnapshotIx(0), stripe: StripeIx(0), block: BlockIx(0), pos }));
        built.settle();
        reads.push(op);
    }
    // writer 1 touches every stripe of the tract it inherited, and the snapshot completes
    for stripe in inherited {
        assert!(built.apply(VolumeEvent::Reconcile { writer: second, stripe }), "writer 1 touches stripe {}", stripe.0);
        built.settle();
    }
    assert!(built.world.writers[&second].inherited.is_empty(), "writer 1 reconciled every tract it inherited");
    assert!(
        built.world.rows[&volume].latest().snapshots.iter().any(|snap| snap.complete),
        "writer 1 completed its snapshot once reconciled"
    );
    // and both positions are read again
    for pos in [Pos(2), Pos(0)] {
        let op = built.op();
        assert!(built.apply(VolumeEvent::SnapshotRead { op, volume, snapshot: SnapshotIx(0), stripe: StripeIx(0), block: BlockIx(0), pos }));
        built.settle();
        reads.push(op);
    }
    // every event fits on replay, and P33 holds
    let schedule = built.build();
    let outcome = VolumeWorld::replay(&schedule);
    assert_eq!(outcome.skipped, 0, "every built event fits on replay");
    let verdict = outcome.judge(&params);
    assert!(verdict.of(Property::P33).is_none(), "P33 broke: {}", verdict.of(Property::P33).expect("just found"));
    // the reads before the touches are declined, the snapshot incomplete, and those after answer alike
    assert!(!early, "writer 1 completed its snapshot before reconciling the tract it inherited");
    let answers: Vec<_> = reads.iter().map(|op| outcome.history.ops[op].outcome.clone()).collect();
    assert!(answers[..2].iter().all(|answer| matches!(answer, Some(Outcome::Declined(_)))), "the early reads: {answers:?}");
    let labels: Vec<_> = answers[2..]
        .iter()
        .map(|answer| match answer {
            Some(Outcome::Read { label, .. }) => *label,
            other => panic!("a read of the complete snapshot is answered: {other:?}"),
        })
        .collect();
    assert_eq!(labels[0], labels[1], "both positions answer the snapshot alike");
}

/// Deliver every message in flight that can cross but those held back, and sync every slice with
/// something to sync, until nothing else is left to do
///
/// # Arguments
///
/// * `built` - The schedule being built
/// * `held` - Which messages stay in flight
fn settle_holding(built: &mut VolumeBuilder, held: impl Fn(&Message) -> bool) {
    // bounded, as a resend loop could otherwise run forever
    for _ in 0..10_000 {
        let enabled = built.world.enabled(u8::MAX);
        // a message not held back crosses first, then a slice syncs
        if let Some(msg) = enabled.deliver.into_iter().find(|msg| !held(msg)) {
            built.apply(VolumeEvent::Deliver { msg });
        } else if let Some(slice) = enabled.sync.first() {
            built.apply(VolumeEvent::Sync { slice: *slice });
        } else {
            break;
        }
    }
}

/// A rebuild lays its sources' view of a snapshot over its target's own copy of it
/// (`x23-rebuild-keeps-stale-copies`): writer 0's write B of a block reaches two of stripe 0's three
/// positions and is lost to the third, which is marked, and a snapshot is taken at B. While the
/// rebuild of the marked position copies, a write C past the boundary reaches it before the copy, and
/// its first write past the boundary copies its stale chunk, holding the older write A, for the
/// snapshot. A copy naming only its sources' snapshot copies, of which there are none, leaves that
/// copy, and a read of the complete snapshot there answers A, older than B at or below the boundary,
/// which P33 forbids. The copy carries the snapshot as its sources hold it and lays it over the
/// target's own, so the rebuilt position and one that held B answer B alike.
#[test]
fn a_rebuild_lays_its_sources_snapshot_over_its_targets_copy() {
    let params = VolumeParams::by_hand(VolumeLayout::ThreeOnThree, Durability::WriteThrough);
    let mut built = VolumeBuilder::new("a-rebuild-lays-its-sources-snapshot-over-its-targets-copy", &params, VolumePolicy::safe());
    // stripe 0 is in placement group 0, on slices 0, 2 and 4
    let first = WriterId(0);
    let (volume, pg, stripe) = (VolumeIx(0), PgIx(0), StripeIx(0));
    // writer 0 attaches the volume
    let op = built.op();
    assert!(built.apply(VolumeEvent::Attach { op, writer: first, volume }), "writer 0 attaches");
    built.settle();
    // the label an acknowledged write was given
    let label = |built: &VolumeBuilder, op: OpId| match &built.world.history.ops[&op].outcome {
        Some(Outcome::Written { label }) => *label,
        other => panic!("write {} is acknowledged: {other:?}", op.0),
    };
    // write A of block 0 is held by every position
    let write_a = built.op();
    assert!(built.apply(VolumeEvent::Write { op: write_a, writer: first, stripe, blocks: vec![BlockIx(0)] }));
    built.settle();
    let a = label(&built, write_a);
    // write B of block 0 reaches slices 0 and 2 and is lost to slice 4
    let write_b = built.op();
    assert!(built.apply(VolumeEvent::Write { op: write_b, writer: first, stripe, blocks: vec![BlockIx(0)] }));
    let lost = |m: &Message| m.from == Endpoint::Writer(first) && m.to == Endpoint::Slice(SliceId(4)) && matches!(m.body, Body::LaneWrite { .. });
    while built.deliver(|m| !lost(m)) {}
    built.drop_matching(lost);
    built.settle();
    // its straggler bound passes with position 2 silent, which is marked, and B is acknowledged
    let number = *built.world.writers[&first].writes.keys().next().expect("write B is in flight");
    assert!(built.apply(VolumeEvent::Straggler { writer: first, write: number }), "position 2 is a straggler");
    built.settle();
    let b = label(&built, write_b);
    assert!(!built.world.groups[&GroupIx(0)].latest().pg(pg).current(Pos(2)), "position 2 is marked");
    // a snapshot is taken at write B, and completes
    let op = built.op();
    assert!(built.apply(VolumeEvent::Snapshot { op, writer: first }));
    built.settle();
    let snapshot = built.world.rows[&volume].latest().snapshots.first().cloned().expect("the row names the snapshot");
    assert!(snapshot.complete && b <= snapshot.boundary, "the snapshot is complete at or past write B: {snapshot:?}");
    // a rebuild of position 2 lists its sources, and its copies to slice 4 are held back
    let copy = |m: &Message| m.to == Endpoint::Slice(SliceId(4)) && matches!(m.body, Body::Copy { .. });
    let rebuild = built.op();
    assert!(built.apply(VolumeEvent::Rebuild { op: rebuild, pg, pos: Pos(2) }));
    settle_holding(&mut built, copy);
    assert_eq!(built.world.drivers[&rebuild].phase, DriverPhase::Copying, "the rebuild is copying");
    // write C of block 0, past the boundary, reaches slice 4 before the copy: its first write past the
    // boundary there copies the stale chunk, holding write A, for the snapshot
    let write_c = built.op();
    assert!(built.apply(VolumeEvent::Write { op: write_c, writer: first, stripe, blocks: vec![BlockIx(0)] }));
    settle_holding(&mut built, copy);
    assert!(label(&built, write_c) > snapshot.boundary, "write C is past the boundary");
    let stale = built.world.slices[&SliceId(4)].effective(StripeRef::new(volume, stripe));
    assert_eq!(stale.copies.get(&snapshot.id).map(|copy| copy[0]), Some(a), "slice 4 copied its stale chunk");
    // the copies are laid, and the rebuild commits
    assert!(built.deliver(copy), "the rebuild's copy reaches slice 4");
    built.settle();
    assert!(built.world.groups[&GroupIx(0)].latest().pg(pg).current(Pos(2)), "the rebuild committed");
    // a read of the complete snapshot at the rebuilt position, then at one that held write B
    let mut reads = Vec::new();
    for pos in [Pos(2), Pos(0)] {
        let op = built.op();
        assert!(built.apply(VolumeEvent::SnapshotRead { op, volume, snapshot: snapshot.id, stripe, block: BlockIx(0), pos }));
        built.settle();
        reads.push(op);
    }
    // every event fits on replay, and P33 holds
    let schedule = built.build();
    let outcome = VolumeWorld::replay(&schedule);
    assert_eq!(outcome.skipped, 0, "every built event fits on replay");
    let verdict = outcome.judge(&params);
    assert!(verdict.of(Property::P33).is_none(), "P33 broke: {}", verdict.of(Property::P33).expect("just found"));
    // and each read answers write B, from the position it tried first
    for (op, slice) in reads.into_iter().zip([SliceId(4), SliceId(0)]) {
        match &outcome.history.ops[&op].outcome {
            Some(Outcome::Read { label, from }) => {
                assert_eq!((*label, *from), (b, ReadFrom::Slice(slice)), "a read of the snapshot at slice {}", slice.0)
            }
            other => panic!("a read of the complete snapshot is answered: {other:?}"),
        }
    }
}

/// A move's arrival refuses the writer its group barred (`x23-move-below-bar`): writer 0's write to
/// stripe 0 reaches two of its three positions and stays in flight, and a move of the third position
/// reads the group and the row, writer 0's number, before writer 1 takes the volume over and touches
/// the stripe. No first touch lists the arrival, which the move begins only then, and its copy carries
/// writer 0's number, so an arrival installed with no bar of its own accepts writer 0's write, sent
/// again at the epoch it reads, at a current position of a stripe writer 1 touched, which P27 forbids.
/// The begin's install carries the group's bars to the arrival, which refuses the write `Barred`.
#[test]
fn a_moves_arrival_refuses_the_writer_its_group_barred() {
    let params = VolumeParams::by_hand(VolumeLayout::ThreeOnThree, Durability::WriteThrough);
    let mut built = VolumeBuilder::new("a-moves-arrival-refuses-the-writer-its-group-barred", &params, VolumePolicy::safe());
    // stripe 0 is in placement group 0, on slices 0, 2 and 4, and position 2 moves to slice 5
    let (first, second) = (WriterId(0), WriterId(1));
    let (volume, pg, stripe, arrival) = (VolumeIx(0), PgIx(0), StripeIx(0), SliceId(5));
    // writer 0 attaches the volume
    let op = built.op();
    assert!(built.apply(VolumeEvent::Attach { op, writer: first, volume }), "writer 0 attaches");
    built.settle();
    // writer 0's write of block 0 reaches slices 0 and 2, and its message to slice 4 is held back
    let write = built.op();
    assert!(built.apply(VolumeEvent::Write { op: write, writer: first, stripe, blocks: vec![BlockIx(0)] }));
    let to_old = |m: &Message| {
        m.from == Endpoint::Writer(first) && matches!(m.to, Endpoint::Slice(slice) if slice != arrival)
    };
    let to_four = |m: &Message| m.from == Endpoint::Writer(first) && m.to == Endpoint::Slice(SliceId(4));
    settle_holding(&mut built, to_four);
    assert!(!built.world.history.answered(write), "writer 0's write is in flight");
    // a move of position 2 reads the group and the row, writer 0's number, and its begin is held back
    let moving = built.op();
    let begin = move |m: &Message| {
        m.from == Endpoint::Driver(moving) && matches!(m.body, Body::GroupPropose(GroupCommand::MoveBegin { .. }))
    };
    assert!(built.apply(VolumeEvent::Move { op: moving, pg, pos: Pos(2), to: arrival }));
    settle_holding(&mut built, |m| to_four(m) || begin(m));
    assert_eq!(built.world.drivers[&moving].phase, DriverPhase::Beginning, "the move's begin is held back");
    // writer 1 takes the volume over and touches stripe 0, which it inherited dirty; stripe 1, in the
    // same tract, is placed on slice 5 too, and is left untouched, since its listing would raise the
    // arrival's bar
    let op = built.op();
    assert!(built.apply(VolumeEvent::Takeover { op, writer: second, volume, from: first }), "writer 1 takes over");
    settle_holding(&mut built, |m| to_four(m) || begin(m));
    let inherited = built.world.writers[&second].untouched();
    assert!(inherited.contains(&stripe), "writer 1 inherited stripe 0's tract dirty: {inherited:?}");
    assert!(built.apply(VolumeEvent::Reconcile { writer: second, stripe }), "writer 1 touches stripe 0");
    settle_holding(&mut built, |m| to_four(m) || begin(m));
    let touched = |built: &VolumeBuilder| {
        built.world.history.facts.iter().any(|(_, fact)| {
            matches!(fact, Fact::Touched { writer, stripe: s, .. } if *writer == second && *s == StripeRef::new(volume, stripe))
        })
    };
    assert!(touched(&built), "writer 1 touched stripe 0");
    // the move begins: it installs, lists, copies under writer 0's number and switches, while writer
    // 0's messages to the old slices stay held
    assert!(built.deliver(begin), "the move's begin reaches the group");
    settle_holding(&mut built, to_old);
    assert!(matches!(built.world.history.ops[&moving].outcome, Some(Outcome::Done)), "the move switched");
    let positions = built.world.groups[&GroupIx(0)].latest().pg(pg).positions.clone();
    assert_eq!(positions, vec![SliceId(0), SliceId(2), arrival], "slice 5 holds position 2");
    // writer 0 resends and reads the group, then sends its write again at the new epoch, and only its
    // message to slice 5 crosses
    assert!(built.apply(VolumeEvent::Resend { who: Endpoint::Writer(first) }), "writer 0 resends");
    settle_holding(&mut built, to_old);
    // every event fits on replay, and P27 holds
    let schedule = built.build();
    let outcome = VolumeWorld::replay(&schedule);
    assert_eq!(outcome.skipped, 0, "every built event fits on replay");
    let verdict = outcome.judge(&params);
    assert!(verdict.of(Property::P27).is_none(), "P27 broke: {}", verdict.of(Property::P27).expect("just found"));
    // and slice 5 refused writer 0's write by name
    let truth = Truth::new(&outcome.history, &params, outcome.steps);
    let old = truth.number_of(first).expect("writer 0 attached");
    let refused = outcome.history.facts.iter().any(|(_, fact)| match fact {
        Fact::WriteRefused { slice, stripe: refused, label, refusal: Refusal::Barred } => {
            *slice == arrival && *refused == StripeRef::new(volume, stripe) && label.writer == old
        }
        _ => false,
    });
    assert!(refused, "slice 5 refused writer 0's write Barred");
}

/// No tract reads clean in its volume's row while the writer the row names has a write into it in
/// flight across the coverage seeds: a takeover reconciles only the dirty tracts, so a write in flight
/// in a clean one is left for no successor to reconcile (W16's tract rule, `x23-resent-clear`)
///
/// A write is in flight from its sending until every current position holds it or is marked, as the
/// writer counts it, and a writer the row no longer names is left out, since its successor reconciles
/// what it had out.
#[test]
fn no_tract_reads_clean_under_its_writers_write_in_flight() {
    // the first step each write was in flight in a tract its row named clean, by its run
    let mut clean: BTreeMap<(String, u8, String), (u64, u8)> = BTreeMap::new();
    for params in configurations() {
        for seed in 0..COVERAGE_SEEDS {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            let mut world = VolumeWorld::new(&schedule.params, schedule.policy);
            for event in &schedule.events {
                world.apply(event);
                // every running writer its volume's row still names
                for writer in world.writers.values().filter(|writer| writer.runs()) {
                    let row = world.rows[&writer.volume].latest();
                    if row.writer != writer.number {
                        continue;
                    }
                    // each write it has in flight in a tract the row names clean
                    for write in writer.writes.values() {
                        let tract = writer.layout.tract_of(write.stripe);
                        if !row.dirty.contains(&tract) {
                            let key = (name.clone(), writer.id.0, write.label.to_string());
                            clean.entry(key).or_insert((world.step, tract.0));
                        }
                    }
                }
            }
        }
    }
    // one line a write, at the first step it was so
    let lines: Vec<String> = clean
        .iter()
        .map(|((run, writer, label), (step, tract))| {
            format!("{run}: writer {writer}'s write {label} was in flight in tract {tract}, clean in the row, at step {step}")
        })
        .collect();
    assert!(lines.is_empty(), "tracts read clean under a write in flight:\n{}", lines.join("\n"));
}

/// What the safe policy is known to break across the coverage seeds, by the found node that holds
/// each hole, every entry a run and a property, or a run and the progress bound it broke
///
/// The safe policy as the pages write it is not yet safe: the oracles found holes in the pages'
/// rules (`x23-oracles`, 2026-12-31), each filed as a node of X23 and noted on W26's page. An entry
/// leaves this list in the change that fixes its hole; a break not on it, or an entry that no longer
/// breaks, fails the test. Attribution is by switching each hole's rule off in turn, or by a trace.
///
/// A fix moves the runs it changes. `x23-marks-from-stale-views` (2026-12-31) changed which marks
/// commit and which first touches time out, and 46 of the 96 runs generate differently from the step
/// a mark was refused or a timeout not offered. Every break before that step stayed as it was. Its own
/// run and the two triage runs whose marks had left a group nothing current no longer break; the
/// other breaks after it were attributed again by their shape: an acknowledgement on a view keeping a
/// lifted mark, or a rebuild committed while its target lacked a write durably. Any other break went
/// to triage.
///
/// `x23-older-boundaries` (2026-12-31) has a write carry every snapshot boundary its row names, which
/// changes only what a slice copies, so only snapshot reads answer differently: four runs, each at
/// its snapshot answers alone. Its three runs that broke past a boundary no longer do, nor triage's
/// ThreeOnThree-WriteThrough-14, the same shape. Two runs it held break as before, each traced to a
/// hole of its own: ThreeOnThree-WriteThrough-6's later break, which its first had hidden, and
/// ThreeOnThree-WriteBack-0, which a switch had put down to it.
///
/// `x23-rebuild-below-bar` (2026-12-31) conditions a rebuild's and a recovery's commit on the group's
/// bar being at most the writer number their copies carried, and copies to every target, so a refused
/// commit or a recovery's extra copy moves 61 of the 96 runs from the step it first changed one. Every
/// break before that step stayed as it was. Its own run's P27 no longer breaks, the commit it came
/// from refused. Thirteen other entries went after their run's divergence, among them
/// ThreeOnThree-WriteBack-0, the one run that showed `x23-rebuild-keeps-stale-copies`, whose hole
/// stands by its trace. Seven breaks came after their run's divergence and were attributed by their
/// shape: three acknowledgements on views keeping a lifted mark, and two rebuilds committed while
/// their target lacked an acknowledged write its mark had excused, one still in flight to it. Two
/// went to triage. Eight entries' runs and properties survived the divergence naming another break,
/// each judged again by its shape: ThreeOnFive-WriteThrough-12's P28 moved from triage to a view
/// keeping a lifted mark, TwoVolumes-WriteThrough-8's P28 to the rebuild its P30 came from, and
/// ThreeOnThree-WriteBack-11's P33 to triage; the other five kept their node.
///
/// `x23-rebuild-races-excused-writes` (2026-12-31) begins every rebuild with a commit that moves the
/// group's epoch, installs that epoch at every position before it lists, and has a writer wait on the
/// position it rebuilds, so all 96 runs generate differently from their first rebuild, the earliest
/// at step 124. Every break before that step stayed as it was. Its own six entries no longer break,
/// nor any of `x23-view-keeps-lifted-marks`' ten, two of which were traced to the same race seen
/// from the writer: a write that left after the listing, acknowledged on a view the commit had not
/// reached. Twenty-six entries went, triage's eight among them, untraced; two survived, both
/// `x23-resent-clear`'s. Thirteen breaks came after their run's divergence, each traced: six of the
/// progress bound to the fence's slower rebuilds, five to a writer that never learned a stripe's
/// allocation count, one to a slice admitting a superseded writer's write on the row's word, and one
/// to a snapshot completed before its writer reconciled.
///
/// `x23-resent-clear` (2026-12-31) conditions a tract's clear on the row's version as well as the
/// writer number, and has a writer act on a row's answer about a tract only as its own request's: a
/// clear's by its version, a mark's no older than the newest row it has seen and never on a tract it
/// is clearing. `no_tract_reads_clean_under_its_writers_write_in_flight` found the hole in 18 runs
/// the oracles had seen in two: in 15 a resent clear committed after a later mark, in three a late
/// answer to a mark's copy made the writer take a clean or clearing tract for dirty. A clear refused at
/// a moved version moves 57 of the 96 runs, the earliest at step 24, and every break before its
/// run's divergence stayed as it was. Both of this node's breaks went: ThreeOnThree-WriteThrough-3's,
/// and ThreeOnThree-WriteBack-3's, which breaks P30 again later from another hole, a restarted
/// write-back slice answering a FLUSH synced though it lost the write it had answered. Two progress
/// entries went after their run's divergence, and three of the fenced rebuilds' moved, each traced to a
/// rebuild in the calm outlasting the bound.
///
/// `x23-safe-triage` (2026-12-31) traced the eight breaks triage last held, each replayed from the
/// schedule dbcc71e1 generated, on that tree, with the per-step checks added since beside it. Three
/// were a restarted write-back slice answering its writer's FLUSH synced, by three paths
/// (`x23-restarted-slice-answers-flush`); one was the rebuild race seen from the writer, which the
/// fence has closed since; two were writes acknowledged at an allocation count their writer never
/// learned (`x23-unlearned-allocation-count`); one was a rebuild in the calm outlasting the
/// progress bound with no fence in it (`x23-fenced-rebuilds-outlast-progress`); and one is a hole
/// of its own: a rebuild's commit is not conditioned on its sources staying current, so a source a
/// takeover's touch marked after the listing brought back the old writer's unacknowledged write
/// (`x23-rebuild-from-a-source-marked-since`). Seeds 16 to 63 of each configuration, run once on
/// c9ecfd84 and not held here, broke 46 times in 40 of 288 runs: ten from an unlearned count, five
/// from a restarted slice's FLUSH, five from a write-through slice answering a write `Superseded`
/// against a discard it had not synced (`x23-superseded-before-sync`), two from a rebuild's copy
/// lowering an earlier writer's write its target took after the listing
/// (`x23-copy-lowers-an-earlier-writers-write`), and 24 left to `x23-wider-seeds-triage`.
///
/// `x23-view-keeps-lifted-marks` (2026-12-31) begins every recovery with a commit that moves the
/// group's epoch and installs it at every position before the listing, as a rebuild's begin does, so
/// each of the 166 runs of seeds 0 to 63 that recovers a group generates differently from its first
/// recovery, and no other run moves. Every break before its run's divergence stayed as it was. No
/// generated seed showed the hole, a writer whose view kept a restart mark that a recovery lifted
/// after another volume's writer marked the rest behind its back, which
/// `a_recovery_fences_a_writer_that_kept_a_restart_mark` builds by hand. Two entries went after their
/// run's divergence: ThreeOnThree-WriteBack-0's progress, and ThreeOnThree-WriteBack-3's P30, whose
/// hole stands by its trace. Five breaks came after their run's divergence, each traced:
/// ThreeOnThree-WriteBack-5's P30 to a restarted slice answering a FLUSH synced though it lost the
/// write, and four of `TwoVolumes` under write-back to the progress bound, each run with a recovery
/// in the calm, 68 to 277 steps from its begin to its commit, and each work finishing 8 to 50 steps
/// past the bound. ThreeOnFive-WriteBack-4's P33 survived the divergence, the same break six steps
/// later. Seeds 16 to 63, run once and not held here, broke 53 times in 47 of 288 runs, against 46 in
/// 40 before: the progress bound 23 times rather than 15, 19 of them `TwoVolumes` under write-back,
/// each finishing late but for ThreeOnThree-WriteBack-25's fenced rebuild, still copying at the run's
/// end; one P31 came, TwoVolumes-WriteBack-37's, untraced and left to `x23-wider-seeds-triage`; and
/// two went, one of a restarted slice's FLUSH and one of an unlearned allocation count.
///
/// `x23-snapshot-before-reconcile` (2026-12-31) has a writer complete its own snapshot, as an old
/// writer's, only once every tract it inherited dirty is reconciled, so 33 of the 96 runs, and 96 of
/// the 384 of seeds 0 to 63, generate differently from the step a snapshot was first held back, the
/// earliest at step 90. Every break before its run's divergence stayed as it was. Its own entry went,
/// and after their run's divergence so did ThreeOnThree-WriteThrough-0's P27,
/// `x23-row-vouches-superseded-writer`'s only one, whose hole stands by its trace, and
/// TwoVolumes-WriteBack-3's progress. `a_takeover_completes_no_snapshot_before_reconciling` builds the
/// hole by hand. Six breaks came after their run's divergence, each traced: ThreeOnFive-WriteBack-1's
/// P30 to a restarted slice answering a FLUSH synced though it lost the write, TwoVolumes-WriteThrough-1's
/// progress to a fenced rebuild in the calm, and four takeovers that completed past the bound, a bound
/// no coverage seed broke before, filed as `x23-takeovers-outlast-progress` as the user chose. In three
/// the held snapshot lay on the takeover's path: a detaching writer clears only once its snapshots
/// complete, a snapshot's commit refused a clear sent at the version before it, and a successor
/// inherited a snapshot its superseded writer could no longer complete. In ThreeOnThree-WriteThrough-0
/// no snapshot did, its last clear waiting on its host's writes. TwoVolumes-WriteBack-4's and -14's
/// progress survived the divergence, each with a recovery in the calm. So 16 known breaks are 19. Seeds
/// 16 to 63, run once and not held here, broke 51 times in 46 of 288 runs, against 53 in 47: nine went,
/// ThreeOnFive-WriteThrough-18's P33, a read that changed as this hole's did, among them, and seven
/// came, five of an unlearned allocation count, and a P27 and a progress bound left to
/// `x23-wider-seeds-triage`.
///
/// `x23-rebuild-keeps-stale-copies` (2026-12-31) has a rebuild's copy, and a first touch's, carry
/// every snapshot boundary the row or a source knows and each snapshot as the sources hold it, their
/// copy or else their live blocks at or below its boundary; the target learns the boundaries durably
/// and lays each snapshot over its own copy. Its entry was empty already, and
/// `a_rebuild_lays_its_sources_snapshot_over_its_targets_copy` builds the hole by hand. Twenty of the
/// 384 runs of seeds 0 to 63, five of the 96 here, generate differently by the network's bookkeeping
/// alone: a listing or a copy that holds more is another message to its window of duplicates and its
/// deliveries, and no actor chose otherwise at any run's divergence. `Adopted::lacked_by` changed one
/// first touch's decision, a step after TwoVolumes-WriteThrough-50 had diverged. Every break before
/// its run's divergence stayed as it was. TwoVolumes-WriteBack-5's progress moved from a takeover to
/// a write after its run's divergence, two recoveries in the calm ahead of it, and
/// TwoVolumes-WriteBack-2's takeover survived its run's. So 19 known breaks stay 19. Seeds 16 to 63,
/// run once and not held here, broke 49 times in 45 of 288 runs, against 51 in 46: three of triage's
/// P33, each a snapshot read past its boundary, went in runs that did not diverge, and
/// ThreeOnFive-WriteThrough-63's P29 and P34, of an unlearned allocation count, after its run's
/// divergence; two progress bounds came, traced to a takeover and a fenced rebuild in the calm, and one
/// P31, traced to a hole of its own: TwoVolumes-WriteThrough-50's first touch began again at a new
/// epoch, and a copy its first attempt had sent landed after the new touch found its write superseded
/// (`x23-touch-copy-outlives-its-epoch`).
///
/// `x23-move-below-bar` (2026-12-31) has a move's begin, installed at its arrival, carry each
/// volume's bar in the group as the begin left it, and the arrival raise its own bar to it before it
/// answers. No safe seed showed the hole, and `a_moves_arrival_refuses_the_writer_its_group_barred`
/// builds it by hand; before it `no_move_installs_an_arrival_below_its_groups_bar` found 28 arrivals
/// installed below their group's bar in 25 of the 96 runs. An arrival so raised admits its writer's requests without reading the row first,
/// and refuses a superseded writer by name, so 23 of the 96 runs, and 106 of the 384 of seeds 0 to 63,
/// generate differently from a step after such an install, the earliest at step 149, and 78. Every
/// break before its run's divergence stayed as it was. After their run's divergence
/// TwoVolumes-WriteBack-2's progress went, and TwoVolumes-WriteBack-5's moved from a write to its
/// takeover, behind two recoveries in the calm. Six breaks came, each traced: ThreeOnFive-WriteBack-2's
/// P28 and P30 to a restarted slice answering a FLUSH synced though it lost the write,
/// TwoVolumes-WriteThrough-7's P28 to a write-through slice answering a resent write superseded
/// against a discard it had not synced, the first coverage seed to show `x23-superseded-before-sync`,
/// which `KNOWN_ACKS` holds to that hole in `no_write_is_acknowledged_past_a_current_position` too,
/// and the progress of ThreeOnThree-WriteBack-2, TwoVolumes-WriteBack-13 and TwoVolumes-WriteThrough-10
/// to fenced rebuilds and recoveries in the calm. TwoVolumes-WriteBack-9's progress survived its run's
/// divergence. So 19 known breaks are 24. Seeds 16 to 63, run once and not held here, broke 53 times
/// in 49 of 288 runs, against 49 in 45. Six went, two P33 of snapshot reads older than a write at or
/// below the boundary, a P30 and three progress bounds, two of which moved to a write. Ten came after
/// their run's divergence: four P30 traced to restarted slices answering a FLUSH after losing the
/// write, four progress bounds to fenced rebuilds and recoveries in the calm, ThreeOnThree-WriteBack-57's
/// P31 to the oracle, which knows an unacknowledged discard only from its first journal though its
/// writer read it back from its buffer before (`x23-discard-read-from-the-buffer`), and
/// ThreeOnFive-WriteBack-40's P33 to a rebuild's copy behind its target's count, which lays none of its
/// snapshots over the stale copy the target made at a discard (`x23-copy-behind-a-discard-drops-snapshots`).
const KNOWN: &[(&str, &[(&str, &str)])] = &[
    // a writer's view keeps a mark a rebuild or a recovery lifted, and acknowledges a write the position,
    // current again, lacks; no safe seed shows it since x23-rebuild-races-excused-writes fenced a rebuild's
    // begin, nor ever showed a recovery's, which a_recovery_fences_a_writer_that_kept_a_restart_mark builds
    ("x23-view-keeps-lifted-marks", &[]),
    // a writer completed its own snapshot before touching the tracts it inherited dirty; fixed, and
    // a_takeover_completes_no_snapshot_before_reconciling builds it
    ("x23-snapshot-before-reconcile", &[]),
    // a rebuild's or a recovery's begin and install round, and every writer's resend at its epoch, take a
    // rebuild or a recovery in the calm past the progress bound
    (
        "x23-fenced-rebuilds-outlast-progress",
        &[
            ("ThreeOnThree-WriteBack-2", "progress-write"),
            ("ThreeOnFive-WriteBack-10", "progress-mark"),
            ("TwoVolumes-WriteThrough-1", "progress-mark"),
            ("TwoVolumes-WriteThrough-10", "progress-mark"),
            ("TwoVolumes-WriteThrough-13", "progress-write"),
            ("TwoVolumes-WriteBack-4", "progress-write"),
            ("TwoVolumes-WriteBack-9", "progress-mark"),
            ("TwoVolumes-WriteBack-12", "progress-write"),
            ("TwoVolumes-WriteBack-13", "progress-mark"),
            ("TwoVolumes-WriteBack-14", "progress-write"),
            ("TwoVolumes-WriteBack-15", "progress-write"),
        ],
    ),
    // a takeover in the calm completes past the progress bound, behind the snapshot it holds to its
    // first touches, since a detaching writer clears only once its snapshots complete and a snapshot's
    // commit refuses a clear sent at the version before it, or behind recoveries in the calm
    (
        "x23-takeovers-outlast-progress",
        &[
            ("ThreeOnThree-WriteThrough-0", "progress-takeover"),
            ("ThreeOnThree-WriteBack-0", "progress-takeover"),
            ("TwoVolumes-WriteBack-5", "progress-takeover"),
        ],
    ),
    // a writer learns a stripe's allocation count only at a first touch, so it writes or discards a
    // stripe of a tract clean at its attach at a count it never learned
    (
        "x23-unlearned-allocation-count",
        &[
            ("ThreeOnFive-WriteThrough-4", "P33"),
            ("ThreeOnFive-WriteThrough-10", "P29"),
            ("ThreeOnFive-WriteThrough-10", "P31"),
            ("ThreeOnFive-WriteThrough-10", "P33"),
            ("ThreeOnFive-WriteThrough-10", "P34"),
        ],
    ),
    // a slice cut off through a takeover admits the superseded writer's deferred write once the row
    // names a writer at or above it; no safe seed shows it since x23-snapshot-before-reconcile moved
    // ThreeOnThree-WriteThrough-0, and it stands by its trace
    ("x23-row-vouches-superseded-writer", &[]),
    // a write-back slice restarted after answering a write answers its writer's FLUSH synced though it
    // lost the write, so the writer clears the tract with a current position lacking it
    (
        "x23-restarted-slice-answers-flush",
        &[
            ("ThreeOnThree-WriteBack-5", "P30"),
            ("ThreeOnFive-WriteBack-1", "P30"),
            ("ThreeOnFive-WriteBack-2", "P28"),
            ("ThreeOnFive-WriteBack-2", "P30"),
        ],
    ),
    // a rebuild's commit is not conditioned on its sources staying current, so a source marked
    // after the listing brings back what its mark excluded; no safe seed shows it, and it stands by
    // its trace
    ("x23-rebuild-from-a-source-marked-since", &[]),
    // a write-through slice answers a write superseded against a discard it has not synced, which
    // its writer counts as held; five breaks of seeds 16 to 63 showed it, and since x23-move-below-bar
    // one coverage seed does
    ("x23-superseded-before-sync", &[("TwoVolumes-WriteThrough-7", "P28")]),
    // a copy keeps a target's block only under the current writer number, so it lowers a cleanly
    // detached writer's write the target took after the listing; no coverage seed shows it, one of
    // seeds 16 to 63 does
    ("x23-copy-lowers-an-earlier-writers-write", &[]),
    // a first touch begun again at a new epoch leaves the copies it sent in flight, and one that lands
    // after the new touch listed brings back a write that touch found superseded; no coverage seed
    // shows it, one of seeds 16 to 63 does
    ("x23-touch-copy-outlives-its-epoch", &[]),
    // the oracle knows an unacknowledged discard only from its first journal, so a writer that read its
    // own discard back from its buffer before breaks P31; no coverage seed shows it, one of seeds 16 to
    // 63 does
    ("x23-discard-read-from-the-buffer", &[]),
    // a copy behind its target's count lays none of its snapshots, so a target that copied its stale
    // chunk at a discard past a boundary keeps that copy; no coverage seed shows it, one of seeds 16 to
    // 63 does
    ("x23-copy-behind-a-discard-drops-snapshots", &[]),
];

/// The safe policy breaks no property and no progress bound across a block of seeds of every
/// configuration but those `KNOWN` names, and still breaks each of those
#[test]
fn the_oracles_pass_the_safe_policys_seeds() {
    // every break, by its run and what it broke, with the oracle's words
    let mut broken: BTreeMap<(String, String), String> = BTreeMap::new();
    for params in configurations() {
        for seed in 0..COVERAGE_SEEDS {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            let verdict = VolumeWorld::replay(&schedule).judge(&params);
            // every violation and every bound broken, named by its run
            for violation in &verdict.violations {
                broken.insert((name.clone(), format!("{:?}", violation.property)), violation.to_string());
            }
            if let Some(progress) = &verdict.progress {
                let detail = format!("progress {} {}: {}", progress.bound, progress.limit, progress.detail);
                broken.insert((name.clone(), format!("progress-{}", progress.bound)), detail);
            }
        }
    }
    // what is known, with the node that holds it
    let known: BTreeMap<(String, String), &str> = KNOWN
        .iter()
        .flat_map(|(node, entries)| {
            entries.iter().map(move |(run, what)| ((run.to_string(), what.to_string()), *node))
        })
        .collect();
    // a break nobody filed, and a known one that no longer breaks
    let unknown: Vec<String> = broken
        .iter()
        .filter(|(key, _)| !known.contains_key(*key))
        .map(|((run, _), detail)| format!("{run}: {detail}"))
        .collect();
    let fixed: Vec<String> = known
        .iter()
        .filter(|(key, _)| !broken.contains_key(*key))
        .map(|((run, what), node)| format!("{run}: {what} ({node})"))
        .collect();
    assert!(
        unknown.is_empty() && fixed.is_empty(),
        "the safe policy broke what no node holds:\n{}\nand no longer breaks:\n{}",
        unknown.join("\n"),
        fixed.join("\n")
    );
}

/// The model is pure: serde and serde_json are the crate's only dependencies, with no build or dev
/// dependency beside them
#[test]
fn the_model_adds_no_dependency_beyond_serde_and_serde_json() {
    let manifest = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))
        .expect("the crate's manifest");
    // every table header, and the keys under [dependencies]
    let mut section = String::new();
    let mut dependencies = Vec::new();
    let mut tables = Vec::new();
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            section = line.trim_matches(|c| c == '[' || c == ']').to_string();
            tables.push(section.clone());
            continue;
        }
        if section == "dependencies" && !line.is_empty() && !line.starts_with('#') {
            let name = line.split(['=', '.']).next().expect("a key").trim().to_string();
            dependencies.push(name);
        }
    }
    dependencies.sort();
    dependencies.dedup();
    assert_eq!(dependencies, ["serde", "serde_json"], "the model's dependencies");
    // no table may add another kind of dependency, a target's included
    for table in tables {
        assert!(
            !table.ends_with("dev-dependencies") && !table.ends_with("build-dependencies"),
            "the manifest has [{table}]"
        );
        assert!(
            !(table.starts_with("target") && table.ends_with("dependencies")),
            "the manifest has [{table}]"
        );
    }
}
