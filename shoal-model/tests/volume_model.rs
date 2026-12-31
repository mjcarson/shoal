//! The volume model (X23): a seed replays to the same history, every actor acts across the seeds,
//! the history says what every slice holds, the safe policy breaks nothing across the seeds but the
//! holes filed as X23's found nodes, and the crate adds no dependency for it
//!
//! Each oracle failing a history written to break its property is `volume_oracles.rs`'s; the
//! unsafe settings and saved schedules are `x23-schedules`'s, and the search `x23-search`'s. These
//! tests hold what every one of them stands on: that a schedule is a reproducible run of every actor,
//! judged by oracles that pass the rules as written.

use std::collections::BTreeMap;

use shoal_model::volume::coverage::VolumeCoverage;
use shoal_model::volume::group::GroupCommand;
use shoal_model::volume::history::{Fact, Held};
use shoal_model::volume::ids::{SliceId, StripeRef};
use shoal_model::volume::layout::VolumeLayout;
use shoal_model::volume::oracle::holds_write;
use shoal_model::volume::policy::VolumePolicy;
use shoal_model::volume::row::Durability;
use shoal_model::volume::schedule::{generate, VolumeParams, VolumeSchedule};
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

/// No rebuild brings a position current while its target lacks, durably, a write acknowledged before
/// the commit across the coverage seeds: the mark excused the target, the copy missed the write, and
/// the position, current, breaks P28 (`x23-rebuild-races-excused-writes`)
///
/// A write counts once it must survive: under write-through from its acknowledgement, under
/// write-back from the first flush to cover it. A recovery is left out, since it runs only while no
/// position is current, when nothing is acknowledged.
#[test]
fn no_rebuild_commits_a_position_lacking_an_acknowledged_write() {
    // every rebuilt slice that lacked a write at its commit, by its run
    let mut lacking = Vec::new();
    for params in configurations() {
        let layout = params.layout;
        for seed in 0..COVERAGE_SEEDS {
            let name = format!("{:?}-{:?}-{seed}", params.layout, params.durability);
            let schedule = generate(&name, seed, &params, VolumePolicy::safe());
            let outcome = VolumeWorld::replay(&schedule);
            let truth = Truth::new(&outcome.history, &params, outcome.steps);
            for (step, fact) in &outcome.history.facts {
                // a rebuild's commit, and the group as it found it
                let Fact::GroupCommitted { group, cmd: GroupCommand::RebuildCommit { pg, pos, .. } } = fact else {
                    continue;
                };
                let state = truth.group_before(*group, *step).pg(*pg);
                // a commit answered again brought nothing current
                if state.current(*pos) {
                    continue;
                }
                // every write of the placement group's stripes that must have survived by the commit
                for write in &truth.acked {
                    if layout.pg_of(write.stripe.stripe) != *pg || write.step > *step {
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
                    for slice in state.slices(*pos) {
                        if !holds_write(&truth.held_at(slice, write.stripe, *step).1, alloc, write) {
                            lacking.push(format!(
                                "{name}: group {}'s commit at step {step} brought position {} current on slice {} lacking write {} of {}, acknowledged at step {}",
                                pg.0, pos.0, slice.0, write.label, write.stripe, write.step
                            ));
                        }
                    }
                }
            }
        }
    }
    lacking.sort();
    lacking.dedup();
    assert!(
        lacking.is_empty(),
        "rebuilds committed positions lacking an acknowledged write:\n{}",
        lacking.join("\n")
    );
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
const KNOWN: &[(&str, &[(&str, &str)])] = &[
    // a writer's view keeps a mark a rebuild lifted, and acknowledges a write the rebuilt position lacks;
    // no safe seed shows it since x23-rebuild-races-excused-writes fenced the writer at a rebuild's begin
    ("x23-view-keeps-lifted-marks", &[]),
    // a writer completes its own snapshot before touching the tracts it inherited dirty
    ("x23-snapshot-before-reconcile", &[("ThreeOnFive-WriteBack-4", "P33")]),
    // a rebuild lays only its sources' snapshot copies, so its target keeps one made from a chunk it lost
    // writes of; no safe seed shows it since x23-rebuild-below-bar moved ThreeOnThree-WriteBack-0
    ("x23-rebuild-keeps-stale-copies", &[]),
    // a rebuild's begin and install round, and every writer's resend at its epoch, take a rebuild in the
    // calm past the progress bound
    (
        "x23-fenced-rebuilds-outlast-progress",
        &[
            ("ThreeOnThree-WriteBack-0", "progress-mark"),
            ("ThreeOnFive-WriteBack-10", "progress-mark"),
            ("TwoVolumes-WriteThrough-13", "progress-write"),
            ("TwoVolumes-WriteBack-9", "progress-mark"),
            ("TwoVolumes-WriteBack-12", "progress-write"),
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
    // names a writer at or above it
    ("x23-row-vouches-superseded-writer", &[("ThreeOnThree-WriteThrough-0", "P27")]),
    // a write-back slice restarted after answering a write answers its writer's FLUSH synced though it
    // lost the write, so the writer clears the tract with a current position lacking it
    ("x23-restarted-slice-answers-flush", &[("ThreeOnThree-WriteBack-3", "P30")]),
    // a rebuild's commit is not conditioned on its sources staying current, so a source marked
    // after the listing brings back what its mark excluded; no safe seed shows it, and it stands by
    // its trace
    ("x23-rebuild-from-a-source-marked-since", &[]),
    // a write-through slice answers a write superseded against a discard it has not synced, which
    // its writer counts as held; no coverage seed shows it, five breaks of seeds 16 to 63 do
    ("x23-superseded-before-sync", &[]),
    // a copy keeps a target's block only under the current writer number, so it lowers a cleanly
    // detached writer's write the target took after the listing; no coverage seed shows it, one of
    // seeds 16 to 63 does
    ("x23-copy-lowers-an-earlier-writers-write", &[]),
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
