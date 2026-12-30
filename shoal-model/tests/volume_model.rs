//! The volume model (X23): a seed replays to the same history, every actor acts across the seeds,
//! and the crate adds no dependency for it
//!
//! The model's oracles (P27 to P34) are `x23-oracles`'s, its unsafe settings and saved schedules
//! `x23-schedules`'s, and its search `x23-search`'s; these tests hold what every one of them
//! stands on: that a schedule is a reproducible run of every actor.

use shoal_model::volume::coverage::VolumeCoverage;
use shoal_model::volume::layout::VolumeLayout;
use shoal_model::volume::policy::VolumePolicy;
use shoal_model::volume::row::Durability;
use shoal_model::volume::schedule::{generate, VolumeParams, VolumeSchedule};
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
