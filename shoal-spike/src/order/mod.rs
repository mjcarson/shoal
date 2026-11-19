//! X21: a declared order's placement values over 4096 tablets, simulated
//!
//! [Q40](../../../docs/src/future-work/scans/contract.md#questions-to-answer) asks how a declared order is
//! kept, and X21 (`docs/src/future-work/scans/spikes.md#x21-declared-order-priced`) prices it. One of its
//! three questions is pure: a declared order places every partition of one placement value in one tablet,
//! or in `spread` tablets, so how unevenly do skewed values load a table's groups, and how large a spread
//! evens them out? This answers it as X2 answered its question, by a seeded simulation that names no
//! engine type: placement values weighted uniformly or by Zipf, each value's writes split evenly over its
//! buckets (the exact expectation, not a sample), each bucket's tablet from a hash, and the tablets dealt to
//! nodes, shards and groups by the product's own rule (`shoal::shared::placement::owner_of`).
//!
//! - `shoal-spike order [--threads N] [--seeds 8] [--only <shape>]` prints the simulation, which is seeded
//!   and the same on every run
//!
//! Like every spike's, this code is thrown away. A declaration's placement and its spread are M27's to
//! write, from the decision Q40 records.

pub mod model;
pub mod report;

/// The value after a flag, if the flag is given
///
/// # Arguments
///
/// * `args` - The arguments after the subcommand
/// * `flag` - The flag
fn value_of(args: &[String], flag: &str) -> Option<String> {
    // the argument after the flag's own position
    args.iter()
        .position(|arg| arg == flag)
        .and_then(|at| args.get(at + 1))
        .cloned()
}

/// Run `shoal-spike order` with the arguments after the subcommand
///
/// # Arguments
///
/// * `args` - The arguments after `order`
pub fn main(args: &[String]) {
    // every thread unless told otherwise; the tables do not depend on how many
    let threads = value_of(args, "--threads")
        .map(|threads| threads.parse().expect("--threads takes a count"))
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from));
    // eight draws of which values are hot unless told otherwise
    let seeds = value_of(args, "--seeds")
        .map(|seeds| seeds.parse().expect("--seeds takes a count"))
        .unwrap_or(8);
    let options = report::Options {
        threads,
        seeds,
        only: value_of(args, "--only"),
    };
    print!("{}", report::simulate(&options));
}
