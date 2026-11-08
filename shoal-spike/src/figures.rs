//! What each always-on figure a node keeps costs a call, on one pinned core
//! ([O153](../../docs/src/appendix/optimizations.md#o153-always-on-measuring-logic-behind-a-feature-flag-measured))
//!
//! A node keeps many figures always on, each judged alone and found small: a step's thread cpu clock
//! and kernel counters, the wall clock a query's meter stamps, the atomics an object lane's gauges
//! bump, the maps a shard counts its object operations in. This times the primitive each is made of,
//! two million calls a round on a core of its own, so their sum a query, a step or an object operation
//! can be read beside what that work costs. It times the engine's own clock reads (`thread_cpu_ns`,
//! `thread_kernel_events`; a query meter's `Stamp::now` is `Instant::now`) and copies of the two
//! figures O153 fixed as they were and as they are, since those are private to the engine.
//!
//! ```text
//! shoal-spike figures [--core N] [--calls N] [--rounds N] [--out <json>]
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use shoal::server::step_clock::{thread_cpu_ns, thread_kernel_events};

/// How the figures are timed
struct Args {
    /// The cpu the timing thread is pinned to
    core: usize,
    /// The calls a round
    calls: u64,
    /// The rounds of each figure, whose median and range are printed
    rounds: usize,
    /// Where the rounds are written as json, if anywhere
    out: Option<String>,
}

impl Args {
    /// Read the arguments after `figures`
    ///
    /// # Arguments
    ///
    /// * `args` - The arguments
    fn parse(args: &[String]) -> Self {
        // a flag's value, if it was given
        let value = |flag: &str| -> Option<String> {
            args.iter().position(|arg| arg == flag).and_then(|at| args.get(at + 1)).cloned()
        };
        let number = |flag: &str, default: u64| -> u64 {
            value(flag).map_or(default, |text| text.parse().unwrap_or_else(|_| panic!("{flag} takes a number")))
        };
        Args {
            core: usize::try_from(number("--core", 2)).expect("a cpu"),
            calls: number("--calls", 2_000_000),
            rounds: usize::try_from(number("--rounds", 5)).expect("a count of rounds"),
            out: value("--out"),
        }
    }
}

/// Pin the calling thread to one cpu
///
/// # Arguments
///
/// * `core` - The cpu
fn pin(core: usize) {
    // SAFETY: a zeroed cpu_set_t is the empty set, a valid value of a plain C struct
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: the index is a cpu of the set's size, and the set lives across the calls
    unsafe { libc::CPU_SET(core, &mut set) };
    // SAFETY: pid 0 names the calling thread; the size and pointer are of the set above
    let pinned = unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) };
    assert_eq!(pinned, 0, "the thread could not be pinned to cpu {core}");
}

/// The nanoseconds a call of one figure took, a round each
///
/// # Arguments
///
/// * `calls` - The calls a round
/// * `rounds` - The rounds
/// * `call` - One call
fn time(calls: u64, rounds: usize, mut call: impl FnMut(u64)) -> Vec<f64> {
    // a round to warm its caches and its branches, not counted
    for at in 0..calls.min(100_000) {
        call(at);
    }
    (0..rounds)
        .map(|_| {
            let began = Instant::now();
            for at in 0..calls {
                call(at);
            }
            began.elapsed().as_nanos() as f64 / calls as f64
        })
        .collect()
}

/// The median of some rounds
///
/// # Arguments
///
/// * `rounds` - Their figures
fn median(rounds: &[f64]) -> f64 {
    let mut sorted = rounds.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[sorted.len() / 2]
}

/// A shard's per-bucket operation figures, as `count_op` keeps them
type BucketOps = BTreeMap<String, BTreeMap<String, u64>>;

/// Count an operation as `count_op` did before O153: an entry by an owned key, two strings a call
///
/// # Arguments
///
/// * `ops` - The figures
/// * `bucket` - The bucket
/// * `kind` - The operation's kind
fn count_op_owned(ops: &mut BucketOps, bucket: &str, kind: &str) {
    *ops.entry(bucket.to_string()).or_default().entry(kind.to_string()).or_default() += 1;
}

/// Count an operation as `count_op` does since O153: found by its names, borrowed
///
/// # Arguments
///
/// * `ops` - The figures
/// * `bucket` - The bucket
/// * `kind` - The operation's kind
fn count_op_borrowed(ops: &mut BucketOps, bucket: &str, kind: &str) {
    // two lookups by borrowed names, and the owned entry only for a bucket's or a kind's first
    if let Some(count) = ops.get_mut(bucket).and_then(|kinds| kinds.get_mut(kind)) {
        *count += 1;
        return;
    }
    *ops.entry(bucket.to_string()).or_default().entry(kind.to_string()).or_default() += 1;
}

/// Time every figure and print them, and write them if asked
///
/// # Arguments
///
/// * `args` - The arguments after `figures`
pub fn main(args: &[String]) {
    let args = Args::parse(args);
    pin(args.core);
    let (calls, rounds) = (args.calls, args.rounds);
    let mut figures: Vec<(&str, &str, Vec<f64>)> = Vec::new();
    // a step's clock (F130, item 353): the thread's cpu and its kernel counters, system calls each
    figures.push((
        "clock_gettime(CLOCK_THREAD_CPUTIME_ID)",
        "a step's own cpu, at its start and its stop (F130, O152)",
        time(calls, rounds, |_| {
            black_box(thread_cpu_ns());
        }),
    ));
    figures.push((
        "getrusage(RUSAGE_THREAD)",
        "a step's faults and switches, at its start and a long one's stop (item 353)",
        time(calls, rounds, |_| {
            black_box(thread_kernel_events());
        }),
    ));
    // the wall clock every meter stamps, through the vDSO
    figures.push((
        "Instant::now",
        "a wall time: a query's meter (`Stamp::now` is this read), a capture's parts, a strong read's waits, an object operation",
        time(calls, rounds, |_| {
            black_box(Instant::now());
        }),
    ));
    // the atomics a gauge and a counter bump
    let counter = AtomicU64::new(0);
    figures.push((
        "AtomicU64::fetch_add, relaxed",
        "a counter of a lane, a pace or a cache",
        time(calls, rounds, |at| {
            black_box(counter.fetch_add(at, Ordering::Relaxed));
        }),
    ));
    let shared = Arc::new(AtomicU64::new(0));
    figures.push((
        "an Arc cloned, its gauge bumped and dropped",
        "an object lane's request held in flight (F108)",
        time(calls, rounds, |_| {
            let held = shared.clone();
            held.fetch_add(1, Ordering::Relaxed);
            held.fetch_sub(1, Ordering::Relaxed);
            black_box(held);
        }),
    ));
    // the two O153 fixed, as they were and as they are
    let mut owned: BucketOps = BTreeMap::new();
    figures.push((
        "count_op, by owned keys (before O153)",
        "an object operation counted under its bucket and kind",
        time(calls, rounds, |at| {
            count_op_owned(&mut owned, "Posters", if at % 2 == 0 { "get" } else { "put" });
        }),
    ));
    let mut borrowed: BucketOps = BTreeMap::new();
    figures.push((
        "count_op, by borrowed keys (O153)",
        "the same",
        time(calls, rounds, |at| {
            count_op_borrowed(&mut borrowed, "Posters", if at % 2 == 0 { "get" } else { "put" });
        }),
    ));
    let served: Mutex<BTreeSet<usize>> = Mutex::new(BTreeSet::new());
    figures.push((
        "sched_getcpu, a lock and an insert (before O153)",
        "an object store request's cpu, which only a test reads",
        time(calls, rounds, |_| {
            // SAFETY: sched_getcpu takes nothing and reads the calling thread's cpu
            if let Ok(cpu) = usize::try_from(unsafe { libc::sched_getcpu() }) {
                served.lock().expect("unpoisoned").insert(cpu);
            }
        }),
    ));
    let tracked = AtomicBool::new(false);
    figures.push((
        "a relaxed load of a switch (O153)",
        "the same, while no test asks for it",
        time(calls, rounds, |_| {
            black_box(tracked.load(Ordering::Relaxed));
        }),
    ));
    // the table, a figure a row: its median and range over the rounds
    let host = std::fs::read_to_string("/etc/hostname").unwrap_or_default().trim().to_string();
    println!("figures on {host}, cpu {}, {calls} calls a round, {rounds} rounds\n", args.core);
    println!("| Figure | What keeps it | ns a call, median | range |");
    println!("| --- | --- | --- | --- |");
    for (name, what, rounds) in &figures {
        let low = rounds.iter().copied().fold(f64::INFINITY, f64::min);
        let high = rounds.iter().copied().fold(0.0, f64::max);
        println!("| {name} | {what} | {:.1} | {low:.1}-{high:.1} |", median(rounds));
    }
    // and the rounds whole, for a page that compares hosts
    if let Some(out) = args.out {
        let json = shoal::serde_json::json!({
            "host": host,
            "core": args.core,
            "calls": calls,
            "figures": figures.iter().map(|(name, what, rounds)| shoal::serde_json::json!({
                "figure": name, "kept_by": what, "ns": rounds,
            })).collect::<Vec<_>>(),
        });
        std::fs::write(&out, shoal::serde_json::to_string_pretty(&json).expect("figures as json")).expect("the figures written");
    }
}
