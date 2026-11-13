//! A standalone Shoal node serving the spike's schema that writes its own figures each second,
//! the node of M24's exit ([M24's exit](../../../docs/src/future-work/scans/m24-exit.md))
//!
//! ```sh
//! m24-node --conf shoal.yml --figures figures.jsonl
//! ```
//!
//! A standalone node answers no admin request but a walk, so nothing reads its scan figures, its
//! loop's steps or its eviction passes over the wire. This program is the product's node with one
//! thing added: once a second it asks every shard for its walk and scan figures and its eviction
//! passes, as a test on a standalone node does (`ShoalPool::read_verb`), and appends them to a
//! file as one line of json. It refuses a configuration with a `cluster:` block, since a cluster
//! node grants no scans before M25.

use clap::Parser;
use shoal::server::node::NODE_READY_LINE;
use shoal::server::replication::ReadVerb;
use shoal::server::{trace, Conf, ServerError};
use shoal::ShoalPool;
use shoal_spike_scan::ScanLab;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The allocator every Shoal server program in this workspace runs with
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// How long the node's shards are given to answer before its start is given up
const READY_TIMEOUT: Duration = Duration::from_secs(300);

/// How often a stop or a dead shard is looked for
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// How often the node's figures are written
const FIGURES_EVERY: Duration = Duration::from_secs(1);

/// The node of M24's exit
#[derive(Parser, Debug)]
#[command(name = "m24-node", about = "A standalone node that writes its own figures each second")]
struct Cli {
    /// The node's configuration, which must have no `cluster:` block
    #[arg(long)]
    conf: PathBuf,
    /// The file its figures are appended to, a line of json a second
    #[arg(long)]
    figures: PathBuf,
    /// The file each write's stages on the node are appended to, a line each, in a build with
    /// the `stage-profile` feature (item 391's lab run); `SHOAL_STAGE_SAMPLE` keeps one in so many
    #[arg(long)]
    stages: Option<PathBuf>,
}

/// Every stage record the node's threads handed over since the last call, a line each for a
/// write: its arrival on the wall's clock, then each stage's offset from its arrival in
/// microseconds, `-` where it was never reached
///
/// # Arguments
///
/// * `out` - Where the lines go
/// * `start` - The node's clock and the wall's, read together at its start
#[cfg(feature = "stage-profile")]
fn write_stages(out: &mut std::fs::File, start: (shoal::server::stage_profile::Stamp, u64)) -> std::io::Result<()> {
    use shoal::server::stage_profile::{drain_stage_records, StageOp};
    let (stamp, wall_ms) = start;
    for record in drain_stage_records() {
        let stamps = record.stamps;
        // writes alone, their durability whole: a rotated log's carries no durability stages
        if stamps.flags.op != StageOp::Insert || stamps.flags.rotated {
            continue;
        }
        // the arrival on the wall's clock, by its distance from the node's start
        let at_ms = wall_ms + stamps.base.since(stamp) / 1_000_000;
        let us = |offset: shoal::server::stage_profile::Offset| {
            offset.nanos().map_or_else(|| "-".to_string(), |nanos| (u64::from(nanos) / 1_000).to_string())
        };
        writeln!(
            out,
            "{at_ms} {} {} {} {} {} {} {} {} {}",
            stamps.flags.shard,
            us(stamps.exec_done),
            us(stamps.write_submitted),
            us(stamps.write_completed),
            us(stamps.sync_issued),
            us(stamps.sync_completed),
            us(stamps.released),
            us(stamps.queued_to_client),
            us(stamps.socket_written),
        )?;
    }
    Ok(())
}

/// Turn a refusal of this program's own into a server error
///
/// # Arguments
///
/// * `msg` - What was refused
fn refused(msg: String) -> ServerError {
    ServerError::Shoal(shoal::server::errors::ShoalError::InvalidConfig(msg))
}

/// The milliseconds since the epoch, or zero before it
fn unix_ms() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

/// One line of figures: every shard's answer to each verb, a shard's refusal kept as its text
///
/// # Arguments
///
/// * `pool` - The node
fn figures(pool: &ShoalPool<ScanLab>) -> Result<serde_json::Value, ServerError> {
    // each verb's answers in shard order, an error a string so a line is always whole
    let read = |verb: ReadVerb| -> Result<Vec<serde_json::Value>, ServerError> {
        let answers = pool.read_verb(None, verb)?;
        let values = answers.into_iter().map(|answer| match answer {
            Ok(value) => value,
            Err(error) => serde_json::json!({ "error": error }),
        });
        Ok(values.collect())
    };
    let walks = read(ReadVerb::Walks)?;
    let evictions = read(ReadVerb::Evictions)?;
    let sheds = read(ReadVerb::WriteSheds)?;
    // and what each shard's clients were answered and how long each waited on the node (item 391)
    let queries = read(ReadVerb::Queries)?;
    Ok(serde_json::json!({
        "unix_ms": unix_ms(),
        "walks": walks,
        "evictions": evictions,
        "write_sheds": sheds,
        "queries": queries,
    }))
}

/// Serve the node until it is told to stop or a shard dies
fn main() -> Result<(), ServerError> {
    let cli = Cli::parse();
    // a missing file is a mistake here, never a request for the defaults
    if !cli.conf.is_file() {
        return Err(refused(format!("{} is not a file", cli.conf.display())));
    }
    let path = cli.conf.to_str().ok_or_else(|| refused(format!("{} is not a utf-8 path", cli.conf.display())))?;
    let conf = Conf::from_file(path)?;
    // a cluster node grants no scans before M25, so it is no node of this exit
    if conf.cluster.is_some() {
        return Err(refused("m24-node serves a standalone node: remove the cluster block".to_string()));
    }
    // the figures file is opened before anything starts, so a path that cannot be written stops the node
    let mut out = std::fs::OpenOptions::new().create(true).append(true).open(&cli.figures)?;
    // and the stages file, in a build that profiles them
    #[cfg(feature = "stage-profile")]
    let mut stages = match &cli.stages {
        Some(path) => Some(std::fs::OpenOptions::new().create(true).append(true).open(path)?),
        None => None,
    };
    #[cfg(not(feature = "stage-profile"))]
    if cli.stages.is_some() {
        return Err(refused("--stages needs a build with the stage-profile feature".to_string()));
    }
    #[cfg(feature = "stage-profile")]
    let start = (shoal::server::stage_profile::Stamp::now(), unix_ms());
    // register for the signals a supervisor stops us with before anything starts
    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&stop))?;
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&stop))?;
    // tracing, and the guard that flushes the exporter when the process ends
    let traces = trace::setup(&conf);
    // start every shard and wait for them to answer
    let mut pool = ShoalPool::<ScanLab>::start(conf)?;
    let addr = pool.ready(READY_TIMEOUT)?;
    // say so on one line, for whoever started us
    println!("{NODE_READY_LINE} {addr}");
    std::io::stdout().flush()?;
    // hold the node up until asked to stop, writing its figures as it goes
    let mut wrote = Instant::now();
    let outcome = loop {
        // a dead shard ends the node
        if let Some((shard, error)) = pool.failure() {
            break Err(ServerError::ShardFailed { shard, error });
        }
        // a stop signal ends it cleanly
        if stop.load(Ordering::Relaxed) {
            break Ok(());
        }
        // a line of figures a second; a shard that does not answer is said and the node serves on
        if wrote.elapsed() >= FIGURES_EVERY {
            wrote = Instant::now();
            match figures(&pool) {
                Ok(line) => writeln!(out, "{line}")?,
                Err(error) => writeln!(out, "{}", serde_json::json!({ "unix_ms": unix_ms(), "unread": error.to_string() }))?,
            }
            // and every write's stages the shards handed over since
            #[cfg(feature = "stage-profile")]
            if let Some(stages) = stages.as_mut() {
                write_stages(stages, start)?;
            }
        }
        std::thread::sleep(POLL_INTERVAL);
    };
    // stop every shard, keeping the first error
    let exited = pool.exit();
    trace::shutdown(traces);
    outcome.and(exited)
}
