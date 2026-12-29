//! `shoaladm bench`'s command line, and how it is folded into a spec
//!
//! Every field of a [`BenchSpec`] can be set by a flag, and a flag beats the spec file. The
//! flags that are not the spec's - where the cluster is, where results go, what the bench may
//! do to the hosts - are the run's own.

use clap::{Args, Subcommand};
use color_eyre::eyre::eyre;
use shoal_loadgen::feed::Preload;
use shoal_loadgen::keys::KeyDistribution;
use shoal_loadgen::objects::ObjectMix;
use shoal_loadgen::scans::{ScanCopies, ScanPath};
use shoal::shared::levels::LatencyLevel;
use shoal::shared::pools::ByteSize;
use shoal_loadgen::spec::{
    BenchSpec, BetweenArms, EventKind, Mode, OnExhaust, Paced, ReadLevel, Reads, Routing, Workload,
};
use std::collections::BTreeMap;
use std::path::PathBuf;

use crate::cli::InventoryArg;

/// The bench's commands
#[derive(Subcommand, Debug)]
pub enum BenchCommand {
    /// Benchmark the project's schema against a dataset folder, on a cluster of the bench's own
    /// beside the inventory's, or on the inventory's own with --attach
    Run(Box<BenchRunArgs>),
    /// List the captures under the project's results
    List(RootArg),
    /// Print one capture's arms
    Show {
        /// The capture: a label under the results, or a path
        capture: String,
        /// Where the captures are
        #[clap(flatten)]
        root: RootArg,
    },
    /// Write a capture again with every run's per-second series dropped, except the arms named,
    /// and each run's byte totals kept: a capture small enough to commit, which compares as the
    /// whole one does (F94)
    Slim {
        /// The capture: a label under the results, or a path
        capture: String,
        /// The arms whose series are kept, by the start of their ids, comma separated
        #[clap(long, value_parser = list::<String>)]
        keep_series: Option<List<String>>,
        /// Drop every member's scan figures from each second's sample of the nodes, in every arm:
        /// for a capture no report reads them from, such as an object A/B (item 428)
        #[clap(long)]
        drop_scans: bool,
        /// The file the slim capture is written to
        #[clap(long, short)]
        out: PathBuf,
        /// Where the captures are
        #[clap(flatten)]
        root: RootArg,
    },
    /// Benchmark another store's S3 endpoints with the same driver, spec and capture as `run`,
    /// deleting what each arm put rather than resetting a store the bench did not deploy (F94)
    #[cfg(feature = "s3")]
    S3(Box<super::s3::BenchS3Args>),
    /// Compare a capture against a baseline, refusing ones that differ in anything that moves
    /// their numbers unless that difference is waived by name
    Compare {
        /// The capture compared against: a label under the results, or a path
        baseline: String,
        /// The capture compared: a label under the results, or a path
        candidate: String,
        /// A fact allowed to differ, by the name the refusal gives it
        #[clap(long)]
        allow: Vec<String>,
        /// Where the captures are
        #[clap(flatten)]
        root: RootArg,
    },
}

impl BenchCommand {
    /// Whether this command connects to a cluster, and so is the schema's program's to run
    #[must_use]
    pub fn needs_schema(&self) -> bool {
        matches!(self, BenchCommand::Run(_))
    }

    /// The inventory the command names, if it does
    #[must_use]
    pub fn inventory(&self) -> Option<PathBuf> {
        match self {
            BenchCommand::Run(args) => args.inventory.inventory.clone(),
            _ => None,
        }
    }
}

/// Where captures are kept, if not under the project's target directory
#[derive(Args, Debug, Clone, Default)]
pub struct RootArg {
    /// The directory holding the captures; the project's `target/shoaladm-bench` if not given
    #[clap(long)]
    pub root: Option<PathBuf>,
}

/// A list given as one comma separated flag
///
/// A newtype rather than a `Vec`, because clap reads a `Vec` field as a repeated flag.
#[derive(Debug, Clone, PartialEq)]
pub struct List<T>(pub Vec<T>);

/// Parse a comma separated list
///
/// # Arguments
///
/// * `raw` - The list as written
pub(super) fn list<T: std::str::FromStr>(raw: &str) -> Result<List<T>, String>
where
    T::Err: std::fmt::Display,
{
    // each entry on its own, so a bad one is named
    raw.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| entry.parse::<T>().map_err(|error| format!("{entry:?}: {error}")))
        .collect::<Result<Vec<T>, String>>()
        .map(List)
}

/// Parse a list of workloads; `read:N,insert:M` is one workload, so workloads are separated by
/// `;` or spaces when a custom one is among them, and by `,` otherwise
///
/// # Arguments
///
/// * `raw` - The list as written
fn workloads(raw: &str) -> Result<List<Workload>, String> {
    // a custom workload holds commas of its own
    if raw.contains(':') {
        return raw
            .split([';', ' '])
            .filter(|entry| !entry.trim().is_empty())
            .map(str::parse)
            .collect::<Result<Vec<Workload>, String>>()
            .map(List);
    }
    list(raw)
}

/// Parse what is done between arms: `reset` or `delete`
///
/// # Arguments
///
/// * `raw` - The flag's value
fn between_arms(raw: &str) -> Result<BetweenArms, String> {
    raw.parse()
}

/// Parse a list of object mixes; `get:N,put:M` is one mix, so mixes are separated by `;` or
/// spaces when a custom one is among them, and by `,` otherwise (F80)
///
/// # Arguments
///
/// * `raw` - The list as written
pub(super) fn object_mixes(raw: &str) -> Result<List<ObjectMix>, String> {
    // a custom mix holds commas of its own
    if raw.contains(':') {
        return raw
            .split([';', ' '])
            .filter(|entry| !entry.trim().is_empty())
            .map(str::parse)
            .collect::<Result<Vec<ObjectMix>, String>>()
            .map(List);
    }
    list(raw)
}

/// Parse a list of sizes, `4KiB,1MiB` (F80)
///
/// # Arguments
///
/// * `raw` - The list as written
pub(super) fn byte_sizes(raw: &str) -> Result<List<ByteSize>, String> {
    // each size on its own, so a bad one is named
    raw.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(ByteSize::parse)
        .collect::<Result<Vec<ByteSize>, String>>()
        .map(List)
}

/// Parse table weights, `Movie:3,Review:1`
///
/// # Arguments
///
/// * `raw` - The weights as written
pub(crate) fn weights(raw: &str) -> Result<BTreeMap<String, u32>, String> {
    // each table and its weight
    raw.split(',')
        .filter(|entry| !entry.trim().is_empty())
        .map(|entry| {
            let (table, weight) = entry
                .split_once(':')
                .ok_or_else(|| format!("{entry:?} is not Table:weight"))?;
            let weight = weight
                .trim()
                .parse()
                .map_err(|error| format!("{entry:?}: {error}"))?;
            Ok((table.trim().to_string(), weight))
        })
        .collect()
}

/// Parse the rates workloads are offered at, `rw50=5800,insert100=3000` (F170)
///
/// # Arguments
///
/// * `raw` - The rates as written
pub(crate) fn rates(raw: &str) -> Result<BTreeMap<String, f64>, String> {
    // each workload and its rate, operations a second over every worker
    raw.split(',')
        .filter(|entry| !entry.trim().is_empty())
        .map(|entry| {
            let (workload, rate) = entry
                .split_once('=')
                .ok_or_else(|| format!("{entry:?} is not workload=rate"))?;
            let rate: f64 = rate
                .trim()
                .parse()
                .map_err(|error| format!("{entry:?}: {error}"))?;
            Ok((workload.trim().to_string(), rate))
        })
        .collect()
}

/// Parse a key distribution by name
///
/// # Arguments
///
/// * `raw` - The name
fn distribution(raw: &str) -> Result<KeyDistribution, String> {
    serde_yaml::from_str(raw).map_err(|_| format!("{raw:?} is not uniform, zipfian or latest"))
}

/// Parse a read level by name
///
/// # Arguments
///
/// * `raw` - The name
fn read_level(raw: &str) -> Result<ReadLevel, String> {
    serde_yaml::from_str(raw).map_err(|_| format!("{raw:?} is not default, one or quorum"))
}

/// Parse a file's own preload: its table or bucket, then rows or a percent (F104)
///
/// # Arguments
///
/// * `raw` - `<table or bucket>=<rows or percent>`, as `Movie=100%`
fn preload_file(raw: &str) -> Result<(String, Preload), String> {
    // the name before the first `=`, and the preload after it
    let (name, preload) = raw
        .split_once('=')
        .ok_or_else(|| format!("{raw:?} is not <table or bucket>=<rows or percent>"))?;
    if name.is_empty() {
        return Err(format!("{raw:?} names no table or bucket"));
    }
    let preload = preload
        .parse::<Preload>()
        .map_err(|error| format!("{raw:?}: {error}"))?;
    Ok((name.to_string(), preload))
}

/// Parse where the driver's clients send their queries
///
/// # Arguments
///
/// * `raw` - The name
fn routing(raw: &str) -> Result<Routing, String> {
    serde_yaml::from_str(raw).map_err(|_| format!("{raw:?} is not topology or endpoints"))
}

/// Parse which copies a scan reads (X38, F154)
///
/// # Arguments
///
/// * `raw` - The name: rotated, followers, leaders or voters
fn scan_copies(raw: &str) -> Result<ScanCopies, String> {
    raw.parse()
}

/// Parse which way a scan reads a table (F154): a client's pages, the admin walk, or a client's count
/// of its rows where they are (F156)
///
/// # Arguments
///
/// * `raw` - The name: pages, walk or count
fn scan_path(raw: &str) -> Result<ScanPath, String> {
    raw.parse()
}

/// Parse whether reads are warm or cold
///
/// # Arguments
///
/// * `raw` - The name
fn reads(raw: &str) -> Result<Reads, String> {
    serde_yaml::from_str(raw).map_err(|_| format!("{raw:?} is not warm or cold"))
}

/// Parse what an arm does when its inserts run out
///
/// # Arguments
///
/// * `raw` - The name
fn on_exhaust(raw: &str) -> Result<OnExhaust, String> {
    serde_yaml::from_str(raw).map_err(|_| format!("{raw:?} is not end or wrap"))
}

/// Everything `bench run` takes
#[derive(Args, Debug, Clone, Default)]
pub struct BenchRunArgs {
    /// The inventory of the cluster: copied for the bench's own cluster, or driven with --attach
    #[clap(flatten)]
    pub inventory: InventoryArg,
    /// A spec file whose fields the flags below override
    #[clap(long)]
    pub spec: Option<PathBuf>,
    /// The dataset folder: one `<Table>.csv`, `.json` or `.jsonl` a table
    #[clap(long)]
    pub dataset: Option<PathBuf>,
    /// Drive the inventory's own cluster as it is, rather than a cluster of the bench's own
    #[clap(long)]
    pub attach: bool,
    /// Drive one node started by hand at this client address, with no inventory; implies --attach
    #[clap(long)]
    pub addr: Option<String>,
    /// The workloads, each a share of reads and inserts: read100 (reads only), insert100 (inserts
    /// only), rw50 (half each), read90 (nine reads to an insert), or read:N,insert:M (separate
    /// those with ';'). Leave it out on a terminal to choose the whole run in a wizard that
    /// explains every choice
    #[clap(long, alias = "mixes", value_parser = workloads)]
    pub workloads: Option<List<Workload>>,
    /// The object mixes, run over every bucket the dataset describes in a `<Bucket>.yaml`: put100,
    /// get100, rw50 (half each), stat100, or get:N,put:M,stat:K (separate those with ';'). The
    /// first three when the dataset describes a bucket and none is named
    #[clap(long, value_parser = object_mixes)]
    pub objects: Option<List<ObjectMix>>,
    /// The object sizes each object mix runs at, comma separated, as 4KiB or 1MiB; each
    /// description's own sizes if not given
    #[clap(long, value_parser = byte_sizes)]
    pub object_sizes: Option<List<ByteSize>>,
    /// How many operations an object arm keeps in flight, comma separated; eight if not given
    #[clap(long, value_parser = list::<usize>)]
    pub concurrency: Option<List<usize>>,
    /// The tables scanned whole as arms of their own, comma separated, by the name the schema
    /// spells: each an arm of whole scans back to back, every tablet walked from a holder (F115)
    #[clap(long, value_parser = list::<String>)]
    pub scan_tables: Option<List<String>>,
    /// The buckets listed whole as arms of their own, comma separated, by their markers' names: each
    /// an arm of whole listings back to back, `list/{Bucket}`, through a client's pages, its dataset's
    /// objects put at their described sizes first (F161)
    #[clap(long, value_parser = list::<String>)]
    pub list_buckets: Option<List<String>>,
    /// The buckets got whole before the arms are measured, comma separated, by their markers' names:
    /// every object each describes, got once through each member at `One`, so every copy of its row is
    /// left resident as read since its node started. It makes no arm and puts nothing (F171)
    #[clap(long, value_parser = list::<String>)]
    pub get_buckets: Option<List<String>>,
    /// The declared tables read in order as arms of their own, comma separated: each an arm of ordered scans
    /// of one placement value after another, `order/{Table}`, drawn from the rows the preload wrote (F168)
    #[clap(long, value_parser = list::<String>)]
    pub order_tables: Option<List<String>>,
    /// Read whole rows in an ordered arm of their own beside the entries' arm, `order/{Table}/rows` (F168)
    #[clap(long)]
    pub order_rows: bool,
    /// How many pages a scan keeps in flight, comma separated: each a value a scan arm runs at,
    /// and the first the `scan` event's; two a shard of every member if not given
    #[clap(long, value_parser = list::<usize>)]
    pub scan_streams: Option<List<usize>>,
    /// Which copies a scan reads (X38): rotated, every stream taking the next tablet of one queue
    /// and reading it from a follower rotated by the tablet, its leader last; followers, every
    /// tablet dealt to a follower so each member reads an even share, and a leader's copy only of
    /// what no follower waits for; leaders, every tablet dealt to its leader; voters, every tablet
    /// dealt to any copy; rotated if not given, which a client's scan reads as followers
    #[clap(long, value_parser = scan_copies)]
    pub scan_copies: Option<ScanCopies>,
    /// Which way a scan reads a table (F154): pages, a client's scan asking each member's executors
    /// for the copies it dealt them, as a caller that is not an administrator reads it; or walk,
    /// every member's admin walk, as every run before F154 read it; or count, a client's
    /// `SCAN COUNT(*)` of the table, its pages read as a scan's are and none handing a row out (F156);
    /// pages if not given
    #[clap(long, value_parser = scan_path)]
    pub scan_path: Option<ScanPath>,
    /// The bundle sizes, comma separated
    #[clap(long, value_parser = list::<usize>)]
    pub bundles: Option<List<usize>>,
    /// The latency levels every arm runs at, comma separated: critical, standard, bulk; each level an arm of its own
    /// named `at-<level>` before its event, and every arm at its requests' defaults if not given (F180). Critical
    /// needs the `critical` grant on a node that authenticates, and Standard on a scan arm or event `standard` or
    /// `critical` (Resolved #537)
    #[clap(long, value_parser = list::<LatencyLevel>)]
    pub levels: Option<List<LatencyLevel>>,
    /// The events, comma separated: none, kill, stop, rebalance, decommission, remove, repair, backup,
    /// device_fail, device_add, deep_scrub, device_drain (those four an object arm's alone), scan (a
    /// table arm's)
    #[clap(long, value_parser = list::<EventKind>)]
    pub events: Option<List<EventKind>>,
    /// How many streams drive the cluster, spread over its members
    #[clap(long)]
    pub workers: Option<usize>,
    /// How many queries a stream keeps outstanding; four bundles if not given
    #[clap(long)]
    pub in_flight: Option<usize>,
    /// How long each arm is measured, in seconds
    #[clap(long)]
    pub duration: Option<u64>,
    /// How long each arm runs before it is measured, in seconds
    #[clap(long)]
    pub warmup: Option<u64>,
    /// How many times each arm is run; two at least for compare to judge it
    #[clap(long)]
    pub runs: Option<u32>,
    /// The seed every choice is drawn from
    #[clap(long)]
    pub seed: Option<u64>,
    /// Which read keys are asked for most: uniform, zipfian or latest
    #[clap(long, value_parser = distribution)]
    pub distribution: Option<KeyDistribution>,
    /// How many keys one read asks for, as one get
    #[clap(long)]
    pub read_keys: Option<usize>,
    /// The level reads are served at: default, one or quorum. A table read's, and since F95 an
    /// object arm's gets and stats; a read back is always at the default
    #[clap(long, value_parser = read_level)]
    pub read_level: Option<ReadLevel>,
    /// Where the driver's clients send their queries: topology, each query to the member that
    /// serves it, or endpoints, every bundle through its worker's member (F74)
    #[clap(long, value_parser = routing)]
    pub routing: Option<Routing>,
    /// Whether reads start warm, or cold after every node is restarted
    #[clap(long, value_parser = reads)]
    pub reads: Option<Reads>,
    /// How much of each file is loaded before anything is measured: rows, or a percent
    #[clap(long)]
    pub preload: Option<Preload>,
    /// A file's own preload, `<table or bucket>=<rows or percent>`, over --preload for the rest;
    /// given once a file (F104)
    #[clap(long = "preload-file", value_parser = preload_file)]
    pub preload_file: Vec<(String, Preload)>,
    /// With --attach, the dataset's preload is already in the cluster: load nothing, check a sample
    #[clap(long)]
    pub preloaded: bool,
    /// Skip an insert whose key an earlier row had, so every insert is a new row
    #[clap(long)]
    pub dedupe: bool,
    /// How many times an arm's query that failed in a retriable way is sent again; none by
    /// default, so every failure is counted where it happened
    #[clap(long)]
    pub retries: Option<u32>,
    /// When an arm's inserts run out: end it there, or wrap and insert them again
    #[clap(long, value_parser = on_exhaust)]
    pub on_exhaust: Option<OnExhaust>,
    /// The share of a file's rows that may fail to parse, in percent
    #[clap(long)]
    pub max_parse_errors: Option<f64>,
    /// Each table's weight, `Movie:3,Review:1`; each table's pool if not given
    #[clap(long, value_parser = weights)]
    pub tables: Option<BTreeMap<String, u32>>,
    /// How far into an event arm's measured time its event starts, in percent
    #[clap(long)]
    pub event_at: Option<f64>,
    /// How far into a kill or stop arm the node is started again, in percent
    #[clap(long)]
    pub restart_at: Option<f64>,
    /// The longest an event arm waits past its time for its event, in seconds
    #[clap(long)]
    pub event_timeout: Option<u64>,
    /// How many times the `scan` event scans or lists its table whole, back to back inside its one
    /// window; once if not given (F171)
    #[clap(long)]
    pub event_repeat: Option<u32>,
    /// The latency level the `scan` event's scan or listing runs at: critical, standard or bulk; if not given, the
    /// default of what it reads, Bulk for a scan or a listing and Standard for an ordered scan
    /// (F180, [Resolved #536](../../../docs/src/appendix/resolved/m40-review-edges.md))
    #[clap(long)]
    pub event_level: Option<LatencyLevel>,
    /// The node an event acts on: an inventory name, `leader`, or `last`
    #[clap(long)]
    pub victim: Option<String>,
    /// The node a rebalance or decommission moves onto, outside the inventory's bootstrap set
    #[clap(long)]
    pub spare: Option<String>,
    /// The table a repair or backup acts on
    #[clap(long)]
    pub event_table: Option<String>,
    /// Drive this table at an offered rate beside the main load, which then leaves it alone,
    /// and keep its windows apart: what a light neighbour of the load sees
    #[clap(long)]
    pub paced: Option<String>,
    /// The paced stream's rate, operations a second over its streams; 20 if not given
    #[clap(long)]
    pub paced_rate: Option<f64>,
    /// Offer a workload's table arms at a rate rather than as fast as answers come, as
    /// workload=operations a second over every worker, comma separated, such as
    /// rw50=5800,insert100=3000: each such arm sends on a schedule, its latency counted from each
    /// operation's slot, and needs a bundle of one; a workload named none runs closed loop (F170)
    #[clap(long, value_parser = rates)]
    pub rate: Option<BTreeMap<String, f64>>,
    /// The paced stream's workload: read100, insert100, rw50, read90 or read:N,insert:M; read100
    /// if not given
    #[clap(long)]
    pub paced_workload: Option<Workload>,
    /// How many streams the paced stream sends on, spread over the members; one if not given
    #[clap(long)]
    pub paced_workers: Option<usize>,
    /// The latency level the paced stream sends at: critical, standard or bulk; its default, standard, if not given
    /// (F180)
    #[clap(long)]
    pub paced_level: Option<LatencyLevel>,
    /// Do not read back every acknowledged insert after its arm
    #[clap(long)]
    pub no_verify_acks: bool,
    /// Between an object arm that wrote and the next: reset the bench's cluster, or delete what
    /// the arm put and read back a sample of it, as a store the bench did not deploy is put back
    /// (F94)
    #[clap(long, value_parser = between_arms)]
    pub between_arms: Option<BetweenArms>,
    /// Keep only the object arms whose ids start with one of these, comma separated, such as
    /// put100/,stat100/s4k/ (F94)
    #[clap(long, value_parser = list::<String>)]
    pub only: Option<List<String>>,
    /// Drop every host's page cache before each run, so reads start from the devices (F94)
    #[clap(long)]
    pub drop_caches: bool,
    /// With --between-arms delete, a command run locally under `sh -c` after each cleanup until
    /// the store has given back what was deleted (F94)
    #[clap(long)]
    pub settle: Option<String>,
    /// Refuse to start an arm while a root's filesystem is fuller than this, in percent (F94)
    #[clap(long)]
    pub max_used: Option<f64>,
    /// The capture's name; the time and commit if not given
    #[clap(long)]
    pub label: Option<String>,
    /// Where the capture goes; under the project's `target/shoaladm-bench` if not given
    #[clap(long)]
    pub out: Option<PathBuf>,
    /// Replace a capture of the same label
    #[clap(long)]
    pub overwrite: bool,
    /// Measure a project or shoal with uncommitted changes, recording that it was
    #[clap(long)]
    pub allow_dirty: bool,
    /// A unit to stop for the run and start again after, such as shoal-tmdb; repeatable
    #[clap(long)]
    pub stop_unit: Vec<String>,
    /// Run beside other shoal units on the hosts rather than refusing, recording that it did
    #[clap(long)]
    pub allow_neighbours: bool,
    /// Set every node's cpu governor for the run and restore what each had, such as performance
    #[clap(long)]
    pub governor: Option<String>,
    /// How far the bench's cluster's ports are moved from the inventory's
    #[clap(long, default_value_t = 100)]
    pub port_offset: u16,
    /// One directory on every host for the bench's cluster's storage, rather than each root with `-bench`
    #[clap(long)]
    pub bench_storage: Option<String>,
    /// Leave the bench's cluster running at the end rather than destroying it
    #[clap(long)]
    pub keep_cluster: bool,
    /// Build the node from the project even when the inventory names a built `server:`
    #[clap(long)]
    pub from_project: bool,
    /// Deploy a profiling build of the node: frame pointers and jemalloc heap profiles, collected after each arm
    #[clap(long)]
    pub profile: bool,
    /// With --attach, allow inserts into the attached cluster
    #[clap(long)]
    pub yes_write: bool,
    /// With --attach, allow a repair or backup of the attached cluster
    #[clap(long)]
    pub yes_events: bool,
    /// Print a line a second rather than drawing the full screen view
    #[clap(long)]
    pub basic: bool,
    /// Print the plan and every refusal, and touch nothing
    #[clap(long)]
    pub dry_run: bool,
}

impl BenchRunArgs {
    /// The spec this run asks for: the file's, with every flag given laid over it
    ///
    /// # Errors
    ///
    /// When the spec file cannot be read or does not parse.
    pub fn spec(&self) -> color_eyre::Result<BenchSpec> {
        // the file, or every default
        let mut spec = match &self.spec {
            Some(path) => {
                let text = std::fs::read_to_string(path)
                    .map_err(|error| eyre!("{}: {error}", path.display()))?;
                let mut spec: BenchSpec = serde_yaml::from_str(&text)
                    .map_err(|error| eyre!("{}: {error}", path.display()))?;
                // a dataset named in the file is relative to the file
                if spec.dataset.is_relative() && !spec.dataset.as_os_str().is_empty() {
                    if let Some(parent) = path.parent() {
                        spec.dataset = parent.join(&spec.dataset);
                    }
                }
                spec
            }
            None => BenchSpec::default(),
        };
        // every flag that was given
        if let Some(dataset) = &self.dataset {
            spec.dataset.clone_from(dataset);
        }
        if self.attach || self.addr.is_some() {
            spec.mode = Mode::Attach;
        }
        macro_rules! take {
            ($($field:ident),*) => {
                $(if let Some(value) = &self.$field { spec.$field = value.clone(); })*
            };
        }
        // the lists, out of their wrappers
        if let Some(List(workloads)) = &self.workloads {
            spec.workloads.clone_from(workloads);
        }
        if let Some(List(bundles)) = &self.bundles {
            spec.bundles.clone_from(bundles);
        }
        // the levels every arm runs at, a flag's over a spec file's (F180)
        if let Some(List(levels)) = &self.levels {
            spec.levels.clone_from(levels);
        }
        if self.event_level.is_some() {
            spec.event_level = self.event_level;
        }
        if let Some(List(events)) = &self.events {
            spec.events.clone_from(events);
        }
        if let Some(List(objects)) = &self.objects {
            spec.objects.clone_from(objects);
        }
        if let Some(List(sizes)) = &self.object_sizes {
            spec.object_sizes.clone_from(sizes);
        }
        if let Some(List(concurrency)) = &self.concurrency {
            spec.concurrency.clone_from(concurrency);
        }
        if let Some(List(tables)) = &self.scan_tables {
            spec.scan_tables.clone_from(tables);
        }
        if let Some(List(buckets)) = &self.list_buckets {
            spec.list_buckets.clone_from(buckets);
        }
        // the buckets a get pass reads, which chooses no workload (F171)
        if let Some(List(buckets)) = &self.get_buckets {
            spec.get_buckets.clone_from(buckets);
        }
        if let Some(List(tables)) = &self.order_tables {
            spec.order_tables.clone_from(tables);
        }
        if self.order_rows {
            spec.order_rows = true;
        }
        if let Some(List(streams)) = &self.scan_streams {
            spec.scan_streams.clone_from(streams);
        }
        // object mixes or scans named alone run no table arm: the default workloads are a table
        // run's (F80, F115)
        if (self.objects_named()? || self.scans_named()?) && !self.tables_named()? {
            spec.workloads.clear();
        }
        take!(
            workers, duration, warmup, runs, seed, distribution, retries,
            read_keys, read_level, reads, preload, on_exhaust, max_parse_errors, tables,
            event_at, restart_at, event_timeout, event_repeat, routing, scan_copies, scan_path
        );
        if self.in_flight.is_some() {
            spec.in_flight = self.in_flight;
        }
        // the rates a flag names over a spec file's (F170)
        if let Some(rates) = &self.rate {
            spec.rates.clone_from(rates);
        }
        if self.victim.is_some() {
            spec.victim.clone_from(&self.victim);
        }
        if self.spare.is_some() {
            spec.spare.clone_from(&self.spare);
        }
        if self.event_table.is_some() {
            spec.event_table.clone_from(&self.event_table);
        }
        // a paced stream named by flag, or the file's, with whichever of its fields were given
        if let Some(table) = &self.paced {
            spec.paced.get_or_insert_with(|| Paced::new(table.clone())).table.clone_from(table);
        }
        if let Some(paced) = spec.paced.as_mut() {
            if let Some(rate) = self.paced_rate {
                paced.per_sec = rate;
            }
            if let Some(workload) = &self.paced_workload {
                paced.workload = workload.clone();
            }
            if let Some(workers) = self.paced_workers {
                paced.workers = workers;
            }
            // and its level, apart from the main load's (F180)
            if self.paced_level.is_some() {
                paced.level = self.paced_level;
            }
        }
        // each file's own preload over the file's, a flag's over a spec file's (F104)
        for (name, preload) in &self.preload_file {
            spec.preload_files.insert(name.clone(), *preload);
        }
        spec.preloaded |= self.preloaded;
        spec.dedupe |= self.dedupe;
        if self.no_verify_acks {
            spec.verify_acks = false;
        }
        // how a run puts its store back between arms, and which object arms it runs (F94)
        if let Some(between) = self.between_arms {
            spec.between_arms = between;
        }
        if let Some(List(only)) = &self.only {
            spec.object_only.clone_from(only);
        }
        spec.drop_caches |= self.drop_caches;
        Ok(spec)
    }

    /// Whether the run names its workloads, by flag or in its spec file
    ///
    /// A run that names none runs the defaults, or on a terminal opens the wizard
    /// ([F67](../../../docs/src/features/bench-run-wizard.md)). A spec file written before F67
    /// names them `mixes`, which counts too.
    ///
    /// # Errors
    ///
    /// When the spec file cannot be read or is not YAML.
    pub fn workloads_chosen(&self) -> color_eyre::Result<bool> {
        // the table workloads named, or the object mixes, which choose a run of objects (F80), or the
        // buckets to list, which choose a run of listings (F161)
        Ok(self.tables_named()? || self.objects_named()? || self.listings_named()? || self.orders_named()?)
    }

    /// Whether this run names declared tables to read in order as arms of their own, by the flag or in its
    /// spec file (F168)
    pub fn orders_named(&self) -> color_eyre::Result<bool> {
        // the flag names them outright, and a spec file by its key
        Ok(self.order_tables.is_some() || self.spec_names(&["order_tables"])?)
    }

    /// Whether this run names buckets to list as arms of their own, by the flag or in its spec file
    /// (F161)
    pub fn listings_named(&self) -> color_eyre::Result<bool> {
        // the flag names them outright, and a spec file by its key
        Ok(self.list_buckets.is_some() || self.spec_names(&["list_buckets"])?)
    }

    /// Whether this run names its table workloads, by the flag or in its spec file
    pub fn tables_named(&self) -> color_eyre::Result<bool> {
        // the flag names them outright, and a spec file under either of their names
        Ok(self.workloads.is_some() || self.spec_names(&["workloads", "mixes"])?)
    }

    /// Whether this run names its object mixes, by the flag or in its spec file (F80)
    pub fn objects_named(&self) -> color_eyre::Result<bool> {
        // the flag names them outright, and a spec file by its key
        Ok(self.objects.is_some() || self.spec_names(&["objects"])?)
    }

    /// Whether this run names tables to scan as arms of their own, by the flag or in its spec
    /// file (F115)
    pub fn scans_named(&self) -> color_eyre::Result<bool> {
        // the flag names them outright, and a spec file by its key; a bucket listed is a scan arm (F161)
        Ok(self.scan_tables.is_some()
            || self.list_buckets.is_some()
            || self.order_tables.is_some()
            || self.spec_names(&["scan_tables", "list_buckets", "order_tables"])?)
    }

    /// Whether the spec file has any of these keys, whatever it lists under them
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys to look for
    fn spec_names(&self, keys: &[&str]) -> color_eyre::Result<bool> {
        // no spec file names nothing
        let Some(path) = &self.spec else {
            return Ok(false);
        };
        let text = std::fs::read_to_string(path).map_err(|error| eyre!("{}: {error}", path.display()))?;
        let value: serde_yaml::Value =
            serde_yaml::from_str(&text).map_err(|error| eyre!("{}: {error}", path.display()))?;
        Ok(keys.iter().any(|key| value.get(*key).is_some()))
    }

    /// Every problem with what this run may do, beside the spec's own
    ///
    /// # Arguments
    ///
    /// * `spec` - The spec it asks for
    #[must_use]
    pub fn problems(&self, spec: &BenchSpec) -> Vec<String> {
        // the spec's own first
        let mut problems = spec.problems();
        let attach = spec.mode == Mode::Attach;
        // what an attached cluster allows only when asked in words
        if attach {
            // the run writes when a workload inserts, and when it loads the preload itself:
            // an attached run that is not --preloaded loads it before its first arm, whatever
            // order its workloads are in, so that is all a read needs (item 201)
            if !self.yes_write {
                // a kind a schema supplies is taken to write, since only the schema knows (F69),
                // and a paced stream that inserts writes as a workload does (F72)
                if spec.writes() {
                    // named by what inserts, a workload first
                    let what = if spec.workloads.iter().any(Workload::writes) {
                        "a workload"
                    } else {
                        "the paced stream"
                    };
                    problems.push(format!(
                        "{what} inserts into the attached cluster; pass --yes-write to allow it, knowing a row \
                         it already holds is overwritten"
                    ));
                } else if !spec.preloaded {
                    problems.push(
                        "the run loads the preload into the attached cluster before its first arm, which \
                         writes; pass --yes-write to allow it, or --preloaded if the preload is already in it"
                            .to_string(),
                    );
                }
            }
            if spec.events.iter().any(|event| *event != EventKind::None) && !self.yes_events {
                problems.push("an event acts on the attached cluster; pass --yes-events to allow it".to_string());
            }
            for (flag, given) in [
                ("--governor", self.governor.is_some()),
                ("--stop-unit", !self.stop_unit.is_empty()),
                ("--profile", self.profile),
                ("--keep-cluster", self.keep_cluster),
                ("--bench-storage", self.bench_storage.is_some()),
            ] {
                if given {
                    problems.push(format!("{flag} is for the bench's own cluster, not an attached one"));
                }
            }
        } else if self.preloaded {
            problems.push("--preloaded is for an attached cluster; the bench's own is preloaded by it".to_string());
        }
        if self.addr.is_some() && spec.events.iter().any(|event| *event != EventKind::None) {
            problems.push("--addr drives one node with no inventory, so no event can be run".to_string());
        }
        // the paced stream's settings mean nothing without a table to drive
        if spec.paced.is_none() {
            for (flag, given) in [
                ("--paced-rate", self.paced_rate.is_some()),
                ("--paced-workload", self.paced_workload.is_some()),
                ("--paced-workers", self.paced_workers.is_some()),
                ("--paced-level", self.paced_level.is_some()),
            ] {
                if given {
                    problems.push(format!("{flag} sets the paced stream, which needs --paced <table>"));
                }
            }
        }
        problems
    }
}

/// Refuse a run whose spec or flags have problems, naming every one
///
/// # Arguments
///
/// * `problems` - What is wrong
///
/// # Errors
///
/// When there is anything wrong.
pub fn refuse(problems: &[String]) -> color_eyre::Result<()> {
    // every problem at once, so they are fixed together
    if problems.is_empty() {
        return Ok(());
    }
    let lines: Vec<String> = problems.iter().map(|problem| format!("  - {problem}")).collect();
    Err(eyre!("the bench cannot run:\n{}", lines.join("\n")))
}

#[cfg(test)]
mod tests {
    use super::BenchCommand;
    use crate::cli::{Cli, Command};
    use clap::Parser;
    use shoal_loadgen::spec::Mode;

    /// Parse a bench command line
    ///
    /// # Arguments
    ///
    /// * `args` - The arguments after `bench`
    fn parse(args: &[&str]) -> BenchCommand {
        let line = std::iter::once("shoaladm").chain(std::iter::once("bench")).chain(args.iter().copied());
        match Cli::try_parse_from(line).expect("the line parses").command {
            Command::Bench(command) => command,
            other => panic!("not a bench: {other:?}"),
        }
    }

    /// Object mixes named alone choose the run, and run no table arm; named beside table
    /// workloads, both run (F80)
    #[test]
    fn object_mixes_alone_choose_a_run_of_objects() {
        let dir = tempfile::tempdir().unwrap();
        let args = |line: &[&str]| match parse(line) {
            BenchCommand::Run(args) => args,
            other => panic!("not a run: {other:?}"),
        };
        // by the flag
        let alone = args(&["run", "--dataset", "d", "--objects", "put100"]);
        assert!(alone.workloads_chosen().unwrap());
        let spec = alone.spec().unwrap();
        assert!(spec.workloads.is_empty(), "{:?}", spec.workloads);
        assert_eq!(spec.objects.len(), 1);
        // beside table workloads, both are kept
        let both = args(&["run", "--dataset", "d", "--objects", "put100", "--workloads", "rw50"]);
        let spec = both.spec().unwrap();
        assert_eq!((spec.workloads.len(), spec.objects.len()), (1, 1));
        // and by a spec file, which may name either
        for (name, text, workloads) in [
            ("objects.yml", "dataset: d\nobjects: [get100]\n", 0),
            ("both.yml", "dataset: d\nobjects: [get100]\nworkloads: [rw50]\n", 1),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, text).unwrap();
            let file = args(&["run", "--spec", &path.display().to_string()]);
            assert!(file.workloads_chosen().unwrap(), "{name}");
            assert_eq!(file.spec().unwrap().workloads.len(), workloads, "{name}");
        }
    }

    /// Workloads are chosen by the flag, or by a spec file that names them under either name
    #[test]
    fn workloads_are_chosen_by_flag_or_spec() {
        let dir = tempfile::tempdir().unwrap();
        let run = |args: &[&str]| match parse(args) {
            BenchCommand::Run(args) => args.workloads_chosen().unwrap(),
            other => panic!("not a run: {other:?}"),
        };
        assert!(!run(&["run", "--dataset", "d"]));
        assert!(run(&["run", "--dataset", "d", "--workloads", "rw50"]));
        for (name, text, chosen) in [
            ("new.yml", "dataset: d\nworkloads: [rw50]\n", true),
            ("old.yml", "dataset: d\nmixes: [rw50]\n", true),
            ("none.yml", "dataset: d\nruns: 2\n", false),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, text).unwrap();
            assert_eq!(run(&["run", "--spec", &path.display().to_string()]), chosen, "{name}");
        }
    }

    /// Flags lay over the spec file, and a run is the only bench command that needs the schema
    #[test]
    fn flags_override_the_spec_and_only_run_needs_the_schema() {
        let dir = tempfile::tempdir().unwrap();
        let spec = dir.path().join("bench.yml");
        std::fs::write(&spec, "dataset: data\nbundles: [4]\nruns: 5\n").unwrap();
        let spec_arg = spec.display().to_string();
        let command = parse(&["run", "--spec", &spec_arg, "--runs", "2", "--workloads", "read100,rw50", "--attach"]);
        assert!(command.needs_schema());
        let BenchCommand::Run(args) = command else {
            panic!("not a run");
        };
        let spec = args.spec().unwrap();
        // the file's dataset is relative to the file, its bundles kept, its runs overridden
        assert_eq!(spec.dataset, dir.path().join("data"));
        assert_eq!(spec.bundles, vec![4]);
        assert_eq!(spec.runs, 2);
        assert_eq!(spec.workloads.len(), 2);
        assert_eq!(spec.mode, Mode::Attach);
        // a custom workload is separated by a semicolon
        let BenchCommand::Run(args) = parse(&["run", "--dataset", "d", "--workloads", "read:3,insert:1;read100"]) else {
            panic!("not a run");
        };
        assert_eq!(args.spec().unwrap().workloads.len(), 2);
        assert!(!parse(&["list"]).needs_schema());
        assert!(!parse(&["compare", "a", "b", "--allow", "dataset"]).needs_schema());
    }

    /// A paced stream is named by flag or by the spec file, its fields laid over the file's, and
    /// its settings refused without a table (F72)
    #[test]
    fn a_paced_stream_is_named_by_flag_or_spec() {
        let run = |args: &[&str]| match parse(args) {
            BenchCommand::Run(args) => args,
            other => panic!("not a run: {other:?}"),
        };
        // by flag, with the defaults it does not set
        let args = run(&["run", "--dataset", "d", "--paced", "Review", "--paced-rate", "50"]);
        let paced = args.spec().unwrap().paced.unwrap();
        assert_eq!((paced.table.as_str(), paced.per_sec, paced.workers), ("Review", 50.0, 1));
        assert_eq!(paced.workload.name, "read100");
        // by file, with a flag laid over one of its fields
        let dir = tempfile::tempdir().unwrap();
        let spec = dir.path().join("bench.yml");
        std::fs::write(&spec, "dataset: d\npaced:\n  table: Review\n  per_sec: 5\n  workers: 2\n").unwrap();
        let spec_arg = spec.display().to_string();
        let args = run(&["run", "--spec", &spec_arg, "--paced-workload", "insert100"]);
        let paced = args.spec().unwrap().paced.unwrap();
        assert_eq!((paced.per_sec, paced.workers, paced.workload.name.as_str()), (5.0, 2, "insert100"));
        // a paced stream that inserts into an attached cluster needs --yes-write like a workload
        let args = run(&["run", "--attach", "--dataset", "d", "--workloads", "read100", "--preloaded", "--paced", "R",
            "--paced-workload", "rw50"]);
        let problems = args.problems(&args.spec().unwrap()).join("\n");
        assert!(problems.contains("the paced stream inserts"), "{problems}");
        // and its settings without a table are refused by name
        let args = run(&["run", "--dataset", "d", "--paced-rate", "5"]);
        let problems = args.problems(&args.spec().unwrap()).join("\n");
        assert!(problems.contains("--paced-rate sets the paced stream"), "{problems}");
    }

    /// An attached cluster refuses writes, events and host changes unless asked in words
    #[test]
    fn an_attached_run_refuses_what_it_was_not_allowed() {
        let BenchCommand::Run(args) = parse(&[
            "run", "--attach", "--dataset", "d", "--workloads", "read100,insert100", "--governor", "performance",
        ]) else {
            panic!("not a run");
        };
        let spec = args.spec().unwrap();
        let problems = args.problems(&spec).join("\n");
        assert!(problems.contains("--yes-write"), "{problems}");
        assert!(problems.contains("--governor"), "{problems}");
        // with the data already there and writes allowed, nothing is left; spelled
        // with the flag's name before F67, which still parses
        let BenchCommand::Run(args) = parse(&[
            "run", "--attach", "--dataset", "d", "--mixes", "read100,insert100", "--preloaded", "--yes-write",
        ]) else {
            panic!("not a run");
        };
        let spec = args.spec().unwrap();
        assert_eq!(spec.workloads.len(), 2);
        assert!(args.problems(&spec).is_empty(), "{:?}", args.problems(&spec));
    }

    /// An attached run loads its own preload before its first arm, so a workload that reads may
    /// come first once writes are allowed; a run that only reads still needs one or the other
    #[test]
    fn an_attached_read_first_runs_once_writes_are_allowed() {
        let problems = |line: &[&str]| {
            let BenchCommand::Run(args) = parse(line) else {
                panic!("not a run");
            };
            let spec = args.spec().unwrap();
            args.problems(&spec)
        };
        // reads listed before inserts, writes allowed: the preload goes in before either
        let allowed = problems(&["run", "--attach", "--dataset", "d", "--workloads", "read100,insert100", "--yes-write"]);
        assert!(allowed.is_empty(), "{allowed:?}");
        // only reads, nothing allowed: the preload would write, so one of the two is asked for
        let refused = problems(&["run", "--attach", "--dataset", "d", "--workloads", "read100"]).join("\n");
        assert!(refused.contains("--yes-write") && refused.contains("--preloaded"), "{refused}");
        for flag in ["--yes-write", "--preloaded"] {
            let allowed = problems(&["run", "--attach", "--dataset", "d", "--workloads", "read100", flag]);
            assert!(allowed.is_empty(), "{flag}: {allowed:?}");
        }
    }

    /// `--preload-file` names a file's own preload by its table or bucket, once a file, over
    /// `--preload` for the rest, and a value without a name is refused (F104)
    #[test]
    fn a_file_is_preloaded_by_its_own_flag() {
        use shoal_loadgen::feed::Preload;
        let args = |line: &[&str]| match parse(line) {
            BenchCommand::Run(args) => args,
            other => panic!("not a run: {other:?}"),
        };
        // the table whole, the bucket's 1,024, and every other file at --preload
        let run = args(&[
            "run", "--dataset", "d", "--workloads", "read100", "--preload", "1024",
            "--preload-file", "Movie=100%", "--preload-file", "Posters=8",
        ]);
        let spec = run.spec().unwrap();
        assert_eq!(spec.preload_of("Movie"), Preload::Percent(100.0));
        assert_eq!(spec.preload_of("Posters"), Preload::Rows(8));
        assert_eq!(spec.preload_of("Review"), Preload::Rows(1024));
        // a value with no name, or no value, is refused at the line
        let line = |value: &str| {
            let words = ["shoaladm", "bench", "run", "--dataset", "d", "--preload-file", value];
            Cli::try_parse_from(words).map(|_| ())
        };
        assert!(line("=100%").is_err());
        assert!(line("Movie").is_err());
        assert!(line("Movie=lots").is_err());
    }

    /// `--scan-copies` names which copies a scan reads, rotated when it is not given, and a name it
    /// does not know is refused at the line ([X38](../../docs/src/future-work/scans/copies-two-ways.md))
    #[test]
    fn a_scan_reads_the_copies_its_flag_names() {
        use shoal_loadgen::scans::ScanCopies;
        let spec = |extra: &[&str]| {
            let mut line = vec!["run", "--dataset", "d", "--scan-tables", "Big"];
            line.extend_from_slice(extra);
            match parse(&line) {
                BenchCommand::Run(args) => args.spec().unwrap(),
                other => panic!("not a run: {other:?}"),
            }
        };
        assert_eq!(spec(&[]).scan_copies, ScanCopies::Rotated);
        assert_eq!(spec(&["--scan-copies", "followers"]).scan_copies, ScanCopies::Followers);
        assert_eq!(spec(&["--scan-copies", "voters"]).scan_copies, ScanCopies::Voters);
        assert_eq!(spec(&["--scan-copies", "leaders"]).scan_copies, ScanCopies::Leaders);
        let words = ["shoaladm", "bench", "run", "--dataset", "d", "--scan-copies", "everyone"];
        assert!(Cli::try_parse_from(words).is_err());
    }

    /// `--rate` offers each workload it names at its rate and leaves the rest closed loop, and an entry
    /// that is not workload=rate is refused at the line ([F170](../../docs/src/features/bench-offered-rate.md))
    #[test]
    fn a_rate_flag_offers_the_workloads_it_names() {
        // a run's spec from a line of flags, two workloads at a bundle of one
        let spec = |extra: &[&str]| {
            let mut line = vec!["run", "--dataset", "d", "--workloads", "rw50,insert100", "--bundles", "1"];
            line.extend_from_slice(extra);
            match parse(&line) {
                BenchCommand::Run(args) => args.spec().unwrap(),
                other => panic!("not a run: {other:?}"),
            }
        };
        // no flag offers nothing: every arm a closed loop
        assert!(spec(&[]).rates.is_empty());
        let offered = spec(&["--rate", "rw50=5800, insert100=3000"]);
        assert_eq!(
            offered.rates,
            std::collections::BTreeMap::from([("insert100".to_string(), 3000.0), ("rw50".to_string(), 5800.0)])
        );
        let rates: Vec<(String, Option<f64>)> = offered.arms().iter().map(|arm| (arm.id.0.clone(), arm.rate)).collect();
        assert!(rates.contains(&("rw50/b1/none".to_string(), Some(5800.0))), "{rates:?}");
        assert!(rates.contains(&("insert100/b1/none".to_string(), Some(3000.0))), "{rates:?}");
        // an entry that is not workload=rate, or a rate that is not a number, is refused at the line
        for bad in ["rw50:5800", "rw50=fast"] {
            let words = ["shoaladm", "bench", "run", "--dataset", "d", "--rate", bad];
            assert!(Cli::try_parse_from(words).is_err(), "{bad}");
        }
    }

    /// A scan reads through a client's pages unless `--scan-path walk` names the admin walk, and a
    /// path it does not know is refused at the line ([F154](../../docs/src/features/bench-client-scans.md))
    #[test]
    fn a_scan_reads_through_client_pages_unless_named() {
        use shoal_loadgen::scans::ScanPath;
        let spec = |extra: &[&str]| {
            let mut line = vec!["run", "--dataset", "d", "--scan-tables", "Big"];
            line.extend_from_slice(extra);
            match parse(&line) {
                BenchCommand::Run(args) => args.spec().unwrap(),
                other => panic!("not a run: {other:?}"),
            }
        };
        assert_eq!(spec(&[]).scan_path, ScanPath::Pages);
        assert_eq!(spec(&["--scan-path", "walk"]).scan_path, ScanPath::Walk);
        assert_eq!(spec(&["--scan-path", "pages"]).scan_path, ScanPath::Pages);
        assert_eq!(spec(&["--scan-path", "count"]).scan_path, ScanPath::Count);
        let words = ["shoaladm", "bench", "run", "--dataset", "d", "--scan-path", "both"];
        assert!(Cli::try_parse_from(words).is_err());
    }

    /// `--get-buckets` names the buckets a get pass reads before the arms, by flag or spec file, and
    /// chooses no workload; a name no bucket could have is refused
    /// ([F171](../../docs/src/features/bench-get-pass-and-event-repeat.md))
    #[test]
    fn the_get_buckets_flag_names_buckets_got_before_the_arms() {
        let dir = tempfile::tempdir().unwrap();
        let args = |line: &[&str]| match parse(line) {
            BenchCommand::Run(args) => args,
            other => panic!("not a run: {other:?}"),
        };
        // none by default, and the flag's buckets in its order
        let plain = args(&["run", "--dataset", "d", "--workloads", "rw50"]).spec().unwrap();
        assert!(plain.get_buckets.is_empty());
        let run = args(&["run", "--dataset", "d", "--workloads", "rw50", "--get-buckets", "Inline,Posters"]);
        let spec = run.spec().unwrap();
        assert_eq!(spec.get_buckets, vec!["Inline".to_string(), "Posters".to_string()]);
        assert!(run.problems(&spec).is_empty(), "{:?}", run.problems(&spec));
        // a get pass is no workload: a run naming it alone still runs the defaults, or opens the wizard
        let alone = args(&["run", "--dataset", "d", "--get-buckets", "Inline"]);
        assert!(!alone.workloads_chosen().unwrap());
        assert_eq!(alone.spec().unwrap().workloads, shoal_loadgen::spec::BenchSpec::default().workloads);
        // and by a spec file
        let path = dir.path().join("got.yml");
        std::fs::write(&path, "dataset: d\nworkloads: [rw50]\nget_buckets: [Inline]\n").unwrap();
        let file = args(&["run", "--spec", &path.display().to_string()]).spec().unwrap();
        assert_eq!(file.get_buckets, vec!["Inline".to_string()]);
        // a name with a slash is refused, as a listed bucket's is
        let bad = args(&["run", "--dataset", "d", "--workloads", "rw50", "--get-buckets", "a/b"]);
        let spec = bad.spec().unwrap();
        assert!(bad.problems(&spec).iter().any(|problem| problem.contains("got bucket")), "{:?}", bad.problems(&spec));
    }

    /// `--event-repeat` runs the scan event's whole scan that many times, once when it is not given,
    /// and refuses none, a repeat with no scan event, and a count that is not one
    /// ([F171](../../docs/src/features/bench-get-pass-and-event-repeat.md))
    #[test]
    fn the_event_repeat_flag_repeats_the_scan_event() {
        let dir = tempfile::tempdir().unwrap();
        let args = |line: &[&str]| match parse(line) {
            BenchCommand::Run(args) => args,
            other => panic!("not a run: {other:?}"),
        };
        let base = ["run", "--dataset", "d", "--workloads", "rw50", "--events", "scan", "--event-table", "Inline"];
        // once by default, and the flag's count over it
        assert_eq!(args(&base).spec().unwrap().event_repeat, 1);
        let mut line = base.to_vec();
        line.extend_from_slice(&["--event-repeat", "3"]);
        let run = args(&line);
        let spec = run.spec().unwrap();
        assert_eq!(spec.event_repeat, 3);
        assert!(run.problems(&spec).is_empty(), "{:?}", run.problems(&spec));
        // a spec file's count, and a file without one read as once
        for (name, text, repeat) in [
            ("twice.yml", "dataset: d\nworkloads: [rw50]\nevents: [scan]\nevent_repeat: 2\n", 2),
            ("once.yml", "dataset: d\nworkloads: [rw50]\nevents: [scan]\n", 1),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, text).unwrap();
            assert_eq!(args(&["run", "--spec", &path.display().to_string()]).spec().unwrap().event_repeat, repeat, "{name}");
        }
        // none at all, and a repeat beside no scan event, are refused
        let mut zero = base.to_vec();
        zero.extend_from_slice(&["--event-repeat", "0"]);
        let run = args(&zero);
        let spec = run.spec().unwrap();
        assert!(run.problems(&spec).iter().any(|problem| problem.contains("at least 1")), "{:?}", run.problems(&spec));
        let run = args(&["run", "--dataset", "d", "--workloads", "rw50", "--events", "none", "--event-repeat", "2"]);
        let spec = run.spec().unwrap();
        assert!(run.problems(&spec).iter().any(|problem| problem.contains("no `scan` event")), "{:?}", run.problems(&spec));
        // and a count that is no number at the line
        let words = ["shoaladm", "bench", "run", "--dataset", "d", "--event-repeat", "x"];
        assert!(Cli::try_parse_from(words).is_err());
    }

    /// The level flags reach the spec: `--levels` a list every arm is run at, `--event-level` the scan event's and
    /// `--paced-level` the paced stream's, each over a spec file's, and the paced level is refused without a paced
    /// stream ([F180](../../docs/src/features/bench-latency-levels.md))
    #[test]
    fn levels_event_level_and_paced_level_reach_the_spec() {
        use shoal::shared::levels::LatencyLevel;
        let args = |line: &[&str]| match parse(line) {
            BenchCommand::Run(args) => args,
            other => panic!("not a run: {other:?}"),
        };
        // none named: every arm at its requests' defaults, and no level in the spec
        let plain = args(&["run", "--dataset", "d", "--workloads", "read100"]).spec().unwrap();
        assert!(plain.levels.is_empty());
        assert_eq!(plain.event_level, None);
        // each flag reaches its field
        let run = args(&[
            "run", "--dataset", "d", "--workloads", "read100", "--levels", "critical,bulk", "--events", "scan",
            "--event-table", "Item", "--event-level", "standard", "--paced", "Review", "--paced-level", "critical",
        ]);
        let spec = run.spec().unwrap();
        assert_eq!(spec.levels, vec![LatencyLevel::Critical, LatencyLevel::Bulk]);
        assert_eq!(spec.event_level, Some(LatencyLevel::Standard));
        assert_eq!(spec.paced.as_ref().and_then(|paced| paced.level), Some(LatencyLevel::Critical));
        // the arms each name their level before their event
        let ids: Vec<String> = spec.arms().into_iter().map(|arm| arm.id.0).collect();
        assert!(ids.contains(&"read100/b1/at-critical/scan".to_string()), "{ids:?}");
        assert!(ids.contains(&"read100/b1/at-bulk/scan".to_string()), "{ids:?}");
        // a level no node knows is refused as the flag is read
        assert!(Cli::try_parse_from(["shoaladm", "bench", "run", "--dataset", "d", "--levels", "urgent"]).is_err());
        // and a paced level with no paced stream is refused by name
        let run = args(&["run", "--dataset", "d", "--workloads", "read100", "--paced-level", "bulk"]);
        let spec = run.spec().unwrap();
        assert!(run.problems(&spec).iter().any(|problem| problem.contains("--paced-level")), "{:?}", run.problems(&spec));
    }
}
