//! What an order index of many commits holds and costs: its runs, what its merges rewrote, and what a covering
//! ordered page reads of it cold
//! ([O193](../../docs/src/appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits))
//!
//! Its own binary, since it arms process-wide switches, and its test takes a turn.
//!
//! `what_an_index_of_many_commits_costs` is a measurement, printed and judged by nobody, run on its own in release:
//! a standalone node in this process whose intent logs rotate small, so a load of a million or so writes to a
//! declared table makes about a thousand commits an index. Each run loads one shape, waits for the index to come to
//! rest, restarts the node so the index's page cache is cold, and reads the first covering ordered page of each of
//! a sample of sensors one at a time, one JSON line a run:
//!
//! `SHOAL_ORDER_RUNS_DIR=/optane/o193 cargo test --release -p shoal --test order_runs -- --ignored --nocapture what_an_index_of_many_commits_costs`
//!
//! Its runs are named by the environment:
//!
//! - `ORDER_RUNS_SHAPES` (`grow,bounded`): `grow` writes every sensor's next day in turn, every write a new
//!   entry, as X21's readings are; `bounded` writes random days of a fixed set, an insert over a day or a new one
//!   and one write in eight a delete, so the index's live entries stop growing and its removals pile up.
//! - `ORDER_RUNS_SIDES` (`tiered,lazy`): the sides each round runs: `tiered` holds every index to tiering alone, as
//!   its merges ran before O193 (`faults::hold_lazy_merges`), `lazy` is the tree, its oldest run taking in the stretch
//!   above it at a quarter of it, and `lazy2` the same at a half (`faults::set_absorb_ratio`).
//! - `ORDER_RUNS_ROUNDS` (`4`), each round its shapes' sides in turn, the first side moving on by one a round.
//! - `ORDER_RUNS_SHARDS` (`2`), `ORDER_RUNS_EXCLUDE_CORES` (the physical cores no shard takes, `12,13,14,15`) and
//!   `ORDER_RUNS_CLIENT_CPUS` (the cpus the client's threads run on, `12,13,14`).
//! - `ORDER_RUNS_MEMORY` (`4GiB`) and `ORDER_RUNS_LOG` (an intent log's bytes, `16384`).
//! - `ORDER_RUNS_SENSORS` (`4096`), `ORDER_RUNS_DAYS` (a `grow` sensor's days, `1024`), `ORDER_RUNS_BOUNDED_DAYS`
//!   (a `bounded` sensor's days, `64`) and `ORDER_RUNS_WRITES` (a `bounded` load's writes, `4194304`).
//! - `ORDER_RUNS_DEPTH` (bundles in flight, `8`) and `ORDER_RUNS_BUNDLE` (writes a bundle, `256`).
//! - `ORDER_RUNS_PAGES` (sensors whose first page is read after the restart, `256`) and `ORDER_RUNS_PAGE_ROWS`
//!   (entries a page, `100`).
//! - `ORDER_RUNS_LABEL` (the host, `europa`).

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use serde_json::{json, Value};
use shoal::client::Shoal;
use shoal::server::conf::Conf;
use shoal::server::faults;
use shoal::shared::identity::TableId;
use shoal::shared::ordered::{ordered_fingerprint, OrderedSpec};
use shoal::shared::placement::tablet_range;
use shoal::shared::protocol::scan::{ScanAnswer, ScanBody, ScanCursor, ScanPage, ScanTarget};
use shoal::shared::protocol::stats::OrderStats;
use shoal::shared::traits::QuerySupport;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

mod utils;

use utils::TestError;

/// One sensor's reading a day, in day order under its sensor, its value covered
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "RunsDb", spread = 1)]
pub struct Reading {
    /// The sensor, which places its partition
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions
    #[shoal(partition, order)]
    pub day: u32,
    /// What the sensor read, covered
    #[shoal(update, cover)]
    pub value: i64,
}

/// The schema every row here belongs to
#[db]
pub struct RunsDb {
    /// The readings, which declare an order
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
}

/// A client of the schema
type Client = Shoal<RunsDbClient>;

/// The turn every test here takes, since each arms switches every shard of the process reads
static TURN: Mutex<()> = Mutex::new(());

/// What a load writes
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// Every sensor's next day in turn, every write a new entry
    Grow,
    /// Random days of a fixed set, an insert over a day or a new one and one write in eight a delete
    Bounded,
}

impl Shape {
    /// The shape a name names
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    fn named(name: &str) -> Option<Shape> {
        // by the names the environment uses
        match name {
            "grow" => Some(Shape::Grow),
            "bounded" => Some(Shape::Bounded),
            _ => None,
        }
    }

    /// Its name, as its lines carry it
    fn name(self) -> &'static str {
        // as the environment names it
        match self {
            Shape::Grow => "grow",
            Shape::Bounded => "bounded",
        }
    }
}

/// What a run's sides are: the merge rule before O193, the tree, or the tree at another share
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    /// Every index held to tiering alone (`faults::hold_lazy_merges`)
    Tiered,
    /// The tree: the oldest run takes in the stretch above it once they hold a quarter of it
    Lazy,
    /// The tree at a half of the oldest run (`faults::set_absorb_ratio`)
    Lazy2,
}

impl Side {
    /// The side a name names
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    fn named(name: &str) -> Option<Side> {
        // by the names the environment uses
        match name {
            "tiered" => Some(Side::Tiered),
            "lazy" => Some(Side::Lazy),
            "lazy2" => Some(Side::Lazy2),
            _ => None,
        }
    }

    /// Its name, as its lines carry it
    fn name(self) -> &'static str {
        // as the environment names it
        match self {
            Side::Tiered => "tiered",
            Side::Lazy => "lazy",
            Side::Lazy2 => "lazy2",
        }
    }

    /// Arm its switches before a node starts
    fn set(self) {
        // tiering alone held, or the share the oldest run takes a stretch in at
        faults::hold_lazy_merges(self == Side::Tiered);
        faults::set_absorb_ratio((self == Side::Lazy2).then_some(2));
    }
}

/// What every run is told
#[derive(Debug, Clone)]
struct Run {
    /// The node's shards
    shards: usize,
    /// The physical cores no shard takes
    exclude_cores: Vec<usize>,
    /// The node's memory in bytes
    memory: usize,
    /// An intent log's bytes, after which it rotates and its job commits the index
    log: u64,
    /// The sensors
    sensors: u64,
    /// A `grow` sensor's days
    days: u32,
    /// A `bounded` sensor's days
    bounded_days: u32,
    /// A `bounded` load's writes
    writes: u64,
    /// Bundles in flight
    depth: usize,
    /// Writes a bundle
    bundle: u64,
    /// Sensors read after the restart
    pages: u64,
    /// Entries a page hands out at most
    page_rows: u32,
}

/// A comma separated list from the environment, or its default
///
/// # Arguments
///
/// * `name` - The variable
/// * `default` - What it is when unset
fn list<T: std::str::FromStr>(name: &str, default: &str) -> Vec<T> {
    // each item parsed, an unparsable one left out
    std::env::var(name)
        .unwrap_or_else(|_| default.to_owned())
        .split(',')
        .filter_map(|item| item.trim().parse().ok())
        .collect()
}

/// A number from the environment, or its default
///
/// # Arguments
///
/// * `name` - The variable
/// * `default` - What it is when unset
fn number(name: &str, default: u64) -> u64 {
    // parsed, or the default
    std::env::var(name).ok().and_then(|value| value.trim().parse().ok()).unwrap_or(default)
}

/// Let the calling thread run only on some cpus
///
/// # Arguments
///
/// * `cpus` - The cpus
fn pin(cpus: &[usize]) {
    // SAFETY: a zeroed cpu_set_t is the empty set, a valid value of a plain C struct
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    for cpu in cpus {
        // SAFETY: a cpu this process may run on is below the set's size
        unsafe { libc::CPU_SET(*cpu, &mut set) };
    }
    // SAFETY: pid 0 names the calling thread, and the size and the pointer are of a set that lives across the
    // call, which reads it alone
    let _ = unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) };
}

/// This process's cpu so far, user and system together, in seconds, as `/proc/self/stat` counts it
fn process_cpu_secs() -> f64 {
    // the fields after the command's closing parenthesis, utime and stime the twelfth and thirteenth of them
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields: Vec<&str> =
        stat.rsplit_once(')').map(|(_, rest)| rest.split_whitespace().collect()).unwrap_or_default();
    let ticks = |at: usize| fields.get(at).and_then(|field| field.parse::<u64>().ok()).unwrap_or(0);
    // SAFETY: sysconf reads a constant of the system and touches no memory of ours
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1);
    #[allow(clippy::cast_precision_loss)]
    let secs = (ticks(11) + ticks(12)) as f64 / hz as f64;
    secs
}

/// A cheap deterministic stream, so a run's writes and its sample are the same on every run
struct Stream(u64);

impl Stream {
    /// The next number
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// A number drawn from a write's place, the same for that place on every run
///
/// # Arguments
///
/// * `at` - The write's place in its load
fn mixed(at: u64) -> u64 {
    // a splitmix64 step over the place
    let mut z = at.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The node's conf: the test's storage, its shards and memory, its logs rotated small, the product's archive map
///
/// # Arguments
///
/// * `temp_dir` - Its storage
/// * `run` - What every run is told
fn conf(temp_dir: &tempfile::TempDir, run: &Run) -> Conf {
    // the test's storage, its shards and its memory
    let mut conf = utils::build_config(temp_dir);
    conf.resources.cores = Some(run.shards);
    conf.resources.memory = run.memory;
    conf.resources.exclude_cores = run.exclude_cores.clone();
    // the product's archive map rather than the tests' small one, and quiet
    conf.storage.default.filesystem.map = shoal::storage::fs::conf::ArchiveMapConf::default();
    conf.tracing.level = shoal::server::conf::TraceLevel::Warn;
    // its intent logs rotated small, so each rotation's job commits the index often
    conf.storage.default.filesystem.latency_sensitive.intent_log_size = run.log;
    // the cores the run names, kept as they are, and said where its shards ran (item 472)
    utils::place_timing(&mut conf);
    conf
}

/// Each shard's order index figures of the readings
///
/// # Arguments
///
/// * `pool` - The node
fn order_stats(pool: &ShoalPool<RunsDb>) -> Vec<OrderStats> {
    // a shard's answer each, read back
    pool.replication_verb(shoal::server::replication::ReplicationVerb::OrderStats { table: TableId::of("Reading") })
        .expect("the shards answered")
        .into_iter()
        .filter_map(|answer| answer.ok().and_then(|json| serde_json::from_value::<OrderStats>(json).ok()))
        .collect()
}

/// Wait until the index comes to rest: its commits, merges and runs the same over two seconds, its delta committed
///
/// # Arguments
///
/// * `pool` - The node
/// * `within` - The longest it waits
async fn settle(pool: &ShoalPool<RunsDb>, within: Duration) -> Vec<OrderStats> {
    let deadline = Instant::now() + within;
    let (mut last, mut still) = (Vec::new(), 0);
    loop {
        // what moves while a commit or a merge is under way
        let stats = order_stats(pool);
        let shape: Vec<(u64, u64, u64, u64)> =
            stats.iter().map(|stats| (stats.commits, stats.merges, stats.runs, stats.delta_bytes)).collect();
        still = if shape == last { still + 1 } else { 0 };
        last = shape;
        if still >= 4 || Instant::now() >= deadline {
            return stats;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Load a shape's writes, `depth` bundles in flight, and say how many were written and how long it took
///
/// # Arguments
///
/// * `client` - The client
/// * `run` - What every run is told
/// * `shape` - What it writes
async fn load(client: &Arc<Client>, run: &Run, shape: Shape) -> Result<(u64, u64, f64), TestError> {
    let total = match shape {
        Shape::Grow => run.sensors * u64::from(run.days),
        Shape::Bounded => run.writes,
    };
    let (next, failed) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(run.depth);
    for _ in 0..run.depth {
        let (client, next, failed, run) = (client.clone(), next.clone(), failed.clone(), run.clone());
        tasks.push(tokio::spawn(async move {
            loop {
                // the next bundle's places, until the load is written
                let from = next.fetch_add(run.bundle, Ordering::Relaxed);
                if from >= total {
                    return Ok::<(), TestError>(());
                }
                let mut bundle = client.query();
                for at in from..(from + run.bundle).min(total) {
                    bundle = match shape {
                        // day-major, every sensor's next day in turn
                        Shape::Grow => {
                            let day = u32::try_from(at / run.sensors).unwrap_or(u32::MAX);
                            #[allow(clippy::cast_possible_wrap)]
                            bundle.add(Reading { sensor: at % run.sensors, day, value: at as i64 })
                        }
                        // a random day of the fixed set, one write in eight a delete
                        Shape::Bounded => {
                            let drawn = mixed(at);
                            let sensor = drawn % run.sensors;
                            let day = u32::try_from((drawn >> 24) % u64::from(run.bounded_days)).unwrap_or(0);
                            if (drawn >> 56) % 8 == 0 {
                                bundle.add(ReadingDelete::new(sensor, day))
                            } else {
                                #[allow(clippy::cast_possible_wrap)]
                                bundle.add(Reading { sensor, day, value: at as i64 })
                            }
                        }
                    };
                }
                let mut answers = client.send(bundle).await?;
                while let Some(answer) = answers.next().await? {
                    if answer.error().is_some() {
                        failed.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }
    for task in tasks {
        task.await.expect("a load task")?;
    }
    Ok((total, failed.load(Ordering::Relaxed), started.elapsed().as_secs_f64()))
}

/// The bounds of a sensor's every day, in its tablet
///
/// # Arguments
///
/// * `sensor` - The sensor
fn bounds(sensor: u64) -> OrderedSpec {
    // the placement value's whole range
    let scan = ReadingScan::under(ReadingPlacement { sensor });
    let tablet = scan.tablets()[0];
    let (lower, upper) = scan.bounds(tablet);
    OrderedSpec { lower, upper, rows: None }
}

/// A covering ordered page of a sensor's days, at a position or its lower bound
///
/// # Arguments
///
/// * `spec` - The page's bounds
/// * `position` - Where the page before it left the range, empty for none
/// * `rows` - The most entries it hands out
fn ordered_page(spec: &OrderedSpec, position: &[u8], rows: u32) -> ScanPage {
    let table = TableId::of("Reading");
    let tablet = spec.tablet().expect("its bounds are in a tablet");
    let fingerprint = RunsDbClient::table_fingerprint_of(table).map(ordered_fingerprint).unwrap_or(0);
    ScanPage {
        page: Uuid::now_v7(),
        scan: Uuid::now_v7(),
        target: table.0,
        fingerprint,
        layout: 0,
        kind: ScanTarget::Ordered,
        level: None,
        latency: None,
        body: ScanBody::Rows,
        tablet_bits: 12,
        groups: false,
        rows,
        answer_bytes: 0,
        work: 0,
        deadline_ms: 0,
        tablets: [tablet].into_iter().collect(),
        cursors: match position.is_empty() {
            true => Vec::new(),
            false => vec![ScanCursor {
                key: tablet_range(tablet).0,
                position: position.to_vec(),
            }],
        },
        floors: Vec::new(),
        terms: Vec::new(),
        spec: spec.encode().into(),
    }
}

/// Read a sensor's first covering ordered page, from the lower bound of its days, and say what it answered
///
/// A sensor's later pages find most of the index pages its first read already cached, so the first page is what a
/// covering page costs an index of its runs cold: a page of each run whose pages hold the sensor's first days.
///
/// # Arguments
///
/// * `client` - The client
/// * `sensor` - The sensor
/// * `rows` - The most entries the page hands out
async fn first_page(client: &Client, sensor: u64, rows: u32) -> Result<ScanAnswer, TestError> {
    // the page from the range's lower bound, held to its page and to reading no partition
    let spec = bounds(sensor);
    let page = ordered_page(&spec, &[], rows);
    let (answer, _body) = client.ask_scan_page(&page).await?;
    answer.check_against(&page, page.body_bound()).expect("the answer is its page's");
    assert_eq!(answer.partitions_read, 0, "a covering page read a partition: {answer:?}");
    Ok(answer)
}

/// The figures every shard's index gives, summed and by their most, as a line's fields
///
/// # Arguments
///
/// * `prefix` - What each field's name begins with
/// * `stats` - Each shard's figures
/// * `line` - The line
fn index_fields(prefix: &str, stats: &[OrderStats], line: &mut serde_json::Map<String, Value>) {
    // each index's runs and commits, and what every index's merges rewrote together
    let runs: Vec<u64> = stats.iter().map(|stats| stats.runs).collect();
    let runs_max: Vec<u64> = stats.iter().map(|stats| stats.runs_max).collect();
    let commits: Vec<u64> = stats.iter().map(|stats| stats.commits).collect();
    let committed: u64 = stats.iter().map(|stats| stats.committed_entries).sum();
    let merged: u64 = stats.iter().map(|stats| stats.merged_entries).sum();
    line.insert(format!("{prefix}runs"), json!(runs));
    line.insert(format!("{prefix}runs_max"), json!(runs_max));
    line.insert(format!("{prefix}commits"), json!(commits));
    line.insert(format!("{prefix}committed_entries"), json!(committed));
    line.insert(format!("{prefix}merged_entries"), json!(merged));
    line.insert(format!("{prefix}merges"), json!(stats.iter().map(|stats| stats.merges).sum::<u64>()));
    #[allow(clippy::cast_precision_loss)]
    let rewrites = merged as f64 / committed.max(1) as f64;
    line.insert(format!("{prefix}rewrites"), json!(rewrites));
}

/// Load a shape on a fresh node, let its index come to rest, restart it, read covering pages cold, and print a
/// line of what it held and cost
///
/// # Arguments
///
/// * `run` - What every run is told
/// * `shape` - What it writes
/// * `side` - The side
/// * `round` - The round, which the line carries
/// * `label` - The host, which the line carries
async fn one_run(run: &Run, shape: Shape, side: Side, round: u64, label: &str) -> Result<(), TestError> {
    // the side's switches before the node starts, and a fresh directory under the one named
    side.set();
    let temp_dir = match std::env::var("SHOAL_ORDER_RUNS_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    let (client, pool) = utils::start_with_conf::<RunsDb>(conf(&temp_dir, run)).await?;
    utils::report_placement(pool.shard_cpus());
    let client = Arc::new(client);
    // the load, its cpu the whole process's, and every index's runs sampled each quarter second while it runs
    let cpu_before = process_cpu_secs();
    let loading = tokio::spawn({
        let (client, run) = (client.clone(), run.clone());
        async move { load(&client, &run, shape).await }
    });
    let (mut samples, mut sampled_runs) = (0u64, 0u64);
    while !loading.is_finished() {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let stats = order_stats(&pool);
        sampled_runs += stats.iter().map(|stats| stats.runs).sum::<u64>();
        samples += stats.len() as u64;
    }
    let (writes, failed, load_secs) = loading.await.expect("the load's task")?;
    let load_cpu = process_cpu_secs() - cpu_before;
    let loaded = settle(&pool, Duration::from_secs(300)).await;
    // started again, so the index's pages are read cold
    drop(client);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<RunsDb>(conf(&temp_dir, run)).await?;
    let started = settle(&pool, Duration::from_secs(120)).await;
    // the first covering page of each of a seeded sample of sensors, one in flight
    let mut stream = Stream(0x2545_f491_4f6c_dd1d ^ round);
    let (mut pages, mut entries, mut from_archives) = (0u64, 0u64, 0u64);
    let began = Instant::now();
    for _ in 0..run.pages {
        let sensor = stream.next() % run.sensors;
        let answer = first_page(&client, sensor, run.page_rows).await?;
        pages += 1;
        entries += u64::from(answer.rows_out);
        from_archives += answer.from_archives;
    }
    let read_secs = began.elapsed().as_secs_f64();
    let read = order_stats(&pool);
    // the run's line: what it was, what its load did and left, and what its pages read
    let mut line = serde_json::Map::new();
    line.insert("leg".into(), json!("order_runs"));
    line.insert("label".into(), json!(label));
    line.insert("shape".into(), json!(shape.name()));
    line.insert("side".into(), json!(side.name()));
    line.insert("round".into(), json!(round));
    line.insert("shards".into(), json!(run.shards));
    line.insert("log".into(), json!(run.log));
    line.insert("writes".into(), json!(writes));
    line.insert("failed".into(), json!(failed));
    line.insert("load_secs".into(), json!(load_secs));
    #[allow(clippy::cast_precision_loss)]
    let per_sec = writes as f64 / load_secs;
    line.insert("writes_per_sec".into(), json!(per_sec));
    #[allow(clippy::cast_precision_loss)]
    let cpu_per_write = load_cpu * 1e9 / writes.max(1) as f64;
    line.insert("cpu_ns_per_write".into(), json!(cpu_per_write));
    index_fields("", &loaded, &mut line);
    #[allow(clippy::cast_precision_loss)]
    let runs_mean = sampled_runs as f64 / samples.max(1) as f64;
    line.insert("runs_mean".into(), json!(runs_mean));
    index_fields("started_", &started, &mut line);
    line.insert("pages".into(), json!(pages));
    line.insert("entries".into(), json!(entries));
    line.insert("read_secs".into(), json!(read_secs));
    #[allow(clippy::cast_precision_loss)]
    let (pages_f, reads, hits) = (
        pages.max(1) as f64,
        read.iter().map(|stats| stats.page_reads).sum::<u64>() as f64,
        read.iter().map(|stats| stats.page_hits).sum::<u64>() as f64,
    );
    #[allow(clippy::cast_precision_loss)]
    let device_pages = from_archives as f64 / 4096.0;
    line.insert("index_pages_per_page".into(), json!(device_pages / pages_f));
    line.insert("index_reads_per_page".into(), json!(reads / pages_f));
    line.insert("index_hits_per_page".into(), json!(hits / pages_f));
    line.insert("pages_per_sec".into(), json!(pages_f / read_secs));
    println!("ORDER_RUNS {}", Value::Object(line));
    drop(client);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(temp_dir);
    Ok(())
}

/// What an order index of many commits holds and what a covering page reads of it cold, by shape and side, a line
/// a run (O193)
#[test]
#[ignore = "a measurement, printed and judged by nobody"]
fn what_an_index_of_many_commits_costs() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    // what every run is told
    let memory = std::env::var("ORDER_RUNS_MEMORY").unwrap_or_else(|_| "4GiB".to_owned());
    let memory = shoal::server::conf::Resources::default().memory(memory.as_str()).expect("a memory").memory;
    let run = Run {
        shards: usize::try_from(number("ORDER_RUNS_SHARDS", 2)).unwrap_or(2),
        exclude_cores: list("ORDER_RUNS_EXCLUDE_CORES", "12,13,14,15"),
        memory,
        log: number("ORDER_RUNS_LOG", 16 << 10),
        sensors: number("ORDER_RUNS_SENSORS", 4_096).max(1),
        days: u32::try_from(number("ORDER_RUNS_DAYS", 1_024)).unwrap_or(1_024),
        bounded_days: u32::try_from(number("ORDER_RUNS_BOUNDED_DAYS", 64)).unwrap_or(64).max(1),
        writes: number("ORDER_RUNS_WRITES", 4 << 20),
        depth: usize::try_from(number("ORDER_RUNS_DEPTH", 8)).unwrap_or(8).max(1),
        bundle: number("ORDER_RUNS_BUNDLE", 256).max(1),
        pages: number("ORDER_RUNS_PAGES", 256),
        page_rows: u32::try_from(number("ORDER_RUNS_PAGE_ROWS", 100)).unwrap_or(100),
    };
    let rounds = number("ORDER_RUNS_ROUNDS", 4);
    let shapes: Vec<Shape> = std::env::var("ORDER_RUNS_SHAPES")
        .unwrap_or_else(|_| "grow,bounded".to_owned())
        .split(',')
        .map(|name| Shape::named(name.trim()).unwrap_or_else(|| panic!("{name} is not a shape")))
        .collect();
    let sides: Vec<Side> = std::env::var("ORDER_RUNS_SIDES")
        .unwrap_or_else(|_| "tiered,lazy".to_owned())
        .split(',')
        .map(|name| Side::named(name.trim()).unwrap_or_else(|| panic!("{name} is not a side")))
        .collect();
    let label = std::env::var("ORDER_RUNS_LABEL").unwrap_or_else(|_| "europa".to_owned());
    let client_cpus: Vec<usize> = list("ORDER_RUNS_CLIENT_CPUS", "12,13,14");
    // the client's threads on their own cpus, pinned as each starts
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(client_cpus.len().max(1))
        .enable_all()
        .on_thread_start({
            let cpus = client_cpus.clone();
            move || pin(&cpus)
        })
        .build()?;
    let governor = std::fs::read_to_string("/sys/devices/system/cpu/cpu1/cpufreq/scaling_governor").unwrap_or_default();
    println!(
        "ORDER_RUNS_RUN {}",
        json!({
            "governor": governor.trim(),
            "client_cpus": client_cpus,
            "shards": run.shards,
            "exclude_cores": run.exclude_cores,
            "log": run.log,
            "sensors": run.sensors,
            "days": run.days,
            "bounded_days": run.bounded_days,
            "writes": run.writes,
        })
    );
    // each round every shape, its sides in turn, the first side moving on by one a round
    for round in 1..=rounds {
        for shape in &shapes {
            let mut order = sides.clone();
            let turn = usize::try_from(round - 1).unwrap_or(0) % order.len().max(1);
            order.rotate_left(turn);
            for side in order {
                runtime.block_on(one_run(&run, *shape, side, round, &label))?;
            }
        }
    }
    // every switch let go for whatever runs after
    faults::hold_lazy_merges(false);
    faults::set_absorb_ratio(None);
    Ok(())
}
