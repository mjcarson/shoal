//! The driver of M24's exit: the reference cell and a client's scan on one client
//! ([M24's exit](../../../docs/src/future-work/scans/m24-exit.md))
//!
//! ```sh
//! m24-exit load --addr 172.16.2.4:12600 --user exit --password-file pw --tagged-rows 2000000
//! m24-exit run --addr 172.16.2.4:12600 --user exit --password-file pw --way rows --out rows.json
//! m24-exit refused --addr 172.16.2.4:12600 --user reader --password-file pw
//! ```
//!
//! `run` drives the cell (a get or an insert of a kibibyte row, half each, one query a bundle) for
//! a warmup and three windows, and at the second mark asks a scan of the tagged table through the
//! same client, so the foreground shares the scan's connections and its link. Its capture is one
//! file of json: the windows, the scan's own figures and every second. `--alone` runs the scan
//! with no cell. `refused` proves a principal with `read` and no `scan` is refused a scan by name.

use clap::{Args, Parser, Subcommand};
use shoal::client::scans::{Scan, ScanBuilder};
use shoal::shared::auth::Credentials;
use shoal::shared::protocol::error::ErrorCode;
use shoal::{Errors, Shoal};
use shoal_spike_scan::exit::{
    process_cpu_ms, Capture, Marks, Op, ScanOutcome, Second, Series, Settings, SplitMix, Way, KEPT_TAG,
};
use shoal_spike_scan::{
    body, Cell, CellGet, ScanLabClient, Tagged, TaggedFilter, TaggedScan, TaggedTag,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

/// Whatever ends the driver, said as one line
type Failure = Box<dyn std::error::Error + Send + Sync>;

/// How long a refused bundle of a load is sent again for before the load gives up
const LOAD_PATIENCE: Duration = Duration::from_secs(120);

/// How long a load waits before it sends a refused bundle again
const LOAD_PAUSE: Duration = Duration::from_millis(50);

/// The driver of M24's exit
#[derive(Parser, Debug)]
#[command(name = "m24-exit", about = "The reference cell and a client's scan on one client")]
struct Cli {
    /// What to do
    #[command(subcommand)]
    command: Command,
}

/// What the driver does
#[derive(Subcommand, Debug)]
enum Command {
    /// Write the cell's rows and the tagged rows
    Load(LoadArgs),
    /// Run one arm and write its capture
    Run(RunArgs),
    /// Prove this principal is refused a scan by name
    Refused(Node),
}

/// The node an arm drives and who it drives it as
#[derive(Args, Debug, Clone)]
struct Node {
    /// The node's address
    #[arg(long)]
    addr: String,
    /// The principal to prove, when the node requires one
    #[arg(long)]
    user: Option<String>,
    /// A file holding the principal's password, never the password itself
    #[arg(long)]
    password_file: Option<PathBuf>,
}

/// The rows a node is loaded with
#[derive(Args, Debug, Clone)]
struct Rows {
    /// The cell's rows loaded before any arm, ids from zero
    #[arg(long, default_value_t = 100_000)]
    cell_rows: u64,
    /// The tagged rows, ids from zero
    #[arg(long, default_value_t = 2_000_000)]
    tagged_rows: u64,
    /// A row's body, in bytes
    #[arg(long, default_value_t = 1000)]
    width: usize,
    /// The seed the rows and the picks are made from
    #[arg(long, default_value_t = 24)]
    seed: u64,
}

/// What a load is run with
#[derive(Args, Debug)]
struct LoadArgs {
    /// The node
    #[command(flatten)]
    node: Node,
    /// The rows
    #[command(flatten)]
    rows: Rows,
    /// How many bundles are in flight
    #[arg(long, default_value_t = 8)]
    writers: u64,
    /// How many rows a bundle carries
    #[arg(long, default_value_t = 200)]
    bundle: u64,
}

/// What an arm is run with
#[derive(Args, Debug)]
struct RunArgs {
    /// The node
    #[command(flatten)]
    node: Node,
    /// The rows it was loaded with
    #[command(flatten)]
    rows: Rows,
    /// How the scan reads: cell (no scan), rows, partitions, filtered or projected
    #[arg(long)]
    way: Way,
    /// Run the scan with no cell beside it
    #[arg(long)]
    alone: bool,
    /// Say in the capture that the scanned rows were resident
    #[arg(long)]
    resident: bool,
    /// The arm's label
    #[arg(long)]
    label: String,
    /// Where the capture is written
    #[arg(long)]
    out: PathBuf,
    /// Which arm of its node this is, so its inserts take ids no arm before it took
    #[arg(long, default_value_t = 0)]
    arm_index: u64,
    /// How many of the cell's operations are in flight
    #[arg(long, default_value_t = 16)]
    depth: usize,
    /// The seconds before the first window
    #[arg(long, default_value_t = 100)]
    warmup: u64,
    /// The seconds of the window before the scan
    #[arg(long, default_value_t = 60)]
    before: u64,
    /// The seconds a control's middle window lasts, and the longest a scan is waited for
    #[arg(long, default_value_t = 100)]
    during: u64,
    /// The seconds of the window after the scan
    #[arg(long, default_value_t = 30)]
    after: u64,
    /// The scan's streams a shard, the client's default when not named
    #[arg(long)]
    streams: Option<usize>,
    /// When the arm starts, in seconds since the epoch, once connected: so an arm on another host
    /// starts with it ([F147](../../../docs/src/features/scan-link-pace.md)'s other client)
    #[arg(long)]
    start_at: Option<u64>,
    /// Scan the table whole again and again until this many seconds have passed, so a scan that
    /// sends little still has seconds of the cell beside it (F147's sweep)
    #[arg(long)]
    repeat_for: Option<u64>,
    /// The rows a page may hand out, the client's default when not named (item 391's diagnostic)
    #[arg(long)]
    page_rows: Option<u32>,
    /// The bytes a page's answer may reach, the client's default when not named
    #[arg(long)]
    page_bytes: Option<u32>,
    /// Ask each stream's next page as its last page's head arrives, before its rows (X39)
    #[arg(long)]
    ahead: bool,
}

/// What an arm asks of its scan's pages: its streams a shard and its pages' bounds, each the
/// client's default when not named
#[derive(Clone, Copy, Debug, Default)]
struct Shape {
    /// The scan's streams a shard
    streams: Option<usize>,
    /// The rows a page may hand out
    page_rows: Option<u32>,
    /// The bytes a page's answer may reach
    page_bytes: Option<u32>,
    /// Whether each stream asks its next page ahead of its page's rows (X39)
    ahead: bool,
}

impl Shape {
    /// A scan's builder asked for this shape
    ///
    /// # Arguments
    ///
    /// * `builder` - The scan's builder
    fn on<'a, T>(self, mut builder: ScanBuilder<'a, ScanLabClient, T>) -> ScanBuilder<'a, ScanLabClient, T> {
        // its streams a shard, when named
        if let Some(streams) = self.streams {
            builder = builder.streams_per_shard(streams);
        }
        // its pages' bounds, zero for a page's default
        if self.page_rows.is_some() || self.page_bytes.is_some() {
            builder = builder.page(self.page_rows.unwrap_or(0), self.page_bytes.unwrap_or(0), 0);
        }
        // and its next pages asked ahead of a page's rows, when asked
        builder.ahead(self.ahead)
    }
}

/// The milliseconds since the epoch, or zero before it
fn unix_ms() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

/// Connect to a node, as a principal when one is named
///
/// # Arguments
///
/// * `node` - The node and who to be
async fn connect(node: &Node) -> Result<Shoal<ScanLabClient>, Failure> {
    match (&node.user, &node.password_file) {
        // a principal proves itself with the password its file holds
        (Some(user), Some(file)) => {
            let password = std::fs::read_to_string(file)?;
            let credentials = Credentials::scram(user.as_str(), password.trim_end());
            Ok(Shoal::with_credentials(node.addr.as_str(), credentials).await?)
        }
        // nobody named is a node that asks for nobody
        (None, None) => Ok(Shoal::new(node.addr.as_str()).await?),
        _ => Err("name both --user and --password-file, or neither".into()),
    }
}

/// Send some rows as one bundle until every one is written
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - Makes the bundle again, since a refused bundle is sent whole again
async fn write_bundle<R, F>(client: &Shoal<ScanLabClient>, rows: F) -> Result<(), Failure>
where
    R: Into<<ScanLabClient as shoal::shared::traits::QuerySupport>::QueryKinds>,
    F: Fn() -> Vec<R>,
{
    let began = Instant::now();
    loop {
        // the whole bundle, written again from its rows: an insert of the same row is the same row
        let mut bundle = client.query();
        for row in rows() {
            bundle = bundle.add(row);
        }
        // every answer read, the first refusal kept
        let mut refusal = None;
        match client.send(bundle).await {
            Ok(mut answers) => loop {
                match answers.next().await {
                    Ok(Some(answer)) => {
                        if let Some(error) = answer.error() {
                            refusal.get_or_insert(format!("{}: {}", error.code, error.msg));
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        refusal.get_or_insert(error.to_string());
                        break;
                    }
                }
            },
            Err(error) => refusal = Some(error.to_string()),
        }
        // written whole, or sent again until the load's patience is spent
        let Some(refusal) = refusal else {
            return Ok(());
        };
        if began.elapsed() > LOAD_PATIENCE {
            return Err(format!("a bundle was refused for {LOAD_PATIENCE:?}: {refusal}").into());
        }
        tokio::time::sleep(LOAD_PAUSE).await;
    }
}

/// Write a table's rows, some bundles in flight
///
/// # Arguments
///
/// * `client` - The client
/// * `count` - How many rows, ids from zero
/// * `args` - The load's settings
/// * `row` - Makes the row of an id
async fn load_table<R>(
    client: &Arc<Shoal<ScanLabClient>>,
    count: u64,
    args: &LoadArgs,
    row: fn(u64, u64, usize) -> R,
) -> Result<(), Failure>
where
    R: Into<<ScanLabClient as shoal::shared::traits::QuerySupport>::QueryKinds> + Send + 'static,
{
    // each writer takes the next bundle of ids until none is left
    let next = Arc::new(AtomicU64::new(0));
    let (bundle, seed, width) = (args.bundle.max(1), args.rows.seed, args.rows.width);
    let mut writers = Vec::new();
    for _ in 0..args.writers.max(1) {
        let (client, next) = (Arc::clone(client), Arc::clone(&next));
        writers.push(tokio::spawn(async move {
            loop {
                let from = next.fetch_add(bundle, Ordering::Relaxed);
                if from >= count {
                    return Ok::<(), Failure>(());
                }
                let to = (from + bundle).min(count);
                write_bundle(&client, || (from..to).map(|id| row(seed, id, width)).collect()).await?;
            }
        }));
    }
    // the first writer that failed fails the load
    for writer in writers {
        writer.await??;
    }
    Ok(())
}

/// The cell's row of an id
///
/// # Arguments
///
/// * `seed` - The seed its bytes are made from
/// * `id` - The row's id
/// * `width` - How many bytes its body is
fn cell_row(seed: u64, id: u64, width: usize) -> Cell {
    Cell { id, body: body(seed, id, width) }
}

/// Write the cell's rows and the tagged rows
///
/// # Arguments
///
/// * `args` - The load's settings
async fn load(args: &LoadArgs) -> Result<(), Failure> {
    let client = Arc::new(connect(&args.node).await?);
    // the cell's rows, then the rows a scan reads
    let began = Instant::now();
    load_table(&client, args.rows.cell_rows, args, cell_row).await?;
    let cell_secs = began.elapsed().as_secs_f64();
    let began = Instant::now();
    load_table(&client, args.rows.tagged_rows, args, Tagged::of).await?;
    let tagged_secs = began.elapsed().as_secs_f64();
    // one line of json, for the run's log
    let line = serde_json::json!({
        "loaded": { "cell_rows": args.rows.cell_rows, "tagged_rows": args.rows.tagged_rows },
        "cell_secs": cell_secs,
        "tagged_secs": tagged_secs,
    });
    println!("{line}");
    Ok(())
}

/// What the cell's workers share
struct CellState {
    /// The rows loaded before any arm
    preloaded: u64,
    /// The first id this arm inserts
    base: u64,
    /// How many rows this arm's inserts have been answered for, in order of their ids at worst
    /// a depth behind
    inserted: AtomicU64,
    /// The next id an insert takes, past the base
    next: AtomicU64,
    /// The seed the rows are made from
    seed: u64,
    /// A row's body, in bytes
    width: usize,
    /// Set to end the workers
    stop: AtomicBool,
}

impl CellState {
    /// Pick the id a get reads: any preloaded row, or a row this arm inserted a while ago
    ///
    /// # Arguments
    ///
    /// * `rng` - The worker's stream
    /// * `depth` - How many operations are in flight, so no insert still in flight is read
    fn pick(&self, rng: &mut SplitMix, depth: u64) -> u64 {
        // every row there for certain: the preloaded ones and this arm's inserts well behind
        let settled = self.inserted.load(Ordering::Relaxed).saturating_sub(2 * depth);
        let at = rng.below(self.preloaded + settled);
        if at < self.preloaded {
            at
        } else {
            self.base + (at - self.preloaded)
        }
    }
}

/// One worker of the cell: a get or an insert, half each, until told to stop
///
/// # Arguments
///
/// * `client` - The client every worker and the scan share
/// * `state` - What the workers share
/// * `ops` - Where each operation is reported
/// * `rng` - This worker's stream
/// * `depth` - How many workers there are
/// * `start` - The arm's start
async fn worker(
    client: Arc<Shoal<ScanLabClient>>,
    state: Arc<CellState>,
    ops: mpsc::UnboundedSender<Op>,
    mut rng: SplitMix,
    depth: u64,
    start: Instant,
) {
    while !state.stop.load(Ordering::Relaxed) {
        // half gets, half inserts, by this worker's stream; nothing to read means an insert
        let read = rng.next() & 1 == 0 && state.preloaded + state.inserted.load(Ordering::Relaxed) > 0;
        let began = Instant::now();
        let ok = if read {
            // a get of one row by its key
            let id = state.pick(&mut rng, depth);
            match client.send_one(CellGet::new(vec![id])).await {
                Ok(answer) => answer.error().is_none(),
                Err(_) => false,
            }
        } else {
            // an insert of a row no arm has written
            let id = state.base + state.next.fetch_add(1, Ordering::Relaxed);
            let answered = client.send_one(cell_row(state.seed, id, state.width)).await;
            let ok = matches!(&answered, Ok(answer) if answer.error().is_none());
            if ok {
                state.inserted.fetch_add(1, Ordering::Relaxed);
            }
            ok
        };
        // report it by when it was answered; a closed channel is the arm ending
        let op = Op {
            read,
            done_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            latency_us: u64::try_from(began.elapsed().as_micros()).unwrap_or(u64::MAX),
            ok,
        };
        if ops.send(op).is_err() {
            return;
        }
    }
}

/// What a running scan has handed out so far, read each second
#[derive(Default)]
struct Progress {
    /// The rows handed out
    rows: AtomicU64,
    /// The bytes of the pages' bodies
    bytes: AtomicU64,
    /// The pages answered
    pages: AtomicU64,
}

/// Read a scan to its end, or until it is told to stop
///
/// # Arguments
///
/// * `scan` - The scan, begun
/// * `id_of` - The id of a row it hands out
/// * `progress` - Where its rows, bytes and pages are counted as they come
/// * `stop` - Set to end it early
async fn drive<T>(
    mut scan: Scan<'_, ScanLabClient, T>,
    id_of: fn(&T) -> u64,
    progress: &Progress,
    stop: &AtomicBool,
) -> ScanOutcome {
    let (began, cpu_began) = (Instant::now(), process_cpu_ms());
    let mut outcome = ScanOutcome::default();
    // a page at a time, every row counted and its id summed
    while !stop.load(Ordering::Relaxed) {
        match scan.next_page().await {
            Some(Ok(page)) => {
                if outcome.pages == 0 {
                    outcome.first_page_ms = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX);
                }
                outcome.pages += 1;
                outcome.rows += page.len() as u64;
                outcome.id_sum = page.iter().fold(outcome.id_sum, |sum, row| sum.wrapping_add(id_of(row)));
                // what the second's sampler reads
                let stats = scan.stats();
                progress.rows.store(outcome.rows, Ordering::Relaxed);
                progress.bytes.store(stats.bytes, Ordering::Relaxed);
                progress.pages.store(stats.pages, Ordering::Relaxed);
            }
            Some(Err(error)) => {
                outcome.error = Some(error.to_string());
                break;
            }
            None => {
                outcome.finished = scan.is_done();
                break;
            }
        }
    }
    // the driver's own figures of it
    let stats = scan.stats();
    outcome.millis = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX);
    outcome.cpu_ms = process_cpu_ms().saturating_sub(cpu_began);
    outcome.bytes = stats.bytes;
    outcome.rows_read = stats.rows_read;
    outcome.asked_again = stats.asked_again;
    outcome.hosted_elsewhere = stats.hosted_elsewhere;
    outcome.cut = stats.cut;
    outcome.streams = stats.streams;
    outcome.longest_frame = stats.longest_frame;
    outcome.asked_ahead = stats.asked_ahead;
    outcome.ahead_given_up = stats.ahead_given_up;
    outcome
}

/// Ask the arm's scan and read it to its end
///
/// # Arguments
///
/// * `client` - The client the cell shares
/// * `way` - How the scan reads
/// * `shape` - Its streams a shard and its pages' bounds, when named
/// * `progress` - Where its rows, bytes and pages are counted
/// * `stop` - Set to end it early
async fn scan(
    client: &Shoal<ScanLabClient>,
    way: Way,
    shape: Shape,
    progress: &Progress,
    stop: &AtomicBool,
) -> ScanOutcome {
    // a scan that could not begin is an outcome too
    let failed = |error: Errors| ScanOutcome {
        error: Some(error.to_string()),
        ..ScanOutcome::default()
    };
    match way {
        // a control scans nothing
        Way::Cell => ScanOutcome::default(),
        // every row, in rows or in partitions
        Way::Rows | Way::Partitions => {
            let what = if way == Way::Partitions { TaggedScan::new().partitions() } else { TaggedScan::new() };
            match shape.on(client.scan(what)).start().await {
                Ok(scan) => drive(scan, |row: &Tagged| row.id, progress, stop).await,
                Err(error) => failed(error),
            }
        }
        // the rows of one tag
        Way::Filtered => {
            let filter = TaggedFilter {
                tag: Some(vec![KEPT_TAG]),
                ..Default::default()
            };
            match shape.on(client.scan(TaggedScan::new().filters(filter))).start().await {
                Ok(scan) => drive(scan, |row: &Tagged| row.id, progress, stop).await,
                Err(error) => failed(error),
            }
        }
        // every row as its id and tag
        Way::Projected => {
            match shape.on(client.scan(TaggedScan::new().projection::<TaggedTag>())).start().await {
                Ok(scan) => drive(scan, |row: &TaggedTag| row.id, progress, stop).await,
                Err(error) => failed(error),
            }
        }
    }
}

/// What the scan and the process had done at the end of each second
#[derive(Clone, Copy, Default)]
struct Sample {
    /// The rows the scan had handed out
    rows: u64,
    /// The bytes of its pages' bodies
    bytes: u64,
    /// The pages it had been answered
    pages: u64,
    /// The process's cpu, in milliseconds
    cpu_ms: u64,
}

/// Sample the scan's progress and the process's cpu at the end of every second
///
/// # Arguments
///
/// * `progress` - The scan's counts
/// * `stop` - Set to end the sampling
/// * `start` - The arm's start
async fn sample(progress: Arc<Progress>, stop: Arc<AtomicBool>, start: Instant) -> Vec<Sample> {
    let mut samples = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        // wake at the end of the next whole second from the arm's start
        let due = start + Duration::from_secs(samples.len() as u64 + 1);
        tokio::time::sleep_until(due.into()).await;
        samples.push(Sample {
            rows: progress.rows.load(Ordering::Relaxed),
            bytes: progress.bytes.load(Ordering::Relaxed),
            pages: progress.pages.load(Ordering::Relaxed),
            cpu_ms: process_cpu_ms(),
        });
    }
    samples
}

/// Fill each second's scan and cpu figures from the samples taken at its end
///
/// # Arguments
///
/// * `seconds` - The cell's seconds, lengthened to the samples'
/// * `samples` - What the scan and the process had done at the end of each second
/// * `cpu_at_start` - The process's cpu when the arm began
fn fill(seconds: &mut Vec<Second>, samples: &[Sample], cpu_at_start: u64) {
    let mut last = Sample {
        cpu_ms: cpu_at_start,
        ..Sample::default()
    };
    for (at, sample) in samples.iter().enumerate() {
        // a second no operation was answered in is still a second of the scan
        if seconds.len() <= at {
            seconds.push(Second {
                at: at as u64,
                ..Second::default()
            });
        }
        let second = &mut seconds[at];
        second.scan_rows = sample.rows.saturating_sub(last.rows);
        second.scan_bytes = sample.bytes.saturating_sub(last.bytes);
        second.scan_pages = sample.pages.saturating_sub(last.pages);
        second.cpu_ms = sample.cpu_ms.saturating_sub(last.cpu_ms);
        last = *sample;
    }
}

/// Run one arm and write its capture
///
/// # Arguments
///
/// * `args` - The arm's settings
async fn run(args: &RunArgs) -> Result<(), Failure> {
    let client = Arc::new(connect(&args.node).await?);
    // an arm told when to start waits for it once connected, so arms on two hosts start together
    if let Some(at) = args.start_at {
        let wait = at.saturating_mul(1000).saturating_sub(unix_ms());
        tokio::time::sleep(Duration::from_millis(wait)).await;
    }
    let (start, started_unix_ms, cpu_at_start) = (Instant::now(), unix_ms(), process_cpu_ms());
    // the cell's workers, unless the scan runs alone
    let state = Arc::new(CellState {
        preloaded: args.rows.cell_rows,
        // every arm of a node inserts in a range of its own, far past the preloaded rows
        base: (args.arm_index + 1) << 32,
        inserted: AtomicU64::new(0),
        next: AtomicU64::new(0),
        seed: args.rows.seed,
        width: args.rows.width,
        stop: AtomicBool::new(false),
    });
    let (ops_tx, mut ops_rx) = mpsc::unbounded_channel();
    let mut workers = Vec::new();
    if !args.alone {
        for n in 0..args.depth {
            let rng = SplitMix::new(args.rows.seed ^ (args.arm_index << 16) ^ n as u64);
            let (client, state, ops) = (Arc::clone(&client), Arc::clone(&state), ops_tx.clone());
            workers.push(tokio::spawn(worker(client, state, ops, rng, args.depth as u64, start)));
        }
    }
    drop(ops_tx);
    // every operation kept by the second it was answered in
    let collector = tokio::spawn(async move {
        let mut series = Series::default();
        while let Some(op) = ops_rx.recv().await {
            series.record(op);
        }
        series
    });
    // the scan's progress and the process's cpu, a sample a second
    let (progress, sampling) = (Arc::new(Progress::default()), Arc::new(AtomicBool::new(false)));
    let sampler = tokio::spawn(sample(Arc::clone(&progress), Arc::clone(&sampling), start));
    // the warmup and the window before, which a scan alone has none of
    let lead = if args.alone { 0 } else { args.warmup + args.before };
    tokio::time::sleep_until((start + Duration::from_secs(lead)).into()).await;
    let cpu_before = process_cpu_ms();
    // the middle window: the scan to its end or its bound, or a control's fixed seconds
    let scan_stop = Arc::new(AtomicBool::new(false));
    let shape = Shape { streams: args.streams, page_rows: args.page_rows, page_bytes: args.page_bytes, ahead: args.ahead };
    let outcome = if args.way.scans() {
        let bound = Duration::from_secs((args.during.max(1) * 10).max(args.repeat_for.unwrap_or(0) * 2));
        // one pass, or passes until the repeat's seconds are up, each whole and folded into one
        let scanning = async {
            let began = Instant::now();
            let mut outcome = ScanOutcome::default();
            loop {
                outcome.absorb(&scan(&client, args.way, shape, &progress, &scan_stop).await);
                let more = args.repeat_for.is_some_and(|secs| began.elapsed() < Duration::from_secs(secs));
                if !more || outcome.error.is_some() || scan_stop.load(Ordering::Relaxed) {
                    break outcome;
                }
            }
        };
        tokio::pin!(scanning);
        let mut outcome = tokio::select! {
            outcome = &mut scanning => outcome,
            () = tokio::time::sleep(bound) => {
                // a scan past ten times its window is cut, and said to be
                scan_stop.store(true, Ordering::Relaxed);
                let mut outcome = scanning.await;
                outcome.error.get_or_insert(format!("cut after {bound:?}"));
                outcome
            }
        };
        // every pass hands out every row once
        let (rows, sum) = args.way.expects(args.rows.tagged_rows);
        let passes = outcome.passes.max(1);
        (outcome.rows_expected, outcome.id_sum_expected) = (rows * passes, sum.wrapping_mul(passes));
        Some(outcome)
    } else {
        tokio::time::sleep(Duration::from_secs(args.during)).await;
        None
    };
    let scan_end = start.elapsed().as_secs();
    let cpu_during = process_cpu_ms();
    // the window after, then every worker stops
    if !args.alone {
        tokio::time::sleep(Duration::from_secs(args.after)).await;
    }
    let end = start.elapsed().as_secs();
    let cpu_after = process_cpu_ms();
    state.stop.store(true, Ordering::Relaxed);
    sampling.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.await?;
    }
    let series = collector.await?;
    let samples = sampler.await?;
    // the windows, cut at the marks
    let marks = Marks {
        before: if args.alone { 0 } else { args.warmup },
        scan: lead,
        after: scan_end,
        end,
    };
    let mut seconds = series.seconds();
    fill(&mut seconds, &samples, cpu_at_start);
    let capture = Capture {
        label: args.label.clone(),
        way: args.way.to_string(),
        alone: args.alone,
        resident: args.resident,
        addr: args.node.addr.clone(),
        started_unix_ms,
        settings: Settings {
            depth: if args.alone { 0 } else { args.depth },
            warmup: args.warmup,
            before: args.before,
            during: args.during,
            after: args.after,
            cell_rows: args.rows.cell_rows,
            tagged_rows: args.rows.tagged_rows,
            width: args.rows.width,
            seed: args.rows.seed,
            streams: args.streams,
            ahead: args.ahead,
        },
        marks,
        before: series.window(marks.before, marks.scan),
        during: series.window(marks.scan, marks.after),
        after: series.window(marks.after, marks.end),
        cpu_ms: [
            cpu_before.saturating_sub(cpu_at_start),
            cpu_during.saturating_sub(cpu_before),
            cpu_after.saturating_sub(cpu_during),
        ],
        scan: outcome,
        seconds,
    };
    // the capture whole, then one line for the run's log
    std::fs::write(&args.out, serde_json::to_vec(&capture)?)?;
    let whole = capture.scan.as_ref().map(ScanOutcome::whole);
    let line = serde_json::json!({
        "label": capture.label,
        "ops_per_sec": [capture.before.ops_per_sec, capture.during.ops_per_sec, capture.after.ops_per_sec],
        "read_p99_us": [capture.before.read.p99_us, capture.during.read.p99_us, capture.after.read.p99_us],
        "insert_p99_us": [capture.before.insert.p99_us, capture.during.insert.p99_us, capture.after.insert.p99_us],
        "failed": [capture.before.failed, capture.during.failed, capture.after.failed],
        "scan_ms": capture.scan.as_ref().map(|scan| scan.millis),
        "scan_rows": capture.scan.as_ref().map(|scan| scan.rows),
        "scan_whole": whole,
        "scan_error": capture.scan.as_ref().and_then(|scan| scan.error.clone()),
    });
    println!("{line}");
    // a scan that did not hand out every row once fails the arm, its capture kept
    if whole == Some(false) {
        return Err(format!("{}: the scan did not hand out every row once", args.label).into());
    }
    Ok(())
}

/// Prove this principal reads a row by its key and is refused a scan by name
///
/// # Arguments
///
/// * `node` - The node and the principal
async fn refused(node: &Node) -> Result<(), Failure> {
    let client = connect(node).await?;
    // a get by key is answered: the principal reads
    let got = client.send_one(CellGet::new(vec![0])).await?;
    if let Some(error) = got.error() {
        return Err(format!("the principal's get was refused: {}: {}", error.code, error.msg).into());
    }
    // and a scan of the same schema is refused `Unauthorized`, naming the privilege
    let mut scan = client.scan(TaggedScan::new()).start().await?;
    match scan.next().await {
        Some(Err(Errors::Server { code, msg, .. })) if code == ErrorCode::Unauthorized && msg.contains("scan") => {
            println!("{}", serde_json::json!({ "refused": msg }));
            Ok(())
        }
        Some(Err(other)) => Err(format!("the scan failed another way: {other}").into()),
        Some(Ok(_)) => Err("a principal without `scan` was handed a row".into()),
        None => Err("a principal without `scan` was answered an empty scan".into()),
    }
}

/// Run the driver
#[tokio::main]
async fn main() -> Result<(), Failure> {
    let cli = Cli::parse();
    match &cli.command {
        Command::Load(args) => load(args).await,
        Command::Run(args) => run(args).await,
        Command::Refused(node) => refused(node).await,
    }
}
