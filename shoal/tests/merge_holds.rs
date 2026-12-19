//! What a segment's merge holds its shard's thread for, every poll of every compaction job timed by its own cpu,
//! beside inserts of new partitions on a cluster of one
//! ([O192](../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
//!
//! Its own binary, since it arms process-wide switches (`faults::time_merge_polls`), and its tests take a turn.
//!
//! `what_a_merge_holds` is a timing, printed and judged by nobody, run on its own in release, X21's writes leg in
//! the product's own tree: a node of a cluster of one in this process, every insert a new partition through a
//! tablet group's apply and every merge a segment's, `depth` inserts in flight through a warmup and a measured
//! window, one JSON line a run. Its binary picks its allocator at its first allocation, the system's or mimalloc,
//! as a deployed node runs it:
//!
//! `SHOAL_MERGE_HOLD_DIR=/optane/o192 SHOAL_MERGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=100 MIMALLOC_GENERIC_COLLECT=1000000 cargo test --release -p shoal --test merge_holds -- --ignored --nocapture what_a_merge_holds`
//!
//! Name both `MIMALLOC_*` settings, as every unit `shoaladm` renders does: without `MIMALLOC_GENERIC_COLLECT`
//! each shard walks its whole heap every 10,000 slow allocations
//! ([O194](../../docs/src/appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)),
//! about a millisecond inside whatever poll allocates, which no deployed node does; O192's and most of O214's runs
//! were so.
//!
//! Its runs are named by the environment: `MERGE_HOLD_SHARDS` (`4`), `MERGE_HOLD_EXCLUDE_CORES` (the physical
//! cores no shard takes, `12,13,14,15`), `MERGE_HOLD_CLIENT_CPUS` (the cpus the client's threads run on,
//! `12,13,14,15`), `MERGE_HOLD_DEPTHS` (`32,256`), `MERGE_HOLD_ROUNDS` (`8`), `MERGE_HOLD_SIDES` (the sides each
//! round runs, `on`, the tree as it is, `held`, its merges' steps held as before O192, `on100`, its merge queue at
//! the scan queue's 100 µs goal, and `mapheld`, its map's commit as before O214), `MERGE_HOLD_WARMUP` and `MERGE_HOLD_SECS` (`10` and `30`), `MERGE_HOLD_MEMORY` (`6GiB`),
//! `MERGE_HOLD_SEGMENT` (the WAL segment in bytes, the product's unless set), `MERGE_HOLD_ROW` (a row's body in
//! bytes, `1000`) and `MERGE_HOLD_LABEL` (the host, `europa`). A round runs its sides in turn, the first side
//! moving on by one a round.
//!
//! Since [O195](../../docs/src/appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)
//! a run's line also carries its window on the monotonic clock (`window_mono_ns`), which a trace of the process's
//! `madvise` is cut to, the process's resident set at the window's start, end and peak (read each second), and its
//! minor faults a second and cpu an insert across the window, and what the node evicted across it; the run's line
//! names every `MIMALLOC_*` setting it was started with. `MERGE_HOLD_NODE_MEMORY` (unset, none) is a node memory
//! its resident set is judged against (`faults::override_node_memory`), which a cluster of one in a test has none of.
//! O195 runs it one run a process, each with the allocator's settings of a side.
//!
//! Since [O214](../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)
//! every step of a merge marks the clock while its polls are timed, so each phase's figures carry its polls past 1 ms
//! whose longest item, the wall between two steps less the poll's time off its cpu, passed the merge queue's goal
//! (`past_1ms_long_item`), a poll one item held on its thread's own clock rather than one whose items were each
//! short, and its longest item (`longest_item_ns`). O214's runs found every poll past 1 ms of every phase so, none a
//! step run on past a late timer as
//! [O215](../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)
//! first read them, and most of them O194's collection: at the node's ceiling a phase's polls past 1 ms
//! fell by nine in ten and more. Each long poll names the two steps its longest item ran between (`long_items`). A fourth side, `mapheld`, holds the archive map's commit to its form
//! before O214 (`faults::hold_map_commit_steps`): a flush's entries taken out of the delta in one loop, and every
//! run's footer written whole and read back. Each line's `long_items` names, by phase, the two steps each long-item
//! poll's longest item ran between (`file:line`, or the poll's own start or end), how many and the longest, since every
//! step keeps its call site (`faults::merge_long_items`), and what the kernel says their threads used across them:
//! user and system time and minor faults (`user_us`, `system_us`, `minor_faults`), as each phase's long polls carry
//! their minor faults (`long_minor_faults`). Every await of a map's commit is marked too, so a settle poll names the
//! stretch between two of them; O214's last settle polls were so found to be the allocator's, its purge's returns
//! (O195) and its first touches of fresh pages, wherever an allocation or a free landed, the commit's own work stepped.
//!
//! Since [O215](../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)
//! each line also carries every poll past 1 ms of its own cpu whole (`long_polls_each`, at most 4,096 a window, the
//! rest counted in `long_polls_dropped`): its end on the monotonic clock, read a few microseconds after its timed
//! interval closed, its thread's id, its phases, its cpu, wall and longest item with the steps that item ran between,
//! and what the kernel says its thread used across it. A trace of the shards' cpus (`o215-polls.bt`) is joined to
//! each by its thread and its end.
//!
//! Since [O218](../../docs/src/appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)
//! each line also carries what the host's memory did around it: `/proc/vmstat`'s compaction, huge-page fault, direct
//! reclaim and swap counters, moved across the run's start and warmup (`vmstat_warmup`) and across its window
//! (`vmstat_window`); the host's free blocks of 2 MiB, those a huge page's fault takes without compacting, at the
//! run's start, its window's start and its end (`free_2mib_blocks`, `/proc/buddyinfo`'s every zone); the
//! process's anonymous memory in huge pages at its window's start and end (`anon_huge_mib_start`,
//! `anon_huge_mib_end`); and the host's THP settings (`thp_enabled`, `thp_defrag`). The counters are the host's
//! whole, so they hold whatever else it runs. O218 runs it a process a side, with and without huge pages and with
//! `defrag` at `defer`.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use serde_json::{json, Value};
use shoal::server::conf::Conf;
use shoal::server::faults::{self, MergePolls};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

mod utils;

use utils::TestError;

/// The allocator every allocation of this binary goes to, chosen once, at its first allocation
struct Chosen;

/// Which allocator was chosen: none yet, the system's, or mimalloc
static CHOICE: AtomicU8 = AtomicU8::new(0);

/// The choice standing for the system's allocator
const SYSTEM: u8 = 1;

/// The choice standing for mimalloc
const MIMALLOC: u8 = 2;

/// The allocator this binary's allocations go to, read from `SHOAL_MERGE_HOLD_ALLOCATOR` at the first of them
/// and the same for every one after it
fn choice() -> u8 {
    // chosen already: one load
    let chosen = CHOICE.load(Ordering::Relaxed);
    if chosen != 0 {
        return chosen;
    }
    // SAFETY: the name is a nul-terminated literal, and getenv reads the environment, allocating
    // nothing, so it may be called from inside an allocation
    let named = unsafe { libc::getenv(c"SHOAL_MERGE_HOLD_ALLOCATOR".as_ptr()) };
    // SAFETY: a pointer getenv did not return null for is a nul-terminated string it holds
    let picked = if !named.is_null() && unsafe { std::ffi::CStr::from_ptr(named) }.to_bytes() == b"mimalloc" {
        MIMALLOC
    } else {
        SYSTEM
    };
    // the first thread to choose decides for every other, which would choose the same
    match CHOICE.compare_exchange(0, picked, Ordering::Relaxed, Ordering::Relaxed) {
        Ok(_) => picked,
        Err(chosen) => chosen,
    }
}

// SAFETY: every call goes to one allocator, the one chosen at the first, so a block is always
// freed or grown by the allocator that made it
unsafe impl GlobalAlloc for Chosen {
    /// A block from the chosen allocator
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract is passed on whole
        unsafe {
            match choice() {
                MIMALLOC => mimalloc::MiMalloc.alloc(layout),
                _ => System.alloc(layout),
            }
        }
    }

    /// A zeroed block from the chosen allocator
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract is passed on whole
        unsafe {
            match choice() {
                MIMALLOC => mimalloc::MiMalloc.alloc_zeroed(layout),
                _ => System.alloc_zeroed(layout),
            }
        }
    }

    /// A block given back to the allocator that made it
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract is passed on whole, and the block was made by this choice
        unsafe {
            match choice() {
                MIMALLOC => mimalloc::MiMalloc.dealloc(ptr, layout),
                _ => System.dealloc(ptr, layout),
            }
        }
    }

    /// A block grown or shrunk by the allocator that made it
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller's contract is passed on whole, and the block was made by this choice
        unsafe {
            match choice() {
                MIMALLOC => mimalloc::MiMalloc.realloc(ptr, layout, new_size),
                _ => System.realloc(ptr, layout, new_size),
            }
        }
    }
}

/// Every allocation of this binary, the node's and the client's alike
#[global_allocator]
static GLOBAL: Chosen = Chosen;

/// A reading: a row of about a kibibyte, a partition of its own, as X21's placed table and the cell's are
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "MergeDb")]
pub struct Reading {
    /// The reading's id, which it is partitioned by
    #[shoal(partition)]
    pub id: u64,
    /// Its bytes, so a row has the reference cell's width
    pub body: String,
}

/// A schema of one unsorted table
#[db]
pub struct MergeDb {
    /// The readings
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
}

/// The client this database is spoken to with
type Client = shoal::client::Shoal<MergeDbClient>;

/// The turn every test here takes, since each arms switches every shard of the process reads
static TURN: Mutex<()> = Mutex::new(());

/// The peer port of this binary's first cluster, every later one two up, all under the ephemeral range
const PORT_BASE: u16 = 24_640;

/// How many clusters this process has started, which places each one's ports
static STARTED: AtomicU64 = AtomicU64::new(0);

/// A reading of an id
///
/// # Arguments
///
/// * `id` - Its id
/// * `width` - Its body's bytes
fn reading(id: u64, width: usize) -> Reading {
    // the id first, so no two bodies are alike
    let mut body = format!("{id:020}:");
    body.extend(std::iter::repeat_n('r', width.saturating_sub(body.len())));
    Reading { id, body }
}

/// A conf for a cluster of one in this process
///
/// # Arguments
///
/// * `temp_dir` - Its storage
/// * `shards` - Its shards
/// * `exclude_cores` - The physical cores no shard takes
/// * `memory` - Its memory in bytes
/// * `segment` - Its WAL segment in bytes, the product's where none
fn conf(temp_dir: &tempfile::TempDir, shards: usize, exclude_cores: &[usize], memory: usize, segment: Option<u64>) -> Conf {
    use shoal::server::conf::Cluster as ClusterConf;
    // the test's storage, its shards and its memory
    let mut conf = utils::build_config(temp_dir);
    conf.resources.cores = Some(shards);
    conf.resources.memory = memory;
    conf.resources.exclude_cores = exclude_cores.to_vec();
    // the product's archive map rather than the tests' small one, so a merge repoints as a node's does
    conf.storage.default.filesystem.map = shoal::storage::fs::conf::ArchiveMapConf::default();
    conf.tracing.level = shoal::server::conf::TraceLevel::Warn;
    // a cluster of one on ports of its own, every copy its own
    #[allow(clippy::cast_possible_truncation)]
    let port = PORT_BASE + 2 * STARTED.fetch_add(1, Ordering::Relaxed) as u16;
    let mut cluster = ClusterConf::default()
        .bootstrap(true)
        .replication_factor(1)
        .port(port)
        .control_port(port + 1);
    if let Some(segment) = segment {
        cluster.replication.segment_bytes = Some(segment);
    }
    conf.cluster(cluster)
}

/// Apply an admin request until it is applied
///
/// # Arguments
///
/// * `pool` - The node
/// * `kind` - The request
fn admin(pool: &ShoalPool<MergeDb>, kind: shoal::server::AdminKind) {
    use shoal::shared::protocol::admin::AdminOutcome;
    let op = shoal::uuid::Uuid::new_v4();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // at the topology's version as it stands, tried again as it moves
        let version = pool.topology().expect("a topology").version;
        let response = pool
            .admin(shoal::server::AdminRequest { op, expected_version: version, kind: kind.clone() })
            .expect("an admin answer");
        match response.outcome {
            Ok(AdminOutcome::Applied { .. } | AdminOutcome::Repeated { .. }) => return,
            other => {
                assert!(Instant::now() < deadline, "{kind:?} was never applied: {other:?}");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// Start a cluster of one, place its tablets over itself, activate the newest wire as a bootstrap does, and wait
/// for it to take writes
///
/// # Arguments
///
/// * `conf` - Its conf
async fn start(conf: Conf) -> Result<(Client, ShoalPool<MergeDb>), TestError> {
    use shoal::server::AdminKind;
    use shoal::shared::protocol::PROTOCOL_VERSION;
    let (client, pool) = utils::start_with_conf::<MergeDb>(conf).await?;
    // placed over itself, every wire the build speaks taken up
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    admin(&pool, AdminKind::Activate { wire: PROTOCOL_VERSION });
    let deadline = Instant::now() + Duration::from_secs(60);
    while pool.map().expect("a map").activated_wire < PROTOCOL_VERSION {
        assert!(Instant::now() < deadline, "the wire was never activated");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // writes admitted once its map places the tablets
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match client.send_one(reading(u64::MAX, 16)).await {
            Ok(answer) if answer.error().is_none() => break,
            other => {
                assert!(Instant::now() < deadline, "writes were never admitted: {other:?}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    Ok((client, pool))
}

/// Stop a node, its client first
///
/// # Arguments
///
/// * `client` - Its client
/// * `pool` - The node
async fn stop(client: Arc<Client>, pool: ShoalPool<MergeDb>) -> Result<(), TestError> {
    // the client's connections close before the shards stop
    drop(client);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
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

/// What a run's sides are: the tree as it is, its merges' steps held as every merge ran before O192, its merge queue at
/// another goal, or its map's commit as it was before O214
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    /// The tree as it is: merges in their queue at its goal, a step an item
    On,
    /// Merges in medium, no step taken (`faults::hold_merge_yields`)
    Held,
    /// Merges in their queue at the scan queue's goal of 100 µs, the goal first chosen, a step an item
    /// (`faults::set_merge_goal`)
    On100,
    /// The tree as it is but for its archive map's commit, held as it was before O214: a flush's entries taken out
    /// of the delta in one loop, every run's footer whole and read back (`faults::hold_map_commit_steps`)
    MapHeld,
}

impl Side {
    /// A side by its name
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    fn named(name: &str) -> Option<Side> {
        // one word each
        match name {
            "on" => Some(Side::On),
            "held" => Some(Side::Held),
            "on100" => Some(Side::On100),
            "mapheld" => Some(Side::MapHeld),
            _ => None,
        }
    }

    /// The side's name, as a line carries it
    fn name(self) -> &'static str {
        // one word each
        match self {
            Side::On => "on",
            Side::Held => "held",
            Side::On100 => "on100",
            Side::MapHeld => "mapheld",
        }
    }

    /// Set the process's switches for the side, before its node starts, since a compactor reads them as it is
    /// spawned
    fn set(self) {
        // held, or let go, the merge queue's goal its own or the scan queue's, and the map's commit as before O214 or
        // as it is
        faults::hold_merge_yields(self == Side::Held);
        faults::set_merge_goal((self == Side::On100).then(|| Duration::from_micros(100)));
        faults::hold_map_commit_steps(self == Side::MapHeld);
    }
}

/// What a run is told
#[derive(Debug, Clone)]
struct Run {
    /// The node's shards
    shards: usize,
    /// The physical cores no shard takes
    exclude_cores: Vec<usize>,
    /// The node's memory in bytes
    memory: usize,
    /// The WAL segment in bytes, the product's where none
    segment: Option<u64>,
    /// A row's body in bytes
    width: usize,
    /// The warmup's seconds
    warmup: u64,
    /// The window's seconds
    secs: u64,
}

/// The poll counts a run's window moved, as fields of its line
///
/// # Arguments
///
/// * `polls` - The counts, reset as the window began
/// * `line` - The line
fn poll_fields(polls: &MergePolls, line: &mut serde_json::Map<String, Value>) {
    // a merge's polls whole, then every job's long polls by phase, then the merge jobs
    line.insert("polls".into(), json!(polls.polls));
    line.insert("polls_past_100us".into(), json!(polls.past_100us));
    line.insert("polls_past_1ms".into(), json!(polls.past_1ms));
    line.insert("polls_past_10ms".into(), json!(polls.past_10ms));
    line.insert("poll_cpu_ns".into(), json!(polls.cpu_ns));
    line.insert("poll_longest_cpu_ns".into(), json!(polls.longest_cpu_ns));
    line.insert("poll_longest_wall_ns".into(), json!(polls.longest_wall_ns));
    let phases: serde_json::Map<String, Value> = polls
        .phases
        .iter()
        .map(|phase| {
            let figures = json!({
                "past_100us": phase.past_100us,
                "past_1ms": phase.past_1ms,
                "past_1ms_alone": phase.past_1ms_alone,
                "longest_ns": phase.longest_ns,
                "past_1ms_long_item": phase.past_1ms_long_item,
                "longest_item_ns": phase.longest_item_ns,
                "long_user_us": phase.long_user_us,
                "long_system_us": phase.long_system_us,
                "long_minor_faults": phase.long_minor_faults,
            });
            (phase.name.to_owned(), figures)
        })
        .collect();
    line.insert("phases".into(), Value::Object(phases));
    line.insert("jobs".into(), json!(polls.jobs));
    line.insert("job_wall_ns".into(), json!(polls.job_wall_ns));
    line.insert("job_wall_max_ns".into(), json!(polls.job_wall_max_ns));
    line.insert("job_partitions".into(), json!(polls.job_partitions));
    let names = ["read", "load", "apply", "write", "sync", "fold"];
    let walls: serde_json::Map<String, Value> =
        names.iter().zip(polls.job_phase_ns).map(|(name, ns)| ((*name).to_owned(), json!(ns))).collect();
    line.insert("job_phase_ns".into(), Value::Object(walls));
    let kernel = ["user_us", "system_us", "minor_faults", "major_faults", "voluntary", "involuntary"];
    let long: serde_json::Map<String, Value> =
        kernel.iter().zip(polls.long_kernel).map(|(name, figure)| ((*name).to_owned(), json!(figure))).collect();
    line.insert("long_polls".into(), Value::Object(long));
}

/// The monotonic clock's nanoseconds, the clock a bpftrace's `nsecs` reads, so a trace is cut to a run's window
/// (O195)
fn mono_ns() -> u64 {
    // SAFETY: a zeroed timespec is a valid value of a plain C struct, which the call fills
    let mut now: libc::timespec = unsafe { std::mem::zeroed() };
    // SAFETY: the clock is one every Linux has, and the pointer is to a timespec that lives across the call
    let _ = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
    // seconds and nanoseconds as one count
    u64::try_from(now.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap_or(0)
}

/// What the whole process has used so far: its cpu, user and system, in microseconds, and its minor faults
/// (O195)
fn process_usage() -> (u64, u64) {
    // SAFETY: a zeroed rusage is a valid value of a plain C struct, which the call fills
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: RUSAGE_SELF names this process, and the pointer is to a rusage that lives across the call
    let _ = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    // a timeval as microseconds
    let us = |time: libc::timeval| u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000 + u64::try_from(time.tv_usec).unwrap_or(0);
    (us(usage.ru_utime) + us(usage.ru_stime), u64::try_from(usage.ru_minflt).unwrap_or(0))
}

/// The process's resident bytes, `/proc/self/statm`'s second field, what a node's budget is judged by (item 149),
/// none where it cannot be read (O195)
fn resident_bytes() -> Option<u64> {
    // the resident pages, at the page size
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: sysconf reads a constant of the system
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Some(pages * u64::try_from(page).ok()?)
}

/// The host's counters a huge page's fault moves, by `/proc/vmstat`'s names: its compaction, its huge pages'
/// faults, allocations and splits, its direct reclaim and its swap, none where the file cannot be read (O218)
fn vmstat_counters() -> serde_json::Map<String, Value> {
    // the counters kept, each as the kernel names it
    let names = [
        "compact_stall",
        "compact_fail",
        "compact_success",
        "compact_migrate_scanned",
        "compact_free_scanned",
        "compact_isolated",
        "compact_daemon_wake",
        "thp_fault_alloc",
        "thp_fault_fallback",
        "thp_collapse_alloc",
        "thp_split_pmd",
        "allocstall_normal",
        "allocstall_movable",
        "pgscan_direct",
        "pswpin",
        "pswpout",
    ];
    // each kept counter's value from its line, a name and a number
    let vmstat = std::fs::read_to_string("/proc/vmstat").unwrap_or_default();
    vmstat
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let (name, value) = (fields.next()?, fields.next()?);
            names.contains(&name).then(|| (name.to_owned(), json!(value.parse::<u64>().unwrap_or(0))))
        })
        .collect()
}

/// The host's free blocks of 2 MiB, what a huge page's fault takes without compacting: `/proc/buddyinfo`'s free
/// blocks of order 9 and over in every zone, each counted as the 2 MiB blocks it holds, none where it cannot be
/// read (O218)
fn free_2mib_blocks() -> u64 {
    // a line a zone: "Node 0, zone Normal", then its free blocks of each order from 0
    let buddyinfo = std::fs::read_to_string("/proc/buddyinfo").unwrap_or_default();
    buddyinfo
        .lines()
        .map(|line| {
            // the counts after the zone's name, the fourth field
            line.split_whitespace()
                .skip(4)
                .enumerate()
                .filter(|(order, _)| *order >= 9)
                .map(|(order, count)| count.parse::<u64>().unwrap_or(0) << (order - 9))
                .sum::<u64>()
        })
        .sum()
}

/// The process's anonymous memory in huge pages, `/proc/self/smaps_rollup`'s `AnonHugePages`, in mebibytes, none
/// where it cannot be read (O218)
fn anon_huge_mib() -> f64 {
    // the line that names it, in kibibytes
    let rollup = std::fs::read_to_string("/proc/self/smaps_rollup").unwrap_or_default();
    let kib: u64 = rollup
        .lines()
        .find_map(|line| line.strip_prefix("AnonHugePages:"))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    mib(kib * 1024)
}

/// One of the host's transparent huge page settings, the word its file brackets, empty where it cannot be read
/// (O218)
///
/// # Arguments
///
/// * `name` - The setting's file under `/sys/kernel/mm/transparent_hugepage`, `enabled` or `defrag`
fn thp_setting(name: &str) -> String {
    // the file lists every choice and brackets the one taken
    let path = format!("/sys/kernel/mm/transparent_hugepage/{name}");
    let choices = std::fs::read_to_string(path).unwrap_or_default();
    choices
        .split_whitespace()
        .find_map(|choice| choice.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')))
        .unwrap_or_default()
        .to_owned()
}

/// The eviction figures every shard of a node reports, summed over its shards, by name (O195)
///
/// # Arguments
///
/// * `pool` - The node
fn eviction_figures(pool: &ShoalPool<MergeDb>) -> serde_json::Map<String, Value> {
    use shoal::server::replication::ReadVerb;
    // the figures a node's memory begins and holds back
    let names = [
        "budget_passes",
        "budget_partitions",
        "resident_passes",
        "resident_partitions",
        "cache_yields",
        "floor_checks",
        "floor_passes",
        "floor_partitions",
        // and what a check paid first of what a purge budget left owed, a piece a poll (O219)
        "owed_returns",
        "owed_bytes",
        "owed_pieces",
        "owed_deferrals",
    ];
    // each shard's answer, summed by name; a shard that does not answer counts nothing
    let answers = pool.read_verb(None, ReadVerb::Evictions).unwrap_or_default();
    names
        .iter()
        .map(|name| {
            let sum: u64 = answers.iter().filter_map(|answer| answer.as_ref().ok()).map(|answer| answer[*name].as_u64().unwrap_or(0)).sum();
            ((*name).to_owned(), json!(sum))
        })
        .collect()
}

/// What a set of counters moved by across a window, by name: a node's eviction figures (O195) or the host's
/// `/proc/vmstat` (O218)
///
/// # Arguments
///
/// * `before` - The figures as the window began
/// * `after` - The figures as it ended
fn counters_across(before: &serde_json::Map<String, Value>, after: &serde_json::Map<String, Value>) -> Value {
    // each figure's change, never below none
    let moved: serde_json::Map<String, Value> = after
        .iter()
        .map(|(name, value)| {
            let was = before.get(name).and_then(Value::as_u64).unwrap_or(0);
            (name.clone(), json!(value.as_u64().unwrap_or(0).saturating_sub(was)))
        })
        .collect();
    Value::Object(moved)
}

/// Bytes as mebibytes
///
/// # Arguments
///
/// * `bytes` - The bytes
fn mib(bytes: u64) -> f64 {
    // a float's precision is plenty for a resident set
    #[allow(clippy::cast_precision_loss)]
    let mib = bytes as f64 / (1024.0 * 1024.0);
    mib
}

/// A quantile of latencies sorted, in microseconds
///
/// # Arguments
///
/// * `sorted` - Nanoseconds, sorted
/// * `quantile` - The quantile
fn quantile_us(sorted: &[u64], quantile: f64) -> f64 {
    // the value at the quantile's rank, none for none
    if sorted.is_empty() {
        return 0.0;
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
    let at = ((sorted.len() as f64 * quantile).ceil() as usize).clamp(1, sorted.len()) - 1;
    #[allow(clippy::cast_precision_loss)]
    let us = sorted[at] as f64 / 1000.0;
    us
}

/// One run: a fresh node of a side, `depth` inserts of new partitions in flight through a warmup and a measured
/// window, every merge poll timed, and its line printed
///
/// # Arguments
///
/// * `run` - What every run is told
/// * `side` - The side
/// * `depth` - The inserts in flight
/// * `round` - The round, which the line carries
/// * `label` - The host, which the line carries
async fn one_run(run: &Run, side: Side, depth: usize, round: u64, label: &str) -> Result<(), TestError> {
    // the side's switches before the node starts, and a fresh directory under the one named
    side.set();
    let temp_dir = match std::env::var("SHOAL_MERGE_HOLD_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // the cores the run names, kept as they are, and said where its shards ran (item 472)
    let mut conf = conf(&temp_dir, run.shards, &run.exclude_cores, run.memory, run.segment);
    utils::place_timing(&mut conf);
    // the host's memory counters and free huge-page blocks before the node starts (O218)
    let (vmstat_begin, blocks_begin) = (vmstat_counters(), free_2mib_blocks());
    let (client, pool) = start(conf).await?;
    utils::report_placement(pool.shard_cpus());
    let client = Arc::new(client);
    // every merge poll timed from the start, so the window's first jobs are counted from their first poll
    faults::time_merge_polls(true);
    let (stop_inserts, measuring) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (next, failed) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let mut tasks = Vec::with_capacity(depth);
    for _ in 0..depth {
        let (client, stop_inserts, measuring) = (client.clone(), stop_inserts.clone(), measuring.clone());
        let (next, failed, width) = (next.clone(), failed.clone(), run.width);
        tasks.push(tokio::spawn(async move {
            // each insert a new partition, its latency kept only inside the window
            let mut took = Vec::with_capacity(1 << 16);
            while !stop_inserts.load(Ordering::Relaxed) {
                let id = next.fetch_add(1, Ordering::Relaxed);
                let started = Instant::now();
                let ok = client.send_one(reading(id, width)).await.is_ok_and(|answer| answer.error().is_none());
                let ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX).max(1);
                if !measuring.load(Ordering::Relaxed) {
                    continue;
                }
                if ok {
                    took.push(ns);
                } else {
                    failed.fetch_add(1, Ordering::Relaxed);
                }
            }
            took
        }));
    }
    // the warmup, then the window, its counts started again as it begins
    tokio::time::sleep(Duration::from_secs(run.warmup)).await;
    faults::reset_merge_polls();
    let began = Instant::now();
    measuring.store(true, Ordering::Relaxed);
    // the window's bounds on the monotonic clock, the process's use and its resident set at its start (O195)
    let window_start = mono_ns();
    let (cpu_start, faults_start) = process_usage();
    let resident_start = resident_bytes().unwrap_or(0);
    let mut resident_peak = resident_start;
    // the host's memory and the process's huge pages as the window begins (O218)
    let (vmstat_start, blocks_start, anon_huge_start) = (vmstat_counters(), free_2mib_blocks(), anon_huge_mib());
    // the node's eviction figures as the window begins
    let evictions_start = eviction_figures(&pool);
    // the window a second at a time, the resident set read after each
    for _ in 0..run.secs {
        tokio::time::sleep(Duration::from_secs(1)).await;
        resident_peak = resident_peak.max(resident_bytes().unwrap_or(0));
    }
    measuring.store(false, Ordering::Relaxed);
    let secs = began.elapsed().as_secs_f64();
    // the window's end, and what the process used across it
    let window_end = mono_ns();
    let (cpu_end, faults_end) = process_usage();
    let resident_end = resident_bytes().unwrap_or(0);
    let (vmstat_end, blocks_end, anon_huge_end) = (vmstat_counters(), free_2mib_blocks(), anon_huge_mib());
    let evictions_end = eviction_figures(&pool);
    let polls = faults::merge_polls();
    let long_items = faults::merge_long_items();
    let (long_polls, long_polls_dropped) = faults::merge_long_polls();
    stop_inserts.store(true, Ordering::Relaxed);
    let mut took = Vec::new();
    for task in tasks {
        took.extend(task.await.expect("an insert task"));
    }
    faults::time_merge_polls(false);
    took.sort_unstable();
    // the run's line: what it was, its inserts, and its merges' polls
    let mut line = serde_json::Map::new();
    line.insert("leg".into(), json!("merge_holds"));
    line.insert("label".into(), json!(label));
    line.insert("side".into(), json!(side.name()));
    line.insert("depth".into(), json!(depth));
    line.insert("round".into(), json!(round));
    line.insert("shards".into(), json!(run.shards));
    line.insert("width".into(), json!(run.width));
    line.insert("segment".into(), json!(run.segment));
    line.insert("allocator".into(), json!(if choice() == MIMALLOC { "mimalloc" } else { "system" }));
    line.insert("secs".into(), json!(secs));
    #[allow(clippy::cast_precision_loss)]
    let per_sec = took.len() as f64 / secs;
    line.insert("insert_per_sec".into(), json!(per_sec));
    line.insert("inserted".into(), json!(took.len()));
    line.insert("insert_p50_us".into(), json!(quantile_us(&took, 0.5)));
    line.insert("insert_p99_us".into(), json!(quantile_us(&took, 0.99)));
    line.insert("insert_p999_us".into(), json!(quantile_us(&took, 0.999)));
    line.insert("insert_max_us".into(), json!(quantile_us(&took, 1.0)));
    line.insert("failed".into(), json!(failed.load(Ordering::Relaxed)));
    // the window's bounds, the process's resident set, faults and cpu across it (O195)
    line.insert("window_mono_ns".into(), json!([window_start, window_end]));
    line.insert("resident_mib_start".into(), json!(mib(resident_start)));
    line.insert("resident_mib_end".into(), json!(mib(resident_end)));
    line.insert("resident_mib_peak".into(), json!(mib(resident_peak.max(resident_end))));
    #[allow(clippy::cast_precision_loss)]
    let faults_per_sec = faults_end.saturating_sub(faults_start) as f64 / secs;
    line.insert("minor_faults_per_sec".into(), json!(faults_per_sec));
    #[allow(clippy::cast_precision_loss)]
    let cpu_per_insert = cpu_end.saturating_sub(cpu_start) as f64 / (took.len().max(1) as f64);
    line.insert("cpu_us_per_insert".into(), json!(cpu_per_insert));
    // what the node evicted across the window, by what began it
    line.insert("evictions".into(), counters_across(&evictions_start, &evictions_end));
    // what the host's memory did across the run's start and warmup and across its window, its free huge-page blocks
    // at each mark, the process's huge pages and the host's THP settings (O218)
    line.insert("vmstat_warmup".into(), counters_across(&vmstat_begin, &vmstat_start));
    line.insert("vmstat_window".into(), counters_across(&vmstat_start, &vmstat_end));
    line.insert("free_2mib_blocks".into(), json!([blocks_begin, blocks_start, blocks_end]));
    line.insert("anon_huge_mib_start".into(), json!(anon_huge_start));
    line.insert("anon_huge_mib_end".into(), json!(anon_huge_end));
    line.insert("thp_enabled".into(), json!(thp_setting("enabled")));
    line.insert("thp_defrag".into(), json!(thp_setting("defrag")));
    poll_fields(&polls, &mut line);
    // where each phase's long-item polls were held, by the steps their longest item ran between (O214)
    let long_items: Vec<Value> = long_items
        .iter()
        .map(|item| {
            json!({"phase": item.phase, "from": item.from, "to": item.to, "polls": item.polls, "longest_ns": item.longest_ns,
                "user_us": item.user_us, "system_us": item.system_us, "minor_faults": item.minor_faults})
        })
        .collect();
    line.insert("long_items".into(), Value::Array(long_items));
    // and each long poll whole, its end on the monotonic clock and its thread, so a trace of its thread's cpu is
    // joined to it (O215)
    let each: Vec<Value> = long_polls
        .iter()
        .map(|poll| {
            json!({"ended_mono_ns": poll.ended_mono_ns, "tid": poll.tid, "phases": faults::phase_names(poll.phases),
                "merge": poll.merge, "cpu_ns": poll.time.cpu_ns, "wall_ns": poll.time.wall_ns,
                "item_ns": poll.longest.ns, "from": faults::step_text(poll.longest.from, "poll start"),
                "to": faults::step_text(poll.longest.to, "poll end"), "user_us": poll.used[0],
                "system_us": poll.used[1], "minor_faults": poll.used[2], "major_faults": poll.used[3],
                "voluntary": poll.used[4], "involuntary": poll.used[5]})
        })
        .collect();
    line.insert("long_polls_each".into(), Value::Array(each));
    line.insert("long_polls_dropped".into(), json!(long_polls_dropped));
    println!("MERGE_HOLD {}", Value::Object(line));
    stop(client, pool).await?;
    drop(temp_dir);
    Ok(())
}

/// What a segment's merge holds its shard's thread for beside inserts of new partitions, every poll of every
/// compaction job timed by its own cpu, a line a run (O192)
#[test]
#[ignore = "a timing, printed and judged by nobody"]
fn what_a_merge_holds() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    // what every run is told
    let memory = std::env::var("MERGE_HOLD_MEMORY").unwrap_or_else(|_| "6GiB".to_owned());
    let memory = shoal::server::conf::Resources::default().memory(memory.as_str()).expect("a memory").memory;
    let run = Run {
        shards: usize::try_from(number("MERGE_HOLD_SHARDS", 4)).unwrap_or(4),
        exclude_cores: list("MERGE_HOLD_EXCLUDE_CORES", "12,13,14,15"),
        memory,
        segment: std::env::var("MERGE_HOLD_SEGMENT").ok().and_then(|value| value.trim().parse().ok()),
        width: usize::try_from(number("MERGE_HOLD_ROW", 1000)).unwrap_or(1000),
        warmup: number("MERGE_HOLD_WARMUP", 10),
        secs: number("MERGE_HOLD_SECS", 30),
    };
    // the node's memory its resident set is judged against, where one is named, for every run of the process: a
    // cluster of one in a test checks none of its own (O195)
    let node_memory = std::env::var("MERGE_HOLD_NODE_MEMORY").ok().map(|named| {
        shoal::server::conf::Resources::default().memory(named.as_str()).expect("a node memory").memory
    });
    faults::override_node_memory(node_memory);
    let depths: Vec<usize> = list("MERGE_HOLD_DEPTHS", "32,256");
    let rounds = number("MERGE_HOLD_ROUNDS", 8);
    let sides: Vec<Side> = std::env::var("MERGE_HOLD_SIDES")
        .unwrap_or_else(|_| "on".to_owned())
        .split(',')
        .map(|name| Side::named(name.trim()).unwrap_or_else(|| panic!("{name} is not a side")))
        .collect();
    let label = std::env::var("MERGE_HOLD_LABEL").unwrap_or_else(|_| "europa".to_owned());
    let client_cpus: Vec<usize> = list("MERGE_HOLD_CLIENT_CPUS", "12,13,14,15");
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
    // every setting of the allocator's this process was started with, by its name (O195)
    let settings: serde_json::Map<String, Value> =
        std::env::vars().filter(|(name, _)| name.starts_with("MIMALLOC_")).map(|(name, value)| (name, json!(value))).collect();
    println!(
        "MERGE_HOLD_RUN {}",
        json!({
            "allocator": if choice() == MIMALLOC { "mimalloc" } else { "system" },
            "purge_delay": std::env::var("MIMALLOC_PURGE_DELAY").ok(),
            "allocator_settings": settings,
            "node_memory": node_memory,
            "governor": governor.trim(),
            "client_cpus": client_cpus,
            "shards": run.shards,
            "exclude_cores": run.exclude_cores,
        })
    );
    // each round every depth, its sides in turn, the first side moving on by one a round
    for round in 1..=rounds {
        for depth in &depths {
            let mut order = sides.clone();
            let turn = usize::try_from(round - 1).unwrap_or(0) % order.len().max(1);
            order.rotate_left(turn);
            for side in order {
                runtime.block_on(one_run(&run, side, *depth, round, &label))?;
            }
        }
    }
    Ok(())
}

/// Insert new partitions into a cluster of one whose WAL segments hold a few thousand of them each, merge every
/// segment, and say what the merges' polls held its shard for, every poll timed by its own cpu
///
/// # Arguments
///
/// * `side` - The side
/// * `rows` - The partitions inserted
async fn merged_polls(side: Side, rows: u64) -> Result<MergePolls, TestError> {
    use shoal::server::replication::ReplicationVerb;
    // the side's switches, then a node of one shard whose segments of 4 MiB hold about 3,800 rows each
    side.set();
    let temp_dir = utils::test_dir();
    let (client, pool) = start(conf(&temp_dir, 1, &[], 256 << 20, Some(4 << 20))).await?;
    faults::reset_merge_polls();
    faults::time_merge_polls(true);
    // the rows, 256 to a bundle
    let ids: Vec<u64> = (0..rows).collect();
    for chunk in ids.chunks(256) {
        let mut query = client.query();
        for id in chunk {
            query = query.add(reading(*id, 1000));
        }
        let mut answers = client.send(query).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "an insert was refused");
        }
    }
    // every segment handed to the merges, and waited on until every row is merged
    let deadline = Instant::now() + Duration::from_secs(300);
    tokio::task::block_in_place(|| {
        pool.replication_verb(ReplicationVerb::Rotate).expect("a rotate");
        pool.replication_verb(ReplicationVerb::Compact).expect("a compaction");
        while faults::merge_polls().job_partitions < rows {
            assert!(Instant::now() < deadline, "the rows were never merged: {:?}", faults::merge_polls());
            std::thread::sleep(Duration::from_millis(20));
        }
    });
    faults::time_merge_polls(false);
    let polls = faults::merge_polls();
    stop(Arc::new(client), pool).await?;
    faults::hold_merge_yields(false);
    faults::set_merge_goal(None);
    faults::hold_map_commit_steps(false);
    Ok(polls)
}

/// A segment's merge ends its polls within its queue's goal and an item, where with its steps held it holds its
/// shard's thread for its whole decode, as every merge did before O192
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_ends_its_polls_at_its_goal() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    // three segments' worth of new partitions, merged each way
    let held = merged_polls(Side::Held, 12_000).await?;
    let on = merged_polls(Side::On, 12_000).await?;
    let ms = |ns: u64| ns as f64 / 1e6;
    println!(
        "held: {} jobs, {} polls, {} past 1 ms, the longest {:.2} ms; on: {} jobs, {} polls, {} past 1 ms, the longest {:.2} ms",
        held.jobs,
        held.polls,
        held.past_1ms,
        ms(held.longest_cpu_ns),
        on.jobs,
        on.polls,
        on.past_1ms,
        ms(on.longest_cpu_ns)
    );
    for phase in &on.phases {
        if phase.past_1ms > 0 {
            println!("on, {}: {} polls past 1 ms, the longest {:.2} ms", phase.name, phase.past_1ms, ms(phase.longest_ns));
        }
    }
    // held, a job's decode is one poll of thousands of frames
    assert!(held.longest_cpu_ns > 10_000_000, "with its steps held no merge poll passed 10 ms: {held:?}");
    // on, every poll ends within the goal and an item, a debug build's
    assert!(on.longest_cpu_ns <= 2_000_000, "a merge held its shard {:.2} ms in one poll: {on:?}", ms(on.longest_cpu_ns));
    Ok(())
}
