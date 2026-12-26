//! What a paced walk's archive reads fault, by where their buffers are freed
//! ([O169](../../docs/src/appendix/optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight))
//!
//! Since F134 a walk reads every run into a buffer of the heap's, and a record handed out holds its
//! buffer until whoever holds the page drops it. X19's E4 found a paced walk that hands every record
//! out 2% slower than one that drops them, its reads longer in flight, which its device's pace learns
//! a byte's cost from. This measurement asks why: the same archived rows read four ways, each freeing
//! its read buffers somewhere else, beside the device's scan busy time a mebibyte and every thread's
//! faults.
//!
//! A timing, printed and judged by nobody, run on its own in release. Its binary picks its allocator
//! at its first allocation, mimalloc unless `SHOAL_READ_FAULTS_ALLOCATOR=system`, as `page_holds`
//! does, so a run's `MIMALLOC_PURGE_DELAY` is the node's:
//!
//! `SHOAL_READ_FAULTS_DIR=/optane/o169 SHOAL_READ_FAULTS_DEVICE=nvme1n1 MIMALLOC_PURGE_DELAY=100 taskset -c 8-14 cargo test --release -p shoal --test read_faults -- --ignored --nocapture`
//!
//! Its arms are named by `SHOAL_READ_FAULTS_ARMS` (every one by default): `walk`, an in-process walk
//! of each hot tablet whose pages' partitions are dropped on this test's thread, X19's product arm;
//! `kept-none`, a client's scan in rows over loopback with a filter that keeps nothing, whose records
//! the shard's merge drops, X19's drop arm through the product; `partitions`, a client's scan in
//! partitions, whose buffers the connection's executor frees once their body is written, another
//! shard's whenever the page was routed; and `partitions-1`, the same on a node of one shard, whose
//! buffers are freed on the shard that read them once written. `SHOAL_READ_FAULTS_MIB` sizes the table
//! (1024: a million kibibyte partitions in sixteen hot tablets, E4's), `SHOAL_READ_FAULTS_ROUND`'s
//! parity orders the arms, `SHOAL_READ_FAULTS_EXCLUDE_CORES` places the shards (a `taskset` does not:
//! an executor pins itself where its conf says), `SHOAL_READ_FAULTS_DEVICE` names the device whose
//! reads are counted, `SHOAL_READ_FAULTS_LOAD` how the rows are written (`tablets`, one hot tablet after
//! another as E4 wrote them, so a page's reads are long runs, or `together`, every tablet at once, so they
//! are short), `SHOAL_READ_FAULTS_PACES` the paces each arm runs at (`product`, the product's,
//! which meets the Optane at its ceiling, and `share`, the ceiling lifted so the device's share of busy
//! time holds a scan, as it held E4's), `SHOAL_READ_FAULTS_OUT` a file each arm's JSON line is appended to, and
//! `SHOAL_READ_FAULTS_SIDE` a label it carries. `SHOAL_READ_FAULTS_TRACE` has `sudo -n bpftrace`
//! count every fault this process takes in `handle_mm_fault`, by thread, a pin by `get_user_pages`
//! (no registers) apart from a touch, with the time each took; a traced run's timings are not used.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use serde_json::{json, Value};
use shoal::client::Shoal;
use shoal::server::conf::{BulkLevel, Conf, Levels};
use shoal::server::shard::walk::WalkAsk;
use shoal::shared::identity::TableId;
use shoal::shared::placement::{tablet_of, TABLET_COUNT};
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::fs::conf::ArchiveMapConf;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::atomic::{AtomicU8, Ordering};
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

/// The allocator this binary's allocations go to, read from `SHOAL_READ_FAULTS_ALLOCATOR` at the first
/// of them and the same for every one after it: mimalloc, as a deployed node's, unless it names the
/// system's
fn choice() -> u8 {
    // chosen already: one load
    let chosen = CHOICE.load(Ordering::Relaxed);
    if chosen != 0 {
        return chosen;
    }
    // SAFETY: the name is a nul-terminated literal, and getenv reads the environment, allocating
    // nothing, so it may be called from inside an allocation
    let named = unsafe { libc::getenv(c"SHOAL_READ_FAULTS_ALLOCATOR".as_ptr()) };
    // SAFETY: a pointer getenv did not return null for is a nul-terminated string it holds
    let picked = if !named.is_null() && unsafe { std::ffi::CStr::from_ptr(named) }.to_bytes() == b"system" {
        SYSTEM
    } else {
        MIMALLOC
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

/// A kibibyte row in a partition of its own, E4's shape, with a kind a filter can keep none of
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "FaultDb")]
pub struct Dense {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Always zero, so a filter for one keeps nothing
    #[shoal(filter)]
    pub kind: u32,
    /// About a kibibyte
    pub body: String,
}

/// A schema of one table
#[db]
pub struct FaultDb {
    /// The table every arm reads
    pub dense: PersistentUnsortedTable<Dense, FileSystem>,
}

/// The hot tablets the rows are written into, E4's sixteen
const HOT: usize = 16;

/// The partitions a walk's page holds at most, X19's
const PAGE_LIMIT: u32 = 10_000;

/// The bytes a walk's page answers at most, X19's
const PAGE_BYTES: u64 = 1 << 20;

/// The memory a measured node runs with: room for every page in flight, and nothing evicted
const MEASURE_MEMORY: usize = 4 << 30;

/// One thread's figures, read from `/proc/self/task/<tid>`
#[derive(Debug, Clone, Copy, Default)]
struct Counters {
    /// Its time on a cpu, in nanoseconds
    on_cpu_ns: u64,
    /// Its minor faults
    minflt: u64,
    /// Its major faults
    majflt: u64,
}

/// Every thread of this process now, by its id, with its name and its figures
fn threads() -> BTreeMap<i32, (String, Counters)> {
    let mut threads = BTreeMap::new();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return threads;
    };
    for task in tasks.flatten() {
        // a thread that ended between the listing and its reads is skipped
        let Some(tid) = task.file_name().to_str().and_then(|name| name.parse::<i32>().ok()) else {
            continue;
        };
        let (Ok(stat), Ok(schedstat)) = (
            std::fs::read_to_string(task.path().join("stat")),
            std::fs::read_to_string(task.path().join("schedstat")),
        ) else {
            continue;
        };
        // its time on a cpu is the first of schedstat's figures
        let Some(on_cpu_ns) = schedstat.split_ascii_whitespace().next().and_then(|first| first.parse().ok()) else {
            continue;
        };
        // stat: its name between its parentheses, then its fields from the third
        let (Some(open), Some(close)) = (stat.find('('), stat.rfind(')')) else {
            continue;
        };
        let fields: Vec<&str> = stat[close + 1..].split_ascii_whitespace().collect();
        let field = |number: usize| -> u64 { fields.get(number - 3).and_then(|text| text.parse().ok()).unwrap_or(0) };
        let counters = Counters {
            on_cpu_ns,
            minflt: field(10),
            majflt: field(12),
        };
        threads.insert(tid, (stat[open + 1..close].to_owned(), counters));
    }
    threads
}

/// What a thread is, by its name: a shard, an io_uring worker, the client's runtime, or other
///
/// # Arguments
///
/// * `name` - The thread's name
fn class_of(name: &str) -> &'static str {
    // glommio names a pool's executors `unnamed-` and a number, the kernel its ring's workers
    // `iou-wrk-` and their creator, tokio its workers `tokio-runtime-w`, and the test's own thread
    // is its name's first fifteen bytes
    if name.starts_with("unnamed-") {
        "shards"
    } else if name.starts_with("iou-") {
        "io_workers"
    } else if name.starts_with("tokio-") || name.starts_with("what_a_paced") {
        "client"
    } else {
        "other"
    }
}

/// Every thread's figures over an arm, summed by class, a thread born during it counted whole
///
/// # Arguments
///
/// * `before` - The threads as the arm began
/// * `after` - The threads as it ended
fn threads_between(
    before: &BTreeMap<i32, (String, Counters)>,
    after: &BTreeMap<i32, (String, Counters)>,
) -> BTreeMap<&'static str, Counters> {
    let mut by_class: BTreeMap<&'static str, Counters> = BTreeMap::new();
    for (tid, (name, now)) in after {
        // a thread there at both ends counts what it took between, one born since all it took
        let was = before.get(tid).map(|(_, was)| *was).unwrap_or_default();
        let sum = by_class.entry(class_of(name)).or_default();
        sum.on_cpu_ns += now.on_cpu_ns.saturating_sub(was.on_cpu_ns);
        sum.minflt += now.minflt.saturating_sub(was.minflt);
        sum.majflt += now.majflt.saturating_sub(was.majflt);
    }
    by_class
}

/// The bytes a block device has read since it started, from `/proc/diskstats`, none if it is not
/// named or not found
///
/// # Arguments
///
/// * `device` - The device's name, such as `nvme1n1`
fn device_read_bytes(device: Option<&str>) -> u64 {
    let Some(device) = device else {
        return 0;
    };
    let text = std::fs::read_to_string("/proc/diskstats").unwrap_or_default();
    // the third field is its name and the sixth its sectors read, of 512 bytes each
    text.lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_ascii_whitespace().collect();
            (fields.get(2) == Some(&device)).then(|| fields.get(5).and_then(|sectors| sectors.parse::<u64>().ok()))?
        })
        .next()
        .map_or(0, |sectors| sectors * 512)
}

/// The tracer's probes: every fault this process takes in `handle_mm_fault`, by thread and by whether
/// it came with no registers (a pin by `get_user_pages`, which an io_uring read of a heap buffer takes
/// as it is issued) or with them (a touch), with the time it took, printed as it exits on the
/// interrupt that ends its arm
const TRACE: &str = r#"
kprobe:handle_mm_fault /pid == $1/ { @start[tid] = nsecs; @pin[tid] = (arg3 == 0); }
kretprobe:handle_mm_fault /pid == $1 && @start[tid] > 0/ {
  @n[tid, @pin[tid]] = count();
  @ns[tid, @pin[tid]] = sum(nsecs - @start[tid]);
  delete(@start[tid]);
  delete(@pin[tid]);
}
END { clear(@start); clear(@pin); }
"#;

/// The tracer of this process's faults over one arm, and where its lines go
struct Tracer {
    /// The `sudo` that runs it, which passes an interrupt on to it and ends with it
    child: std::process::Child,
    /// Its output
    path: std::path::PathBuf,
}

impl Tracer {
    /// Start tracing this process's faults for an arm, if the run asks
    ///
    /// # Arguments
    ///
    /// * `dir` - Where its output goes unless the run names a file for its lines, beside which it goes
    /// * `arm` - The arm, which names its output
    fn start(dir: &std::path::Path, arm: &str) -> Option<Self> {
        // only when the run asks, since it runs as root
        std::env::var("SHOAL_READ_FAULTS_TRACE").ok()?;
        // kept beside the run's lines, where it names a file for them, so it outlives the node's storage
        let dir = std::env::var("SHOAL_READ_FAULTS_OUT")
            .ok()
            .and_then(|out| std::path::Path::new(&out).parent().map(std::path::Path::to_path_buf))
            .unwrap_or_else(|| dir.to_path_buf());
        let path = dir.join(format!("faults-{}-{arm}.txt", std::process::id()));
        let out = std::fs::File::create(&path).ok()?;
        let child = std::process::Command::new("sudo")
            .args(["-n", "bpftrace", "-q", "-e", TRACE, &std::process::id().to_string()])
            .stdout(out)
            .stderr(std::process::Stdio::null())
            .spawn()
            .ok()?;
        // its probes attached before anything it should see
        std::thread::sleep(Duration::from_secs(5));
        Some(Tracer { child, path })
    }

    /// End the tracer and read what it counted: by thread and whether pinned, the faults and their
    /// nanoseconds
    fn finish(mut self) -> BTreeMap<(i32, bool), (u64, u64)> {
        // an interrupt, which sudo, running as root, passes on to bpftrace, which prints its maps
        let _ = std::process::Command::new("sudo")
            .args(["-n", "kill", "-INT", &self.child.id().to_string()])
            .status();
        let _ = self.child.wait();
        let text = std::fs::read_to_string(&self.path).unwrap_or_default();
        let mut counted: BTreeMap<(i32, bool), (u64, u64)> = BTreeMap::new();
        for line in text.lines() {
            // `@n[<tid>, <pin>]: <count>` and `@ns[<tid>, <pin>]: <nanoseconds>`
            let (counts, rest) = if let Some(rest) = line.strip_prefix("@n[") {
                (true, rest)
            } else if let Some(rest) = line.strip_prefix("@ns[") {
                (false, rest)
            } else {
                continue;
            };
            let Some((key, value)) = rest.split_once("]: ") else {
                continue;
            };
            let Some((tid, pin)) = key.split_once(", ") else {
                continue;
            };
            // bpftrace prints a comparison's value as `true` or `false`
            let pin = match pin.trim() {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => continue,
            };
            let (Ok(tid), Ok(value)) = (tid.trim().parse::<i32>(), value.trim().parse::<u64>()) else {
                continue;
            };
            let entry = counted.entry((tid, pin)).or_default();
            if counts {
                entry.0 += value;
            } else {
                entry.1 += value;
            }
        }
        counted
    }
}

/// The traced faults of one arm by class of thread: pins and touches, each a count and nanoseconds
///
/// # Arguments
///
/// * `traced` - What the tracer counted over the arm
/// * `names` - The process's threads as the arm ended, which name each id
fn traced_by_class(
    traced: &BTreeMap<(i32, bool), (u64, u64)>,
    names: &BTreeMap<i32, (String, Counters)>,
) -> Value {
    let mut by_class: BTreeMap<&'static str, [u64; 4]> = BTreeMap::new();
    for ((tid, pin), (count, nanos)) in traced {
        // a thread gone by the arm's end is named by nothing, and counted apart
        let class = names.get(tid).map_or("gone", |(name, _)| class_of(name));
        let sums = by_class.entry(class).or_default();
        let at = if *pin { 0 } else { 2 };
        sums[at] += count;
        sums[at + 1] += nanos;
    }
    by_class
        .into_iter()
        .map(|(class, [pins, pin_ns, touches, touch_ns])| {
            (class.to_owned(), json!({"pins": pins, "pin_ns": pin_ns, "touches": touches, "touch_ns": touch_ns}))
        })
        .collect::<serde_json::Map<String, Value>>()
        .into()
}

/// Every shard's scan figures, summed
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<FaultDb>) -> ScanFigures {
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures = serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
        figures.absorb(&shard);
    }
    figures
}

/// A node's configuration over a directory: its shards, its memory, its scans' pace, a deployed node's
/// archive map and its shards placed where the run names
///
/// # Arguments
///
/// * `dir` - Its storage
/// * `cores` - Its shards
/// * `memory` - Its memory
/// * `pace` - `product`, the product's pace, which on the Optane is its gate by level since F175, or
///   `share`, its roots named a disk's with the ceiling and the trickle lifted so its device's share of busy
///   time (75 ms a second) holds it, as it held X19's E4, and a read longer in flight is a slower scan
///   ([F175](../../docs/src/features/latency-levels-at-a-device.md))
fn conf(dir: &tempfile::TempDir, cores: usize, memory: usize, pace: &str) -> Conf {
    // the test conf's storage under the directory, with a deployed node's map rather than a test's
    let mut conf = utils::build_config(dir);
    if pace == "share" {
        let bulk = BulkLevel::default().disk_ceiling(4 << 30).disk_trickle(4 << 30);
        conf = utils::with_media(conf.levels(Levels::default().bulk(bulk)), shoal::shared::pools::Media::Rotational);
    }
    conf.storage.default.filesystem.map = ArchiveMapConf::default();
    conf.resources.cores = Some(cores);
    conf.resources.memory = memory;
    // the physical cores its shards keep off, which places them
    conf.resources.exclude_cores = std::env::var("SHOAL_READ_FAULTS_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // or else the cores nothing else pins (item 472)
    utils::place_timing(&mut conf);
    conf
}

/// A directory under `SHOAL_READ_FAULTS_DIR`, or cargo's own
fn storage_dir() -> Result<tempfile::TempDir, TestError> {
    // a filesystem that reads directly, as a node's roots are, where one is named
    match std::env::var("SHOAL_READ_FAULTS_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            Ok(tempfile::TempDir::new_in(dir)?)
        }
        Err(_) => Ok(utils::test_dir()),
    }
}

/// A row's body of about a kibibyte, its id spelled through it so no two compress alike
///
/// # Arguments
///
/// * `id` - The row
fn body(id: u64) -> String {
    // its id, then filler to a kibibyte
    let mut body = format!("{id:020}-");
    while body.len() < 1024 {
        body.push_str(&format!("{:016x}", id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ body.len() as u64));
    }
    body.truncate(1024);
    body
}

/// The ids of `count` rows of a tablet, sampled from `from` on
///
/// # Arguments
///
/// * `tablet` - The tablet
/// * `count` - How many
/// * `from` - The first id tried
fn ids_in_tablet(tablet: usize, count: usize, from: u64) -> Vec<u64> {
    // every id whose partition key falls in the tablet, in order
    (from..)
        .filter(|id| {
            let key = Dense { id: *id, kind: 0, body: String::new() }.get_partition_key();
            tablet_of(key) == tablet
        })
        .take(count)
        .collect()
}

/// The hot tablets, spread over the tablet space as E4's were
fn hot_tablets() -> Vec<u16> {
    // one every sixteenth of the space, off its first
    (0..HOT).map(|at| u16::try_from(at * (TABLET_COUNT / HOT) + 7).expect("a tablet")).collect()
}

/// Write a node's rows and settle them archived: a start at a byte of memory archives and evicts every
/// row, again until a measuring node's first page of a hot tablet reads nothing resident, so each arm's
/// node reads them from disk
///
/// `SHOAL_READ_FAULTS_LOAD` names how they are written. `tablets`, the default, writes one hot tablet
/// whole before the next, bundles of 256 rows eight at once, as X19's E4 did, so a tablet's partitions lie
/// in long runs of the few archives its writes were merged into and a page's reads are long. `together`
/// writes every tablet at once, so each merge's archive holds a stretch of every tablet and a page's reads
/// are short, a few partitions each.
///
/// # Arguments
///
/// * `dir` - The node's storage
/// * `cores` - Its shards
/// * `rows_a_tablet` - Each hot tablet's rows
async fn load(dir: &tempfile::TempDir, cores: usize, rows_a_tablet: usize) -> Result<u64, TestError> {
    // the ids first, each tablet's sampled after the one before's
    let mut from = 0u64;
    let mut tablets = Vec::new();
    for tablet in hot_tablets() {
        let ids = ids_in_tablet(usize::from(tablet), rows_a_tablet, from);
        from = ids.last().copied().unwrap_or(from) + 1;
        tablets.push(ids);
    }
    let written: u64 = tablets.iter().map(|ids| ids.len() as u64).sum();
    // the rows, written by a node with room for them, a tablet at a time or every tablet at once
    let (client, pool) = utils::start_with_conf::<FaultDb>(conf(dir, cores, MEASURE_MEMORY, "product")).await?;
    utils::report_placement(pool.shard_cpus());
    if std::env::var("SHOAL_READ_FAULTS_LOAD").is_ok_and(|load| load == "together") {
        let writers = tablets.iter().map(|ids| write_rows(&client, ids, 1));
        futures::future::try_join_all(writers).await?;
    } else {
        for ids in &tablets {
            write_rows(&client, ids, 8).await?;
        }
    }
    pool.exit()?;
    drop(client);
    // archived: a start that archives and evicts what it replays, given time for its merges, until a
    // measuring node's first page of a hot tablet holds nothing resident
    for _ in 0..5 {
        let (client, pool) = utils::start_with_conf::<FaultDb>(conf(dir, cores, 1, "product")).await?;
        tokio::time::sleep(Duration::from_secs(20)).await;
        pool.exit()?;
        drop(client);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (client, pool) = utils::start_with_conf::<FaultDb>(conf(dir, cores, MEASURE_MEMORY, "product")).await?;
        let mut ask = WalkAsk::tablet(TableId::of("Dense"), hot_tablets()[0]).as_scan();
        ask.limit = PAGE_LIMIT;
        ask.max_bytes = PAGE_BYTES;
        let page = pool.ask_walk(ask)?.to_async().recv().await.expect("a page's answer");
        let archived = matches!(&page, Ok(page) if page.resident == 0 && page.archived > 0);
        drop(page);
        pool.exit()?;
        drop(client);
        tokio::time::sleep(Duration::from_secs(1)).await;
        if archived {
            return Ok(written);
        }
    }
    panic!("the rows were still resident after five starts at a byte of memory");
}

/// Write rows of the given ids, bundles of 256 rows, some bundles at once, each answered whole
///
/// # Arguments
///
/// * `client` - The node's client
/// * `ids` - The rows' ids
/// * `at_once` - How many bundles are in flight together
async fn write_rows(client: &Shoal<FaultDbClient>, ids: &[u64], at_once: usize) -> Result<(), TestError> {
    // a wave of bundles sent, then every one of them answered
    let chunks: Vec<&[u64]> = ids.chunks(256).collect();
    for wave in chunks.chunks(at_once) {
        let mut sends = Vec::with_capacity(wave.len());
        for chunk in wave {
            let mut bundle = client.query();
            for id in *chunk {
                bundle = bundle.add(Dense { id: *id, kind: 0, body: body(*id) });
            }
            sends.push(client.send(bundle));
        }
        for send in sends {
            let mut answers = send.await?;
            while let Some(answer) = answers.next().await? {
                assert!(answer.error().is_none(), "a write failed");
            }
        }
    }
    Ok(())
}

/// What one arm's read of the table came to on the test's side
#[derive(Debug, Default)]
struct Read {
    /// The rows handed out
    rows: u64,
    /// The pages it took, its walks' or its client's
    pages: u64,
    /// The time its walk's pages waited for their device's pace, as each page says (the walk alone)
    paced: Duration,
}

/// Walk every hot tablet as a scan, in process, two streams a shard, each page's partitions handed to
/// this test's thread and dropped here, a shed page asked again 2 ms later
///
/// # Arguments
///
/// * `pool` - The node
async fn walk(pool: &ShoalPool<FaultDb>) -> Result<Read, TestError> {
    // each hosting shard's tablets in a queue of its own, two streams a shard
    let mut queues: BTreeMap<usize, Vec<u16>> = BTreeMap::new();
    for tablet in hot_tablets() {
        queues.entry(pool.hosting().owner_of_tablet(usize::from(tablet))).or_default().push(tablet);
    }
    let read = std::cell::RefCell::new(Read::default());
    let queues: Vec<std::cell::RefCell<Vec<u16>>> =
        queues.into_values().map(|queue| std::cell::RefCell::new(queue.into_iter().rev().collect())).collect();
    let mut streams = Vec::new();
    for queue in &queues {
        for _ in 0..2 {
            let read = &read;
            streams.push(async move {
                loop {
                    // the next tablet this shard's streams have not taken
                    let Some(tablet) = queue.borrow_mut().pop() else {
                        return Ok::<(), TestError>(());
                    };
                    let mut ask = WalkAsk::tablet(TableId::of("Dense"), tablet).as_scan();
                    ask.limit = PAGE_LIMIT;
                    ask.max_bytes = PAGE_BYTES;
                    let mut sheds = 0u32;
                    loop {
                        // asked of the node, and waited for here, where its answer is dropped
                        let answer = pool.ask_walk(ask)?.to_async().recv().await.expect("a page's answer");
                        match answer {
                            Ok(page) => {
                                let mut read = read.borrow_mut();
                                read.pages += 1;
                                read.rows += page.partitions.len() as u64;
                                read.paced += page.paced;
                                let next = page.next;
                                // the page's buffers freed on this thread, as X19's driver freed them
                                drop(page);
                                match next {
                                    Some(next) => ask.after = Some(next),
                                    None => break,
                                }
                            }
                            // a shed page asked again shortly, for a minute at most
                            Err(refusal) if refusal.is_transient() && sheds < 30_000 => {
                                sheds += 1;
                                tokio::time::sleep(Duration::from_millis(2)).await;
                            }
                            Err(refusal) => panic!("a page was refused: {refusal:?}"),
                        }
                    }
                }
            });
        }
    }
    futures::future::try_join_all(streams).await?;
    Ok(read.into_inner())
}

/// Scan the table through the client over loopback, in rows with a filter that keeps nothing or in
/// partitions, every page read
///
/// # Arguments
///
/// * `client` - The node's client
/// * `partitions` - Whether its answers are in partitions
async fn scan(client: &Shoal<FaultDbClient>, partitions: bool) -> Result<Read, TestError> {
    // in partitions, or in rows held to a kind no row has
    let asked = if partitions {
        DenseScan::new().partitions()
    } else {
        DenseScan::new().filters(DenseFilter {
            kind: Some(vec![1]),
            ..Default::default()
        })
    };
    let mut scan = client.scan(asked).start().await?;
    let mut read = Read::default();
    while let Some(page) = scan.next_page().await {
        read.pages += 1;
        read.rows += page?.len() as u64;
    }
    Ok(read)
}

/// One arm: a node started over the archived rows, its pace learning from nothing, read the arm's way,
/// with every figure taken around the read, a JSON line appended and a row printed
///
/// # Arguments
///
/// * `arm` - The arm
/// * `pace` - The scans' pace, `product` or `share`
/// * `dir` - The node's storage
/// * `cores` - Its shards
/// * `rows` - The rows the table holds
async fn arm(arm: &str, pace: &str, dir: &tempfile::TempDir, cores: usize, rows: u64) -> Result<Value, TestError> {
    // a fresh node, so its device's cost a byte is its own read's
    let (client, pool) = utils::start_with_conf::<FaultDb>(conf(dir, cores, MEASURE_MEMORY, pace)).await?;
    let device = std::env::var("SHOAL_READ_FAULTS_DEVICE").ok();
    // its faults traced from here, if the run asks, its probes attached before the read
    let tracer = Tracer::start(dir.path(), &format!("{arm}-{pace}"));
    let before = walks(&pool);
    let threads_before = threads();
    let read_before = device_read_bytes(device.as_deref());
    let started = Instant::now();
    // read the arm's way
    let read = match arm {
        "walk" => walk(&pool).await?,
        "kept-none" => scan(&client, false).await?,
        "partitions" | "partitions-1" => scan(&client, true).await?,
        other => panic!("no arm {other}"),
    };
    let took = started.elapsed();
    let read_bytes = device_read_bytes(device.as_deref()).saturating_sub(read_before);
    let threads_after = threads();
    let after = walks(&pool);
    // what the tracer counted, its threads named by what the arm ended with
    let traced = tracer.map(Tracer::finish);
    // every row read from an archive, and every one handed out but by the filter
    let expected = if arm == "kept-none" { 0 } else { rows };
    assert_eq!(read.rows, expected, "{arm}: rows handed out");
    assert_eq!(after.scan.resident - before.scan.resident, 0, "{arm}: a partition was resident");
    let by_class = threads_between(&threads_before, &threads_after);
    let classes: serde_json::Map<String, Value> = by_class
        .iter()
        .map(|(class, sum)| {
            ((*class).to_owned(), json!({"on_cpu_ns": sum.on_cpu_ns, "minflt": sum.minflt, "majflt": sum.majflt}))
        })
        .collect();
    let mut line = json!({
        "arm": arm,
        "pace": pace,
        "cores": cores,
        "took_ms": took.as_secs_f64() * 1e3,
        "rows": read.rows,
        "pages_read": read.pages,
        "walk_paced_us": u64::try_from(read.paced.as_micros()).unwrap_or(u64::MAX),
        "device_read_bytes": read_bytes,
        "scan_pages": after.scan.pages - before.scan.pages,
        "scan_reads": after.scan.reads - before.scan.reads,
        "scan_archived": after.scan.archived - before.scan.archived,
        "busy_us": after.busy_us - before.busy_us,
        "cost_ps": after.cost_ps,
        "take_waits": after.take_waits - before.take_waits,
        "take_wait_us": after.take_wait_us - before.take_wait_us,
        "read_waits": after.read_waits - before.read_waits,
        "read_wait_us": after.read_wait_us - before.read_wait_us,
        "threads": classes,
    });
    if let Some(traced) = &traced {
        line["traced"] = traced_by_class(traced, &threads_after);
    }
    // a row a mebibyte read, the shards' faults and the device's busy time beside the pace's waits: the
    // device's bytes where it is named, the table's kibibyte rows where it is not
    let divisor = if read_bytes > 0 { read_bytes } else { rows.saturating_mul(1024) };
    #[allow(clippy::cast_precision_loss)]
    let mebibytes = (divisor.max(1) as f64) / f64::from(1 << 20);
    let shards = by_class.get("shards").copied().unwrap_or_default();
    #[allow(clippy::cast_precision_loss)]
    let per = |figure: u64| figure as f64 / mebibytes;
    println!(
        "| {arm} | {pace} | {:.2} | {:.0} | {:.0} | {:.0} | {:.1} | {} |",
        took.as_secs_f64(),
        mebibytes,
        per(line["busy_us"].as_u64().unwrap_or(0)),
        per(line["take_wait_us"].as_u64().unwrap_or(0)),
        per(shards.minflt),
        line["scan_pages"],
    );
    pool.exit()?;
    drop(client);
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(line)
}

/// What a paced walk's archive reads fault and how long their device is busy a mebibyte, by where their
/// buffers are freed: dropped on this test's thread, by the shard's merge, by the connection's executor
/// once written, and by the shard that read them once written. A measurement, not a check: run it on
/// a quiet host in release, its storage on a filesystem that reads directly (O169)
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of a paced walk's faults, printed rather than judged"]
async fn what_a_paced_walks_reads_fault() -> Result<(), TestError> {
    // the table's size, the arms and their order, and what each line carries
    let mebibytes: usize = std::env::var("SHOAL_READ_FAULTS_MIB").ok().and_then(|text| text.parse().ok()).unwrap_or(1024);
    let round: u64 = std::env::var("SHOAL_READ_FAULTS_ROUND").ok().and_then(|text| text.parse().ok()).unwrap_or(1);
    let side = std::env::var("SHOAL_READ_FAULTS_SIDE").unwrap_or_default();
    let mut arms: Vec<String> = std::env::var("SHOAL_READ_FAULTS_ARMS")
        .unwrap_or_else(|_| "walk,kept-none,partitions,partitions-1".to_owned())
        .split(',')
        .map(|arm| arm.trim().to_owned())
        .filter(|arm| !arm.is_empty())
        .collect();
    // the paces each arm runs at, the product's and its device's share alone
    let mut paces: Vec<String> = std::env::var("SHOAL_READ_FAULTS_PACES")
        .unwrap_or_else(|_| "product,share".to_owned())
        .split(',')
        .map(|pace| pace.trim().to_owned())
        .filter(|pace| !pace.is_empty())
        .collect();
    if round % 2 == 0 {
        arms.reverse();
        paces.reverse();
    }
    // kibibyte rows, the table's mebibytes over the hot tablets
    let rows_a_tablet = (mebibytes * 1024 / HOT).max(1);
    // the four shards' table, and the one shard's when an arm reads it
    let dir = storage_dir()?;
    let rows = load(&dir, 4, rows_a_tablet).await?;
    let single = if arms.iter().any(|arm| arm == "partitions-1") {
        let single = storage_dir()?;
        load(&single, 1, rows_a_tablet).await?;
        Some(single)
    } else {
        None
    };
    println!("| Arm | Pace | Seconds | MiB read | Busy, µs a MiB | Pace waits, µs a MiB | Shards' minor faults a MiB | Scan pages |");
    println!("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |");
    let mut lines = Vec::new();
    for pace in &paces {
        for name in &arms {
            let (dir, cores) = match (name.as_str(), &single) {
                ("partitions-1", Some(single)) => (single, 1),
                _ => (&dir, 4),
            };
            lines.push(arm(name, pace, dir, cores, rows).await?);
        }
    }
    let allocator = if choice() == SYSTEM { "system" } else { "mimalloc" };
    let purge = std::env::var("MIMALLOC_PURGE_DELAY").unwrap_or_default();
    let mut out = std::env::var("SHOAL_READ_FAULTS_OUT")
        .ok()
        .map(|path| std::fs::OpenOptions::new().create(true).append(true).open(path))
        .transpose()?;
    for mut line in lines {
        line["round"] = json!(round);
        line["side"] = json!(side);
        line["mebibytes"] = json!(mebibytes);
        line["allocator"] = json!(allocator);
        line["load"] = json!(std::env::var("SHOAL_READ_FAULTS_LOAD").unwrap_or_else(|_| "tablets".to_owned()));
        line["purge_delay"] = json!(purge);
        eprintln!("{line}");
        if let Some(out) = out.as_mut() {
            writeln!(out, "{line}")?;
        }
    }
    Ok(())
}
