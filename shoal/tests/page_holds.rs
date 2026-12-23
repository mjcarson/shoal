//! What a scan's page of one large partition holds its shard for, seen as the tail of a resident get
//! on the same shard, and what the shard's thread was doing over each get that took past a
//! millisecond ([Resolved #375](../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
//!
//! A timing, printed and judged by nobody, run on its own in release. Its binary picks its allocator
//! at its first allocation, the system's or mimalloc, as a deployed node runs it, so the same run can
//! be read on both:
//!
//! `SHOAL_PAGE_HOLD_DIR=/optane/i375 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=100 taskset -c 8-14 cargo test --release -p shoal --test page_holds -- --ignored --nocapture`
//!
//! Its arms are named by the environment: `PAGE_HOLD_SIZES` (MiB, `64`), `PAGE_HOLD_BOUNDS` (the
//! record bound in KiB, `1024`), `PAGE_HOLD_PATHS` (`walk`, an admin walk's whole page at a budget
//! that holds it, `client`, a client's scan pages at the default budget, and `get`, gets of one line
//! of four such partitions in turn on a shard whose rows hold one, each get loading every piece of its
//! partition again, O165's, and `cut`, a cluster of one's backups of four such partitions one after
//! another, each cutting its group's snapshot, at each wire `PAGE_HOLD_CUT_WIRES` names in turn, `23`
//! folding a partition in pieces into one record and `24` carrying its pieces, O166's, and `merge`, a cluster
//! of one's merges of one-line updates to such a partition one after another, each side `PAGE_HOLD_MERGE_SIDES`
//! names in turn, `whole` rewriting every piece and `pieces` only the one the update lands in, O167's, and `overlay`,
//! the `get` path's partitions with a line written over each one's archive unread before its get, so every get
//! merges its pieces under that line, O201's, and `insert`, the `get` path's partitions each got one line of, which
//! holds it in place in pieces, then inserted one line, which deserializes it, O227's, and `chain`, the `get` path
//! with a line merged as a fragment over each partition's pieces before the run, so every get reads its pieces and
//! the fragment over them, O228's), `PAGE_HOLD_KEEP` (a
//! walk's pages' bytes kept until the gets end), `PAGE_HOLD_PIN` (every thread but the node's own
//! moved off the shard's cpu), `PAGE_HOLD_POLL_BUDGETS` (the scans' poll budgets in µs, each arm but
//! `cut` and `merge` run at each in turn, `0` for the scan queue's timer alone, the node's default
//! unless named, O224's), `PAGE_HOLD_SECS` (how long the gets run beside the pages, `8`) and
//! `PAGE_HOLD_EXCLUDE_CORES` (the physical cores the shard keeps off, which places it: a `taskset`
//! does not, since an executor pins itself wherever its node's conf says). `PAGE_HOLD_TRACE` has each
//! arm run `sudo -n bpftrace` on the shard's own thread alone, which names the thread that ran on its
//! cpu just before the shard had it back after waiting past 0.3 ms.
//!
//! Since [item 471](../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)
//! each arm records its pages' merge and task polls past 100 µs over its window beside them
//! (`faults::record_long_polls`), split by the wall into the parts their work ran, and sets each beside
//! the get in flight across its end on the same monotonic clock: whether a get waited for it, and for
//! how long. Since [O225](../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)
//! a merge's look at a record is two parts, its validation (`validate`) and the rest, its count of the
//! record's live rows (`look`).

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::server::conf::Conf;
use shoal::server::faults::{self, LongPoll, PollPart, PolledKind};
use shoal::server::shard::walk::WalkAsk;
use shoal::shared::identity::TableId;
use shoal::shared::placement::tablet_of;
use shoal::shared::protocol::admin::WalkClass;
use shoal::shared::protocol::stats::{PollFigures, ScanFigures, WalkClassFigures};
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::FileSystem;
use shoal::tables::PersistentSortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable};
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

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

/// The allocator this binary's allocations go to, read from `SHOAL_PAGE_HOLD_ALLOCATOR` at the first
/// of them and the same for every one after it
fn choice() -> u8 {
    // chosen already: one load
    let chosen = CHOICE.load(Ordering::Relaxed);
    if chosen != 0 {
        return chosen;
    }
    // SAFETY: the name is a nul-terminated literal, and getenv reads the environment, allocating
    // nothing, so it may be called from inside an allocation
    let named = unsafe { libc::getenv(c"SHOAL_PAGE_HOLD_ALLOCATOR".as_ptr()) };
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

/// A line of a document: a sorted table whose partitions grow past a record's bound
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "HoldsDb")]
pub struct Line {
    /// The document the line belongs to
    #[shoal(partition)]
    pub doc: String,
    /// Where the line falls in its document, zero padded so it sorts as its number
    #[shoal(sort)]
    pub seq: String,
    /// What the line holds
    #[shoal(update)]
    pub body: String,
}

/// A schema of one sorted table
#[db]
pub struct HoldsDb {
    /// The documents' lines
    pub lines: PersistentSortedTable<Line, FileSystem>,
}

/// The client this database is spoken to with
type Client = shoal::client::Shoal<HoldsDbClient>;

/// A line of a document
///
/// # Arguments
///
/// * `doc` - The document
/// * `seq` - Where it falls
/// * `body` - What it holds
fn line(doc: &str, seq: usize, body: &str) -> Line {
    Line {
        doc: doc.to_owned(),
        seq: format!("{seq:06}"),
        body: body.to_owned(),
    }
}

/// A body of a line, about 400 bytes
///
/// # Arguments
///
/// * `tag` - What the body says it is
fn body(tag: &str) -> String {
    format!("{tag}:{}", "b".repeat(400))
}

/// A document's partition key, as its map names it
///
/// # Arguments
///
/// * `doc` - The document
fn key_of(doc: &str) -> u64 {
    // any line of it names its partition
    line(doc, 0, "").get_partition_key()
}

/// Write lines a hundred to a bundle, each bundle answered before the next
///
/// # Arguments
///
/// * `client` - The client to write through
/// * `lines` - The lines
async fn write_lines(client: &Client, lines: Vec<Line>) -> Result<(), TestError> {
    for chunk in lines.chunks(100) {
        let mut query = client.query();
        for line in chunk {
            query = query.add(line.clone());
        }
        let mut stream = client.send(query).await?;
        while stream.next().await?.is_some() {}
    }
    Ok(())
}

/// One shard, a record bound, chains of three fragments, an archive pass with no wait, and storage
/// where `SHOAL_PAGE_HOLD_DIR` names
///
/// # Arguments
///
/// * `temp_dir` - The server's storage directory
/// * `bound` - The most bytes a merge writes in one record
/// * `scan_memory` - The node's scan budget, its default where none
/// * `mebibytes` - The large partition's size, which the node's memory is sized past
fn conf(temp_dir: &tempfile::TempDir, bound: usize, scan_memory: Option<usize>, mebibytes: usize) -> Conf {
    // a single shard, so every partition is in one map and one merge writes it
    let mut conf = utils::build_single_shard_config(temp_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput
        .clone()
        .max_record_bytes(bound)
        .fragment_max_chain(3)
        .archive_pass_interval(Duration::ZERO);
    // room for the cell's rows and every page's bytes, so no eviction runs beside the gets, and for
    // a partition of a gibibyte resident as it is written, three times its bytes (O164)
    conf.resources.memory = (2usize << 30).max(mebibytes.saturating_mul(3) << 20);
    conf.resources.scan_memory = scan_memory;
    // the physical cores its shard keeps off, which places it: a node of one shard takes the first
    // core left, and core 0's other thread is where europa's own node pins its object executor
    conf.resources.exclude_cores = std::env::var("PAGE_HOLD_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // or else the cores nothing else pins (item 472)
    utils::place_timing(&mut conf);
    conf
}

/// A directory for a server's storage, under `SHOAL_PAGE_HOLD_DIR` or cargo's own
fn storage_dir() -> Result<tempfile::TempDir, TestError> {
    // a filesystem that reads directly, as a node's roots are, where one is named
    match std::env::var("SHOAL_PAGE_HOLD_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            Ok(tempfile::TempDir::new_in(dir)?)
        }
        Err(_) => Ok(utils::test_dir()),
    }
}

/// Start a server, give its start's merge and the passes behind it a moment, and stop it
///
/// # Arguments
///
/// * `conf` - The server's settings
async fn cycle(conf: &Conf) -> Result<(), TestError> {
    let (_client, pool) = utils::start_with_conf::<HoldsDb>(conf.clone()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop(pool).await
}

/// Stop a server and let its port go
///
/// # Arguments
///
/// * `pool` - The server
async fn stop(pool: ShoalPool<HoldsDb>) -> Result<(), TestError> {
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// The monotonic clock, in nanoseconds, which bpftrace's `nsecs` reads too
fn now_ns() -> u64 {
    let mut spec = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: the clock is one every Linux has, and the call writes the struct it is handed alone
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut spec) };
    // a monotonic clock is never negative
    u64::try_from(spec.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(spec.tv_nsec).unwrap_or(0)
}

/// What the kernel has counted of one thread
#[derive(Debug, Clone, Copy, Default)]
struct Counters {
    /// Its time on a cpu, in nanoseconds
    on_cpu_ns: u64,
    /// Its time runnable and waiting for a cpu, in nanoseconds
    queued_ns: u64,
    /// Its minor page faults
    minflt: u64,
    /// Its major page faults
    majflt: u64,
    /// Its time in user mode, in clock ticks
    utime: u64,
    /// Its time in the kernel, in clock ticks
    stime: u64,
    /// The cpu it last ran on
    cpu: u32,
}

/// One thread's files under `/proc`, kept open so each read of them is one `pread` a file
struct ThreadFiles {
    /// The thread's id
    tid: i32,
    /// Its name
    name: String,
    /// Its `stat`: faults, times by mode, and its last cpu
    stat: File,
    /// Its `schedstat`: its time on a cpu and waiting for one
    schedstat: File,
}

impl ThreadFiles {
    /// A thread's files, or none for a thread that ended
    ///
    /// # Arguments
    ///
    /// * `tid` - The thread
    fn open(tid: i32) -> Option<Self> {
        // each of its files, which are gone once it ends
        let dir = format!("/proc/self/task/{tid}");
        let name = std::fs::read_to_string(format!("{dir}/comm")).ok()?.trim().to_owned();
        let stat = File::open(format!("{dir}/stat")).ok()?;
        let schedstat = File::open(format!("{dir}/schedstat")).ok()?;
        Some(ThreadFiles {
            tid,
            name,
            stat,
            schedstat,
        })
    }

    /// The thread's counters now, or none if it ended
    ///
    /// # Arguments
    ///
    /// * `buffer` - Room to read each file into
    fn read(&self, buffer: &mut [u8]) -> Option<Counters> {
        // schedstat, then stat, each read again from its start
        let read = self.schedstat.read_at(buffer, 0).ok()?;
        let schedstat = std::str::from_utf8(&buffer[..read]).ok()?.to_owned();
        let read = self.stat.read_at(buffer, 0).ok()?;
        let stat = std::str::from_utf8(&buffer[..read]).ok()?;
        Some(parse_counters(stat, &schedstat)?.1)
    }
}

/// A thread's name and counters from its `stat` and its `schedstat`
///
/// # Arguments
///
/// * `stat` - Its `stat`: faults, times by mode, its last cpu
/// * `schedstat` - Its `schedstat`: its time on a cpu and waiting for one
fn parse_counters(stat: &str, schedstat: &str) -> Option<(String, Counters)> {
    // schedstat: time on a cpu, time waiting for one, timeslices
    let mut fields = schedstat.split_ascii_whitespace();
    let on_cpu_ns = fields.next()?.parse().ok()?;
    let queued_ns = fields.next()?.parse().ok()?;
    // stat: its name between its parentheses, then its fields from the third
    let (open, close) = (stat.find('(')?, stat.rfind(')')?);
    let name = stat[open + 1..close].to_owned();
    let fields: Vec<&str> = stat[close + 1..].split_ascii_whitespace().collect();
    let field = |number: usize| -> Option<u64> { fields.get(number - 3)?.parse().ok() };
    let counters = Counters {
        on_cpu_ns,
        queued_ns,
        minflt: field(10)?,
        majflt: field(12)?,
        utime: field(14)?,
        stime: field(15)?,
        cpu: u32::try_from(field(39)?).ok()?,
    };
    Some((name, counters))
}

/// Every thread of every other process now, its process, its name and its counters, read from
/// `/proc`, which any user may read: what else may have held the shard's cpu
fn foreign_threads() -> HashMap<i32, (i32, String, Counters)> {
    let own = i32::try_from(std::process::id()).unwrap_or(0);
    let mut threads = HashMap::new();
    let Ok(processes) = std::fs::read_dir("/proc") else {
        return threads;
    };
    for process in processes.flatten() {
        // a process's directory is its id; this process's own threads are swept apart
        let Some(pid) = process.file_name().to_str().and_then(|name| name.parse::<i32>().ok()) else {
            continue;
        };
        if pid == own {
            continue;
        }
        let Ok(tasks) = std::fs::read_dir(process.path().join("task")) else {
            continue;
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
            if let Some((name, counters)) = parse_counters(&stat, &schedstat) {
                threads.insert(tid, (pid, name, counters));
            }
        }
    }
    threads
}

/// A thread's voluntary and involuntary context switches so far
///
/// # Arguments
///
/// * `tid` - The thread
fn switches(tid: i32) -> (u64, u64) {
    // its status's two lines, or nothing for a thread that ended
    let Ok(status) = std::fs::read_to_string(format!("/proc/self/task/{tid}/status")) else {
        return (0, 0);
    };
    let count = |name: &str| -> u64 {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|rest| rest.trim().parse().ok())
            .unwrap_or(0)
    };
    (count("voluntary_ctxt_switches:"), count("nonvoluntary_ctxt_switches:"))
}

/// The cpus a thread may run on
///
/// # Arguments
///
/// * `tid` - The thread, zero for the caller
fn affinity(tid: i32) -> Vec<usize> {
    // SAFETY: a zeroed cpu_set_t is the empty set, a valid value of a plain C struct
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: the size and the pointer are of a set that lives across the call, which writes it alone
    let read = unsafe { libc::sched_getaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &mut set) };
    if read != 0 {
        return Vec::new();
    }
    // SAFETY: each index is below the set's size, and the set was filled by the kernel
    (0..libc::CPU_SETSIZE as usize).filter(|cpu| unsafe { libc::CPU_ISSET(*cpu, &set) }).collect()
}

/// Let a thread run only on some cpus
///
/// # Arguments
///
/// * `tid` - The thread, zero for the caller
/// * `cpus` - The cpus
fn set_affinity(tid: i32, cpus: &[usize]) {
    // SAFETY: a zeroed cpu_set_t is the empty set, a valid value of a plain C struct
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    for cpu in cpus {
        // SAFETY: a cpu this process may run on is below the set's size
        unsafe { libc::CPU_SET(*cpu, &mut set) };
    }
    // SAFETY: the size and the pointer are of a set that lives across the call, which reads it alone;
    // a thread that ended is refused, which is nothing to this timing
    unsafe { libc::sched_setaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &set) };
}

/// Every thread of this process now
fn tids() -> Vec<i32> {
    // each entry of the process's task directory is a thread's id
    std::fs::read_dir("/proc/self/task")
        .map(|tasks| {
            tasks
                .flatten()
                .filter_map(|task| task.file_name().to_str().and_then(|name| name.parse().ok()))
                .collect()
        })
        .unwrap_or_default()
}

/// The shard's thread and the cpu it is pinned to: of the node's executors pinned to one cpu, the
/// one that has spent the most time on it
fn shard_thread() -> Option<(i32, usize)> {
    let mut buffer = [0u8; 1024];
    tids()
        .into_iter()
        .filter_map(|tid| {
            let files = ThreadFiles::open(tid)?;
            // a glommio executor of the node's, pinned to one cpu
            let cpus = affinity(tid);
            if !files.name.starts_with("unnamed-") || cpus.len() != 1 {
                return None;
            }
            Some((files.read(&mut buffer)?.on_cpu_ns, tid, cpus[0]))
        })
        .max()
        .map(|(_, tid, cpu)| (tid, cpu))
}

/// Move every thread that may run on the shard's cpu and on others off it, so the test's own client,
/// runtime and sampler never take the shard's cpu; the node's threads pinned to it stay
///
/// # Arguments
///
/// * `cpu` - The shard's cpu
fn pin_off(cpu: usize) {
    for tid in tids() {
        // a thread pinned to the shard's cpu alone is the node's, and stays
        let cpus = affinity(tid);
        if cpus.len() > 1 && cpus.contains(&cpu) {
            let others: Vec<usize> = cpus.into_iter().filter(|other| *other != cpu).collect();
            set_affinity(tid, &others);
        }
    }
}

/// What the sampler read: the shard's thread every tenth of a millisecond, and every thread of the
/// process about every millisecond
#[derive(Default)]
struct Samples {
    /// The shard's counters, by when they were read
    shard: Vec<(u64, Counters)>,
    /// Every thread's counters, by when the sweep read them
    sweeps: Vec<(u64, Vec<(i32, Counters)>)>,
    /// Each thread's name
    names: HashMap<i32, String>,
    /// The shard's thread, which no sweep counts among the others on its cpu
    shard_tid: i32,
    /// Every other process's threads, by when the sweep read them, about every quarter second
    foreign: Vec<(u64, HashMap<i32, (i32, String, Counters)>)>,
}

/// Read the shard's thread every tenth of a millisecond and every thread about every millisecond,
/// on a thread of its own off the shard's cpu, until told to stop
///
/// # Arguments
///
/// * `shard` - The shard's thread
/// * `shard_cpu` - Its cpu, which the sampler keeps off
/// * `stop` - Set once the sampler should stop
fn sample(shard: i32, shard_cpu: usize, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<Samples> {
    std::thread::spawn(move || {
        // off the shard's cpu, so it never takes the time it measures
        let cpus: Vec<usize> = affinity(0).into_iter().filter(|cpu| *cpu != shard_cpu).collect();
        if let Some(last) = cpus.last() {
            set_affinity(0, &[*last]);
        }
        let mut samples = Samples {
            shard_tid: shard,
            ..Samples::default()
        };
        let mut buffer = [0u8; 1024];
        let Some(shard) = ThreadFiles::open(shard) else {
            return samples;
        };
        let mut threads: Vec<ThreadFiles> = Vec::new();
        let mut round = 0u64;
        let mut foreign_at = 0u64;
        while !stop.load(Ordering::Relaxed) {
            // every other process's threads, about every quarter second
            if now_ns() >= foreign_at {
                let at = now_ns();
                samples.foreign.push((at, foreign_threads()));
                foreign_at = at + 250_000_000;
            }
            // the shard's thread, every round
            if let Some(counters) = shard.read(&mut buffer) {
                samples.shard.push((now_ns(), counters));
            }
            // every thread, every tenth round, the list read again every thousandth for threads begun
            if round % 1_000 == 0 {
                threads = tids().into_iter().filter_map(ThreadFiles::open).collect();
                for files in &threads {
                    samples.names.insert(files.tid, files.name.clone());
                }
            }
            if round % 10 == 0 {
                let at = now_ns();
                let sweep = threads
                    .iter()
                    .filter_map(|files| Some((files.tid, files.read(&mut buffer)?)))
                    .collect();
                samples.sweeps.push((at, sweep));
            }
            round += 1;
            std::thread::sleep(Duration::from_micros(100));
        }
        samples
    })
}

/// The scheduler's view of the shard's thread: each time it waited past 0.3 ms for its cpu, once woken
/// or once switched out runnable (a state of 0, or `TASK_REPORT_MAX`, 256, for a preemption), and the
/// thread that ran just before it had its cpu back. Its probes name the shard's thread alone, and it
/// ends on its own once the arm's windows have passed
const TRACE: &str = r#"
tracepoint:sched:sched_wakeup /args.pid == $1/ { @since = nsecs; @why = 1; }
tracepoint:sched:sched_switch /args.prev_pid == $1 && (args.prev_state == 0 || args.prev_state >= 256)/ { @since = nsecs; @why = 2; }
tracepoint:sched:sched_switch /args.next_pid == $1/ {
  if (@since > 0 && nsecs - @since > 300000) {
    printf("wait %llu %llu %d %s %d\n", @since, (nsecs - @since) / 1000, @why, args.prev_comm, args.prev_pid);
  }
  @since = 0;
}
interval:s:1 { @left = @left + 1; if (@left > $2) { exit(); } }
END { clear(@since); clear(@why); clear(@left); }
"#;

/// The tracer of an arm's shard, and where its lines go
struct Tracer {
    /// The `sudo` that runs it, which ends with it
    child: std::process::Child,
    /// Its output
    path: std::path::PathBuf,
}

/// One wait of the shard's thread for its cpu that the tracer saw
#[derive(Debug, Clone)]
struct Wait {
    /// When it began waiting, on the monotonic clock
    since: u64,
    /// How long it waited, in microseconds
    micros: u64,
    /// Whether it was woken, rather than preempted, as it began
    woken: bool,
    /// The thread that ran on its cpu just before it had it back, and its id
    holder: String,
}

/// Start tracing the shard's thread for as long as an arm's windows take, if the run asks
///
/// # Arguments
///
/// * `shard` - The shard's thread
/// * `secs` - How long to trace, in seconds
/// * `dir` - Where its output goes
fn trace(shard: i32, secs: u64, dir: &std::path::Path) -> Option<Tracer> {
    // only when the run asks, since it runs as root
    std::env::var("PAGE_HOLD_TRACE").ok()?;
    let path = dir.join(format!("trace-{shard}.txt"));
    let out = File::create(&path).ok()?;
    let child = std::process::Command::new("sudo")
        .args(["-n", "bpftrace", "-q", "-e", TRACE, &shard.to_string(), &secs.to_string()])
        .stdout(out)
        .stderr(std::process::Stdio::null())
        .spawn()
        .ok()?;
    // its probes attached before anything it should see
    std::thread::sleep(Duration::from_secs(3));
    Some(Tracer { child, path })
}

impl Tracer {
    /// Wait for the tracer to end, and read what it saw
    fn finish(mut self) -> Vec<Wait> {
        // it ends on its own once its time has passed
        let _ = self.child.wait();
        let text = std::fs::read_to_string(&self.path).unwrap_or_default();
        text.lines()
            .filter_map(|line| {
                // `wait <since> <micros> <why> <comm> <tid>`, the name perhaps holding spaces
                let fields: Vec<&str> = line.split_ascii_whitespace().collect();
                if fields.len() < 6 || fields[0] != "wait" {
                    return None;
                }
                let name = fields[4..fields.len() - 1].join(" ");
                Some(Wait {
                    since: fields[1].parse().ok()?,
                    micros: fields[2].parse().ok()?,
                    woken: fields[3] == "1",
                    holder: format!("{name}:{}", fields[fields.len() - 1]),
                })
            })
            .collect()
    }
}

/// The waits the tracer saw over a get, each as its holder and how long, and whether woken or
/// preempted
///
/// # Arguments
///
/// * `waits` - Every wait the tracer saw
/// * `get` - The get
fn traced(waits: &[Wait], get: &Get) -> String {
    // every wait that overlapped the get
    let over: Vec<String> = waits
        .iter()
        .filter(|wait| wait.since < get.end && wait.since + wait.micros * 1_000 > get.start)
        .map(|wait| format!("{} µs {} behind {}", wait.micros, if wait.woken { "woken" } else { "preempted" }, wait.holder))
        .collect();
    over.join(", ")
}

/// One get, by when it began and ended on the monotonic clock
#[derive(Debug, Clone, Copy)]
struct Get {
    /// When it was sent
    start: u64,
    /// When its answer was in
    end: u64,
}

impl Get {
    /// How long it took, in microseconds
    fn micros(&self) -> u64 {
        (self.end - self.start) / 1_000
    }
}

/// Get a resident partition's first line one get after another for a while, timing each
///
/// # Arguments
///
/// * `client` - The client
/// * `doc` - The resident document
/// * `secs` - How long
async fn time_gets(client: &Client, doc: &str, secs: u64) -> Result<Vec<Get>, TestError> {
    let until = now_ns() + secs * 1_000_000_000;
    let mut gets = Vec::new();
    while now_ns() < until {
        let start = now_ns();
        client.send_one(LineGet::new(vec![doc.to_owned()]).limit(1)).await?;
        gets.push(Get { start, end: now_ns() });
    }
    Ok(gets)
}

/// The gets' latencies' quantile, in microseconds
///
/// # Arguments
///
/// * `gets` - The gets
/// * `quantile` - The quantile, from zero to one
fn quantile(gets: &[Get], quantile: f64) -> u64 {
    // the nearest rank of the sorted latencies, or nothing for no gets
    let mut sorted: Vec<u64> = gets.iter().map(Get::micros).collect();
    if sorted.is_empty() {
        return 0;
    }
    sorted.sort_unstable();
    // a rank within the list, rounded
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
    let rank = ((sorted.len() as f64 - 1.0) * quantile).round() as usize;
    sorted[rank]
}

/// How many gets took longer than a bound, in microseconds
///
/// # Arguments
///
/// * `gets` - The gets
/// * `micros` - The bound
fn past(gets: &[Get], micros: u64) -> usize {
    gets.iter().filter(|get| get.micros() > micros).count()
}

/// What the shard's thread did over a get, from the samples either side of it
#[derive(Debug, Default, Clone)]
struct Attributed {
    /// The get's latency, in microseconds
    micros: u64,
    /// When it began, on the monotonic clock
    start: u64,
    /// The span the samples either side of it cover, in microseconds
    span_us: u64,
    /// The shard's time on its cpu in that span, in microseconds
    on_cpu_us: u64,
    /// Its time waiting for its cpu, in microseconds
    queued_us: u64,
    /// Its time neither, asleep or blocked, in microseconds
    asleep_us: u64,
    /// Its minor page faults
    minflt: u64,
    /// Its major page faults
    majflt: u64,
    /// Every other thread of this process that ran on the shard's cpu about then, and for how long,
    /// in microseconds
    others: Vec<(String, u64)>,
    /// Every thread of another process that ran on the shard's cpu across the quarter seconds about
    /// the get, and for how long, in microseconds
    foreign: Vec<(String, u64)>,
    /// The span those quarter seconds cover, in milliseconds
    foreign_span_ms: u64,
}

/// The shard's counters at or before a time, and at or after another, and when each was read
///
/// # Arguments
///
/// * `samples` - The shard's samples, in the order they were read
/// * `from` - The earlier time
/// * `to` - The later time
fn around<T>(samples: &[(u64, T)], from: u64, to: u64) -> Option<(&(u64, T), &(u64, T))> {
    // the last read at or before the start, and the first at or after the end
    let before = samples.partition_point(|(at, _)| *at <= from).checked_sub(1)?;
    let after = samples.partition_point(|(at, _)| *at < to);
    Some((&samples[before], samples.get(after)?))
}

/// The threads of other processes that ran on a cpu between two sweeps, by name and process, and for
/// how long in microseconds, the longest first: those whose last cpu was it at either sweep
///
/// # Arguments
///
/// * `first` - The earlier sweep
/// * `last` - The later
/// * `cpu` - The cpu
fn on_cpu(
    first: &HashMap<i32, (i32, String, Counters)>,
    last: &HashMap<i32, (i32, String, Counters)>,
    cpu: usize,
) -> Vec<(String, u64)> {
    let mut ran: Vec<(String, u64)> = last
        .iter()
        .filter_map(|(tid, (pid, name, end))| {
            // a thread begun between the sweeps counts from nothing
            let begin = first.get(tid).map_or(Counters::default(), |(_, _, begin)| *begin);
            let ran = end.on_cpu_ns.saturating_sub(begin.on_cpu_ns) / 1_000;
            let there = end.cpu as usize == cpu || (first.contains_key(tid) && begin.cpu as usize == cpu);
            (ran > 0 && there).then(|| (format!("{name}:{pid}/{tid}"), ran))
        })
        .collect();
    ran.sort_by_key(|(_, ran)| std::cmp::Reverse(*ran));
    ran.truncate(6);
    ran
}

/// What the shard's thread did over a get
///
/// # Arguments
///
/// * `samples` - What the sampler read
/// * `cpu` - The shard's cpu
/// * `get` - The get
fn attribute(samples: &Samples, cpu: usize, get: &Get) -> Option<Attributed> {
    // the shard alone, at a tenth of a millisecond
    let ((before_at, before), (after_at, after)) = around(&samples.shard, get.start, get.end)?;
    let span_us = (after_at - before_at) / 1_000;
    let on_cpu_us = (after.on_cpu_ns - before.on_cpu_ns) / 1_000;
    let queued_us = (after.queued_ns - before.queued_ns) / 1_000;
    // every other thread that ran on its cpu across the sweeps either side
    let mut others = Vec::new();
    if let Some(((_, first), (_, last))) = around(&samples.sweeps, get.start, get.end) {
        for (tid, end) in last {
            let Some((_, begin)) = first.iter().find(|(other, _)| other == tid) else {
                continue;
            };
            let ran = (end.on_cpu_ns - begin.on_cpu_ns) / 1_000;
            let on_its_cpu = end.cpu as usize == cpu || begin.cpu as usize == cpu;
            if ran > 0 && on_its_cpu && *tid != samples.shard_tid {
                let name = samples.names.get(tid).cloned().unwrap_or_default();
                others.push((format!("{name}:{tid}"), ran));
            }
        }
    }
    // and every other process's that ran on its cpu across the quarter seconds either side
    let (foreign, foreign_span_ms) = match around(&samples.foreign, get.start, get.end) {
        Some(((first_at, first), (last_at, last))) => (on_cpu(first, last, cpu), (last_at - first_at) / 1_000_000),
        None => (Vec::new(), 0),
    };
    Some(Attributed {
        foreign,
        foreign_span_ms,
        micros: get.micros(),
        start: get.start,
        span_us,
        on_cpu_us,
        queued_us,
        asleep_us: span_us.saturating_sub(on_cpu_us + queued_us),
        minflt: after.minflt - before.minflt,
        majflt: after.majflt - before.majflt,
        others,
    })
}

/// What the shard's thread did across the pages, summed: its time on its cpu and waiting for it, its
/// faults, its times by mode and its switches
#[derive(Debug, Default, Clone, Copy)]
struct PageCost {
    /// Pages read
    pages: u64,
    /// The shard's time on its cpu, in microseconds
    on_cpu_us: u64,
    /// Its time waiting for its cpu, in microseconds
    queued_us: u64,
    /// Its minor faults
    minflt: u64,
    /// Its major faults
    majflt: u64,
    /// Its time in user mode, in clock ticks
    utime: u64,
    /// Its time in the kernel, in clock ticks
    stime: u64,
    /// Its voluntary switches
    voluntary: u64,
    /// Its involuntary switches
    involuntary: u64,
}

impl PageCost {
    /// Add what the shard did between two readings of it to the sum
    ///
    /// # Arguments
    ///
    /// * `pages` - The pages read between them
    /// * `before` - Its counters and switches before
    /// * `after` - Its counters and switches after
    fn add(&mut self, pages: u64, before: (Counters, (u64, u64)), after: (Counters, (u64, u64))) {
        // every figure the later reading less the earlier
        self.pages += pages;
        self.on_cpu_us += (after.0.on_cpu_ns - before.0.on_cpu_ns) / 1_000;
        self.queued_us += (after.0.queued_ns - before.0.queued_ns) / 1_000;
        self.minflt += after.0.minflt - before.0.minflt;
        self.majflt += after.0.majflt - before.0.majflt;
        self.utime += after.0.utime - before.0.utime;
        self.stime += after.0.stime - before.0.stime;
        self.voluntary += after.1 .0 - before.1 .0;
        self.involuntary += after.1 .1 - before.1 .1;
    }

    /// A figure a page, to one decimal
    ///
    /// # Arguments
    ///
    /// * `figure` - The figure summed over the pages
    fn per_page(&self, figure: u64) -> String {
        // a page of nothing is nothing
        #[allow(clippy::cast_precision_loss)]
        let each = figure as f64 / self.pages.max(1) as f64;
        format!("{each:.1}")
    }
}

/// The shard's counters and switches now
///
/// # Arguments
///
/// * `shard` - The shard's thread's files
fn reading(shard: &ThreadFiles) -> (Counters, (u64, u64)) {
    let mut buffer = [0u8; 1024];
    (shard.read(&mut buffer).unwrap_or_default(), switches(shard.tid))
}

/// Every shard's walk figures, summed
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<HoldsDb>) -> ScanFigures {
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures =
            serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
        figures.absorb(&shard);
    }
    figures
}

/// What a class's pages held their loop and their shard for between two readings: steps past each
/// bound and the longest, and polls of their merges, readers and tasks past each bound and the longest
///
/// # Arguments
///
/// * `before` - The class's figures before
/// * `after` - Its figures after
fn holds(before: &WalkClassFigures, after: &WalkClassFigures) -> String {
    // each count the later less the earlier, the longest since the node started
    let less = |after: [u64; 3], before: [u64; 3]| -> Vec<u64> { after.iter().zip(before).map(|(after, before)| after - before).collect() };
    let part = |after: &PollFigures, before: &PollFigures| format!("{:?}, longest {} µs", less(after.past, before.past), after.longest_us);
    format!(
        "steps past 0.1/1/10 ms {:?}, longest {} µs; polls past them: merges {}, readers {}, tasks {}",
        less(after.steps_past, before.steps_past),
        after.longest_step_us,
        part(&after.polls.merges, &before.polls.merges),
        part(&after.polls.readers, &before.polls.readers),
        part(&after.polls.tasks, &before.polls.tasks),
    )
}

/// The kinds of a page's work whose long polls an arm records, with the name its rows give each
const POLLED: [(PolledKind, &str); 2] = [(PolledKind::Merge, "merges"), (PolledKind::Task, "tasks")];

/// The long polls of a page's merges and tasks over a window, by the part that held each the most and
/// each part's mean, as item 353 split a capture
/// ([item 471](../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
///
/// # Arguments
///
/// * `label` - The arm's label
/// * `polls` - The long polls recorded over the window
fn print_long_polls(label: &str, polls: &[LongPoll]) {
    for (kind, name) in POLLED {
        let of: Vec<&LongPoll> = polls.iter().filter(|poll| poll.kind == kind).collect();
        if of.is_empty() {
            println!("\n{label}, long polls of its {name}: none recorded");
            continue;
        }
        // how many each part held the most of, and each part's wall summed
        let mut held_by = [0usize; faults::POLL_PARTS];
        let mut walls = [0u64; faults::POLL_PARTS];
        for poll in &of {
            held_by[poll.held_by().index()] += 1;
            for part in PollPart::ALL {
                walls[part.index()] += poll.parts[part.index()];
            }
        }
        let count = of.len() as u64;
        // only the parts that ran in any of them, the rest left out of the row
        let held: Vec<String> = PollPart::ALL
            .iter()
            .filter(|part| held_by[part.index()] > 0)
            .map(|part| format!("{} {}", part.name(), held_by[part.index()]))
            .collect();
        let means: Vec<String> = PollPart::ALL
            .iter()
            .filter(|part| walls[part.index()] > 0)
            .map(|part| format!("{} {}", part.name(), walls[part.index()] / count / 1_000))
            .collect();
        let longest = of.iter().map(|poll| poll.wall_ns).max().unwrap_or(0) / 1_000;
        let wall_us = of.iter().map(|poll| poll.wall_ns).sum::<u64>() / count / 1_000;
        let cpu_us = of.iter().map(|poll| poll.cpu_ns).sum::<u64>() / count / 1_000;
        let faults: u64 = of.iter().map(|poll| poll.kernel.minor_faults + poll.kernel.major_faults).sum();
        let preempted: u64 = of.iter().map(|poll| poll.kernel.involuntary_switches).sum();
        let blocked: u64 = of.iter().map(|poll| poll.kernel.voluntary_switches).sum();
        println!(
            "\n{label}, long polls of its {name}: {} past 100 µs, mean {wall_us} µs by the wall and {cpu_us} µs on its cpu, longest {longest} µs; held most by: {}; mean µs by part: {}; {faults} faults, {preempted} involuntary switches, {blocked} voluntary",
            of.len(),
            held.join(", "),
            means.join(", "),
        );
    }
}

/// Whether a get waited for a page's long polls: for each, the get in flight across its end, which was
/// sent before the poll ended and answered after it, on the same monotonic clock, and how long it had
/// been waiting for the poll by then; and the gets in flight across a long poll's end set beside every
/// other get of the window
/// ([item 471](../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
///
/// A get on the shard's one connection is answered before the next is sent, so at most one is in flight
/// at any time. One sent before the poll began was already waiting when it began; one sent inside it
/// arrived on its socket while the poll held the thread, where nothing preempts it.
///
/// # Arguments
///
/// * `label` - The arm's label
/// * `polls` - The long polls recorded over the window
/// * `gets` - The gets over the same window, in the order they were sent
fn print_waiting(label: &str, polls: &[LongPoll], gets: &[Get]) {
    // the gets in flight across any long poll's end, by their place, whatever the poll's kind
    let mut across = vec![false; gets.len()];
    for (kind, name) in POLLED {
        let mut long = 0usize;
        let mut waiting = 0usize;
        let mut before = 0usize;
        let mut waited: Vec<u64> = Vec::new();
        for poll in polls.iter().filter(|poll| poll.kind == kind) {
            long += 1;
            let end = poll.ended_ns();
            // the last get sent before the poll ended, which is the only one that can be in flight then
            let at = gets.partition_point(|get| get.start < end);
            let Some(place) = at.checked_sub(1) else {
                continue;
            };
            let get = gets[place];
            if get.end <= end {
                continue;
            }
            waiting += 1;
            across[place] = true;
            if get.start < poll.began_ns {
                before += 1;
            }
            // how long it had waited for the poll when the poll ended
            waited.push((end - get.start.max(poll.began_ns)) / 1_000);
        }
        waited.sort_unstable();
        let rank = |quantile: f64| -> u64 {
            // the nearest rank of the sorted waits, or nothing for none
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
            let at = ((waited.len().saturating_sub(1)) as f64 * quantile).round() as usize;
            waited.get(at).copied().unwrap_or(0)
        };
        println!(
            "\n{label}, gets waiting on its {name}' long polls: {waiting} of {long} long polls had a get in flight across their end, {before} of them sent before the poll began; each had waited for the poll {} µs at the median, {} µs at p99, {} µs at most",
            rank(0.5),
            rank(0.99),
            rank(1.0),
        );
    }
    // the gets that were in flight across a long poll's end, beside the rest
    let stuck: Vec<Get> = gets.iter().zip(&across).filter(|(_, across)| **across).map(|(get, _)| *get).collect();
    let rest: Vec<Get> = gets.iter().zip(&across).filter(|(_, across)| !**across).map(|(get, _)| *get).collect();
    println!(
        "\n{label}, gets across a long poll's end: {} gets, p50 {} µs, p99 {} µs, max {} µs; every other get beside: {} gets, p50 {} µs, p99 {} µs, max {} µs",
        stuck.len(),
        quantile(&stuck, 0.5),
        quantile(&stuck, 0.99),
        quantile(&stuck, 1.0),
        rest.len(),
        quantile(&rest, 0.5),
        quantile(&rest, 0.99),
        quantile(&rest, 1.0),
    );
}

/// The arms this run reads, from the environment
struct Arms {
    /// The partitions' sizes, in MiB
    sizes: Vec<usize>,
    /// The record bounds, in KiB
    bounds: Vec<usize>,
    /// The ways the pages are asked: `walk` or `client`, or `get` for a get's loads in their place (O165),
    /// or `cut` for a cluster's snapshot cuts (O166), or `merge` for a cluster's merges of one-line updates
    /// (O167), or `overlay` for gets merging a line written over their partition unread (O201), or `insert` for
    /// one-line inserts into partitions held in place (O227), or `chain` for gets of partitions in pieces with a
    /// fragment over each (O228)
    paths: Vec<String>,
    /// The wire versions a `cut` arm's cluster activates, an arm each in turn (O166)
    cut_wires: Vec<u8>,
    /// Whether each `merge` arm in turn rewrites a partition in pieces whole, as before O167, or only the
    /// pieces its batch lands in
    merge_whole: Vec<bool>,
    /// The scans' poll budgets each arm but `cut` and `merge` runs at in turn, none for the scan
    /// queue's preempt timer alone
    /// ([O224](../../docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short))
    budgets: Vec<Option<Duration>>,
    /// Whether a walk's pages' bytes are kept until the gets end
    keep: bool,
    /// Whether every thread but the node's own is moved off the shard's cpu
    pin: bool,
    /// How long the gets run beside the pages, in seconds
    secs: u64,
}

impl Arms {
    /// The arms the environment names, or the defaults
    fn from_env() -> Self {
        // a list of numbers, or the default
        let numbers = |name: &str, default: usize| -> Vec<usize> {
            std::env::var(name)
                .ok()
                .map(|list| list.split(',').filter_map(|each| each.trim().parse().ok()).collect())
                .unwrap_or_else(|| vec![default])
        };
        let paths = std::env::var("PAGE_HOLD_PATHS")
            .map(|list| list.split(',').map(|each| each.trim().to_owned()).collect())
            .unwrap_or_else(|_| vec!["walk".to_owned(), "client".to_owned()]);
        Arms {
            sizes: numbers("PAGE_HOLD_SIZES", 64),
            bounds: numbers("PAGE_HOLD_BOUNDS", 1024),
            paths,
            cut_wires: std::env::var("PAGE_HOLD_CUT_WIRES")
                .map(|list| list.split(',').filter_map(|each| each.trim().parse().ok()).collect())
                .unwrap_or_else(|_| vec![23, 24, 24, 23]),
            merge_whole: std::env::var("PAGE_HOLD_MERGE_SIDES")
                .map(|list| list.split(',').map(|side| side.trim() == "whole").collect())
                .unwrap_or_else(|_| vec![true, false, false, true]),
            // in microseconds, 0 for none, or the node's own default
            budgets: std::env::var("PAGE_HOLD_POLL_BUDGETS")
                .map(|list| {
                    list.split(',')
                        .filter_map(|each| each.trim().parse::<u64>().ok())
                        .map(|micros| (micros > 0).then(|| Duration::from_micros(micros)))
                        .collect()
                })
                .unwrap_or_else(|_| vec![shoal::server::conf::Scans::default().poll_budget_duration()]),
            keep: std::env::var("PAGE_HOLD_KEEP").is_ok(),
            pin: std::env::var("PAGE_HOLD_PIN").is_ok(),
            secs: std::env::var("PAGE_HOLD_SECS").ok().and_then(|secs| secs.parse().ok()).unwrap_or(8),
        }
    }
}

/// One page of a walk of a document's tablet, as a scan's page is asked through the admin walk
///
/// # Arguments
///
/// * `pool` - The node
/// * `doc` - The document whose tablet is walked
fn walk_page(pool: &ShoalPool<HoldsDb>, doc: &str) -> shoal::server::shard::walk::WalkPage {
    let mut ask = WalkAsk::tablet(TableId::of("Line"), tablet_of(key_of(doc)) as u16);
    ask.class = WalkClass::Scan;
    ask.plan = true;
    match pool.walk(ask) {
        Ok(Ok(page)) => page,
        other => panic!("a page was refused: {other:?}"),
    }
}

/// Print what the shard did over the slowest gets past a millisecond, and how their time split
///
/// # Arguments
///
/// * `label` - The arm and window
/// * `samples` - What the sampler read
/// * `cpu` - The shard's cpu
/// * `gets` - The gets
/// * `waits` - The shard's waits for its cpu the tracer saw, none if it did not run
fn print_slow(label: &str, samples: &Samples, cpu: usize, gets: &[Get], waits: &[Wait]) {
    // every get past a millisecond, attributed, the slowest first
    let mut slow: Vec<(Attributed, String)> = gets
        .iter()
        .filter(|get| get.micros() > 1_000)
        .filter_map(|get| Some((attribute(samples, cpu, get)?, traced(waits, get))))
        .collect();
    slow.sort_by_key(|(slow, _)| std::cmp::Reverse(slow.micros));
    if slow.is_empty() {
        println!("\n{label}: no get past 1 ms");
        return;
    }
    // their time summed: on its cpu, waiting for it, and neither
    let (span, on, queued, asleep, minflt) = slow.iter().fold((0, 0, 0, 0, 0), |sum, (slow, _)| {
        (sum.0 + slow.span_us, sum.1 + slow.on_cpu_us, sum.2 + slow.queued_us, sum.3 + slow.asleep_us, sum.4 + slow.minflt)
    });
    println!(
        "\n{label}: {} gets past 1 ms, over {span} µs sampled: shard on its cpu {on} µs, waiting for it {queued} µs, neither {asleep} µs, {minflt} minor faults",
        slow.len()
    );
    println!("\n| Get µs | Start ns | Span µs | On cpu µs | Waiting µs | Neither µs | Minor faults | Major faults | This process's others on its cpu, µs | Other processes on its cpu, µs in the ms about it | Traced waits |");
    println!("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |");
    for (slow, traced) in slow.iter().take(20) {
        let others: Vec<String> = slow.others.iter().map(|(name, ran)| format!("{name} {ran}")).collect();
        let foreign: Vec<String> = slow.foreign.iter().map(|(name, ran)| format!("{name} {ran}")).collect();
        println!(
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} in {} | {} |",
            slow.micros,
            slow.start,
            slow.span_us,
            slow.on_cpu_us,
            slow.queued_us,
            slow.asleep_us,
            slow.minflt,
            slow.majflt,
            others.join(", "),
            foreign.join(", "),
            slow.foreign_span_ms,
            traced
        );
    }
}

/// Print every other process's threads that ran on the shard's cpu across a window, summed over its
/// sweeps, the busiest first
///
/// # Arguments
///
/// * `label` - The arm and window
/// * `samples` - What the sampler read
/// * `cpu` - The shard's cpu
/// * `from` - When the window began, on the monotonic clock
/// * `to` - When it ended
fn print_foreign(label: &str, samples: &Samples, cpu: usize, from: u64, to: u64) {
    // each pair of sweeps inside the window, what ran on the cpu between them
    let mut ran: HashMap<String, u64> = HashMap::new();
    let inside: Vec<&(u64, HashMap<i32, (i32, String, Counters)>)> =
        samples.foreign.iter().filter(|(at, _)| *at >= from && *at <= to).collect();
    for pair in inside.windows(2) {
        for (name, micros) in on_cpu(&pair[0].1, &pair[1].1, cpu) {
            *ran.entry(name).or_default() += micros;
        }
    }
    let mut ran: Vec<(String, u64)> = ran.into_iter().collect();
    ran.sort_by_key(|(_, micros)| std::cmp::Reverse(*micros));
    let busiest: Vec<String> = ran.iter().take(8).map(|(name, micros)| format!("{name} {micros} µs")).collect();
    println!("\n{label}: other processes on cpu {cpu}: {}", busiest.join(", "));
}

/// Print every wait of the shard's thread past a millisecond the tracer saw, by the thread that held its
/// cpu, the most first
///
/// # Arguments
///
/// * `label` - The arm
/// * `waits` - The waits
fn print_waits(label: &str, waits: &[Wait]) {
    // nothing traced, nothing to say
    if waits.is_empty() {
        return;
    }
    let mut by: HashMap<String, (u64, u64)> = HashMap::new();
    for wait in waits.iter().filter(|wait| wait.micros > 1_000) {
        // the holder's name without its id, so a kworker's many threads read as one
        let name = wait.holder.rsplit_once(':').map_or(wait.holder.as_str(), |(name, _)| name).to_owned();
        let entry = by.entry(name).or_default();
        entry.0 += 1;
        entry.1 = entry.1.max(wait.micros);
    }
    let mut by: Vec<(String, (u64, u64))> = by.into_iter().collect();
    by.sort_by_key(|(_, (count, _))| std::cmp::Reverse(*count));
    let holders: Vec<String> = by.iter().map(|(name, (count, longest))| format!("{name} {count}, longest {longest} µs")).collect();
    println!(
        "\n{label}: {} waits past 0.3 ms traced, {} past 1 ms, behind: {}",
        waits.len(),
        waits.iter().filter(|wait| wait.micros > 1_000).count(),
        holders.join("; ")
    );
}

/// How many large partitions a get's arm takes in turn, each evicted by the next one's load (O165)
const LOADED_PARTITIONS: usize = 4;

/// The partitions the node's shards evicted because their rows passed their own budget
///
/// # Arguments
///
/// * `pool` - The node
fn evicted(pool: &ShoalPool<HoldsDb>) -> u64 {
    use shoal::server::replication::ReadVerb;
    // every shard's count, summed
    pool.read_verb(None, ReadVerb::Evictions)
        .expect("the shards answered")
        .into_iter()
        .map(|answer| answer.expect("a shard's evictions")["budget_partitions"].as_u64().unwrap_or(0))
        .sum()
}

/// The most records any partition of the table is written in, its base and pieces, as its shard's
/// map names them, or `None` from a build whose count of a table's records does not say (O164)
///
/// # Arguments
///
/// * `pool` - The node
fn records_of(pool: &ShoalPool<HoldsDb>) -> Option<u64> {
    use shoal::server::replication::ReplicationVerb;
    let answers = pool.replication_verb(ReplicationVerb::FieldsRecords { table: TableId::of("Line") }).ok()?;
    // the largest any shard's map names; a build before O164 answers no such figure
    answers
        .into_iter()
        .filter_map(|answer| answer.ok()?.get("most_records")?.as_u64())
        .max()
}

/// One arm: a partition of a size in records of a bound, the cell's gets alone and then beside
/// back to back pages asked one way, the shard's thread sampled throughout
///
/// # Arguments
///
/// * `arms` - The run's settings
/// * `mebibytes` - The partition's size
/// * `kibibytes` - Its records' bound
/// * `path` - How its pages are asked, or `get` for gets that load a partition in their place
/// * `budget` - The scans' poll budget, or none for the scan queue's timer alone (O224)
async fn arm(
    arms: &Arms,
    mebibytes: usize,
    kibibytes: usize,
    path: &str,
    budget: Option<Duration>,
) -> Result<(), TestError> {
    // a walk's whole page needs a budget that holds it; a client's pages read at the default
    let scan_memory = (path == "walk").then_some(1 << 30);
    let temp_dir = storage_dir()?;
    let mut conf = conf(&temp_dir, kibibytes << 10, scan_memory, mebibytes);
    // its scans' polls ended past the budget, or at their queue's timer alone (O224)
    conf.scans = conf.scans.clone().poll_budget(budget);
    // a chain's fragments kept over its pieces through the arm: no pass due while it runs, which would fold a chain
    // whose records' archive it gathered (O228)
    if path == "chain" {
        let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
        *throughput = throughput.clone().archive_pass_interval(Duration::from_secs(3600));
    }
    // a get's loads take large partitions in turn, so none is still resident when it is got again
    // (O165), and so do an overlay's merges (O201); a page reads its one
    let docs: Vec<String> = match path {
        "get" | "overlay" | "insert" | "chain" => (0..LOADED_PARTITIONS).map(|at| format!("big{at}")).collect(),
        _ => vec!["big".to_owned()],
    };
    // the large partitions, archived by the next start, and a small one beside them
    let (client, pool) = utils::start_with_conf::<HoldsDb>(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    let lines = mebibytes * (1 << 20) / 420;
    for doc in &docs {
        for chunk in (0..lines).collect::<Vec<_>>().chunks(5_000) {
            write_lines(&client, chunk.iter().map(|seq| line(doc, *seq, &body("big"))).collect()).await?;
        }
    }
    write_lines(&client, (0..50).map(|seq| line("cell", seq, &body("cell"))).collect()).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    // a chain's line written over each large partition's pieces unread, as a log's replay writes one, and merged by
    // the next start as a fragment over them, which every get of the arm then reads under it (O228)
    if path == "chain" {
        let (client, pool) = utils::start_with_conf::<HoldsDb>(conf.clone()).await?;
        faults::blind_sorted_inserts(TableId::of("Line").0, true);
        for doc in &docs {
            write_lines(&client, vec![line(doc, lines, &body("late"))]).await?;
        }
        faults::blind_sorted_inserts(TableId::of("Line").0, false);
        stop(pool).await?;
        cycle(&conf).await?;
    }
    // a get's loads beside the cell run on a shard whose rows hold one large partition and no more,
    // so every load evicts the one before it and the next get of it loads it again (O165)
    let conf = match path {
        "get" | "chain" => {
            let mut conf = conf;
            conf.resources.memory = (mebibytes << 20) * 3 / 2;
            conf
        }
        // an overlay's merged partition is held deserialized, and evicted only once the line written over
        // it is merged into its archive: every line ends its log, which rotates it at the shard's next
        // sweep, and a merge takes it into the one piece it lands in, never a fragment over the pieces,
        // which a get would read folded whole (O201); an insert's partition is held deserialized and evicted so
        // too (O227)
        "overlay" | "insert" => {
            let mut conf = conf;
            conf.resources.memory = (mebibytes << 20) * 3;
            let filesystem = &mut conf.storage.default.filesystem;
            filesystem.latency_sensitive = filesystem.latency_sensitive.clone().intent_log_size(1);
            filesystem.throughput_sensitive = filesystem.throughput_sensitive.clone().fragment_max_chain(0);
            conf
        }
        _ => conf,
    };
    // the cell resident after its first get, its shard found and sampled
    let (client, pool) = utils::start_with_conf::<HoldsDb>(conf.clone()).await?;
    let records = records_of(&pool);
    let client = Arc::new(client);
    client.send_one(LineGet::new(vec!["cell".to_owned()])).await?;
    let (shard, cpu) = shard_thread().expect("the shard's thread");
    if arms.pin {
        pin_off(cpu);
    }
    let tracer = trace(shard, 3 + arms.secs + 4, temp_dir.path());
    let stop_sampling = Arc::new(AtomicBool::new(false));
    let sampler = sample(shard, cpu, stop_sampling.clone());
    let files = ThreadFiles::open(shard).expect("the shard's files");
    // the cell alone
    let alone_from = now_ns();
    let alone = time_gets(&client, "cell", 3).await?;
    let alone_to = now_ns();
    // then beside the pages, the shard's figures read either side, and the pages' long polls recorded
    // by their parts (item 471)
    let figures_before = walks(&pool);
    let evicted_before = evicted(&pool);
    // an overlay's line is written over its partition's archive unread, as a log's replay writes one, where
    // an insert would read the partition first since item 453 (O201)
    if path == "overlay" {
        faults::blind_sorted_inserts(TableId::of("Line").0, true);
    }
    // the gets of an overlay's partitions that took long enough to have merged it, or the inserts that took long
    // enough to have deserialized theirs, past 5 ms
    let mut merged = 0u64;
    faults::record_long_polls(true);
    let beside_from = now_ns();
    let gets = tokio::spawn({
        let (client, secs) = (client.clone(), arms.secs);
        async move { time_gets(&client, "cell", secs).await }
    });
    let until = now_ns() + arms.secs * 1_000_000_000;
    let mut cost = PageCost::default();
    let mut kept = Vec::new();
    while now_ns() < until {
        let before = reading(&files);
        let pages = match path {
            // one whole page of the partition's tablet
            "walk" => {
                let mut page = walk_page(&pool, "big");
                assert!(!page.partitions.is_empty(), "a page handed out nothing");
                // its bytes kept, and its draw let go with the rest of it
                if arms.keep {
                    for partition in &mut page.partitions {
                        kept.push(std::mem::take(&mut partition.bytes));
                        kept.extend(std::mem::take(&mut partition.more));
                    }
                }
                1
            }
            // a get of one line of the next large partition, which loads every piece of it, since the
            // load before it evicted it (O165)
            "get" => {
                let doc = &docs[usize::try_from(cost.pages).unwrap_or(0) % docs.len()];
                let get = LineGet::new(vec![doc.clone()]).sort_keys(vec![format!("{:06}", lines / 2)]);
                let response = client.send_one(get).await?;
                let found = response.access::<Line>()?.map_or(0, |rows| rows.iter().count());
                assert_eq!(found, 1, "a get of one line of {doc}");
                1
            }
            // a get of one line of the next large partition, which reads every piece of it and the fragment over
            // them, since the load before it evicted it (O228)
            "chain" => {
                let doc = &docs[usize::try_from(cost.pages).unwrap_or(0) % docs.len()];
                let get = LineGet::new(vec![doc.clone()]).sort_keys(vec![format!("{:06}", lines / 2)]);
                let asked = std::time::Instant::now();
                let response = client.send_one(get).await?;
                // a get that found its partition still resident took no read, so it is not counted as one
                if asked.elapsed() > Duration::from_millis(5) {
                    merged += 1;
                }
                let found = response.access::<Line>()?.map_or(0, |rows| rows.iter().count());
                assert_eq!(found, 1, "a get of one line of {doc}");
                1
            }
            // a line written over the next large partition's archive while it is evicted, then a get of
            // one of its archived lines, which reads every piece and merges them under the line (O201)
            "overlay" => {
                let round = usize::try_from(cost.pages).unwrap_or(0);
                let doc = &docs[round % docs.len()];
                write_lines(&client, vec![line(doc, lines + round, &body("late"))]).await?;
                let get = LineGet::new(vec![doc.clone()]).sort_keys(vec![format!("{:06}", lines / 2)]);
                let asked = std::time::Instant::now();
                let response = client.send_one(get).await?;
                // a get that found its partition still resident took no read, so it is not counted as a merge
                if asked.elapsed() > Duration::from_millis(5) {
                    merged += 1;
                }
                let found = response.access::<Line>()?.map_or(0, |rows| rows.iter().count());
                assert_eq!(found, 1, "a get of one line of {doc}");
                1
            }
            // a get of one archived line of the next large partition while it is evicted, which holds it in place in
            // pieces, then an insert of one line into it, which deserializes every piece (O227)
            "insert" => {
                let round = usize::try_from(cost.pages).unwrap_or(0);
                let doc = &docs[round % docs.len()];
                let get = LineGet::new(vec![doc.clone()]).sort_keys(vec![format!("{:06}", lines / 2)]);
                let response = client.send_one(get).await?;
                let found = response.access::<Line>()?.map_or(0, |rows| rows.iter().count());
                assert_eq!(found, 1, "a get of one line of {doc}");
                let asked = std::time::Instant::now();
                write_lines(&client, vec![line(doc, lines + round, &body("late"))]).await?;
                // an insert that found its partition still loaded deserialized nothing, so it is not counted
                if asked.elapsed() > Duration::from_millis(5) {
                    merged += 1;
                }
                1
            }
            // a client's scan of the whole table, a page at a time
            _ => {
                let mut scan = client.scan(LineScan::new()).start().await?;
                let mut pages = 0;
                while let Some(page) = scan.next_page().await {
                    page?;
                    pages += 1;
                }
                pages
            }
        };
        cost.add(pages, before, reading(&files));
    }
    let beside = gets.await.expect("the gets' task")?;
    let beside_to = now_ns();
    // the long polls that lay inside the window, read before the recording stops, which clears it
    let long_polls: Vec<LongPoll> = faults::long_polls()
        .into_iter()
        .filter(|poll| poll.began_ns >= beside_from && poll.ended_ns() <= beside_to)
        .collect();
    faults::record_long_polls(false);
    faults::blind_sorted_inserts(TableId::of("Line").0, false);
    let figures_after = walks(&pool);
    let evicted_after = evicted(&pool);
    drop(kept);
    stop_sampling.store(true, Ordering::Relaxed);
    let samples = sampler.join().expect("the sampler");
    let waits = tracer.map(Tracer::finish).unwrap_or_default();
    // the arm's row, its pages' costs, its holds, and its slow gets attributed
    let shape = match kibibytes {
        kibibytes if kibibytes >= 1 << 20 => "one whole record".to_owned(),
        kibibytes => format!("bounded at {kibibytes} KiB"),
    };
    // the scans' poll budget it ran at (O224)
    let budget = match budget {
        Some(budget) => format!("poll budget {} µs", budget.as_micros()),
        None => "timer alone".to_owned(),
    };
    let label = format!("{mebibytes} MiB, {shape}, {path}, {budget}, shard on cpu {cpu}");
    println!(
        "\n| {label} | {} | {} µs, {} µs, {} | {} µs, {} µs | {}, {} in {} s |",
        cost.pages,
        quantile(&alone, 0.99),
        quantile(&alone, 1.0),
        past(&alone, 1_000),
        quantile(&beside, 0.99),
        quantile(&beside, 1.0),
        past(&beside, 1_000),
        past(&beside, 5_000),
        arms.secs,
    );
    println!("\n{label}, its partition: {}", records.map_or_else(|| "records not counted by this build".to_owned(), |records| format!("{records} records")));
    println!(
        "\n{label}, a page's cost to its shard: on its cpu {} µs, waiting for it {} µs, {} minor faults, {} major, {} user ticks, {} kernel ticks, {} voluntary switches, {} involuntary",
        cost.per_page(cost.on_cpu_us),
        cost.per_page(cost.queued_us),
        cost.per_page(cost.minflt),
        cost.per_page(cost.majflt),
        cost.per_page(cost.utime),
        cost.per_page(cost.stime),
        cost.per_page(cost.voluntary),
        cost.per_page(cost.involuntary),
    );
    println!("\n{label}, its scan pages: {}", holds(&figures_before.scan, &figures_after.scan));
    print_long_polls(&label, &long_polls);
    print_waiting(&label, &long_polls, &beside);
    println!("\n{label}, partitions its shard's budget evicted beside the cell: {}", evicted_after - evicted_before);
    if path == "overlay" {
        println!("\n{label}, gets that merged their partition, past 5 ms: {merged} of {}", cost.pages);
    }
    if path == "insert" {
        println!("\n{label}, inserts that deserialized their partition, past 5 ms: {merged} of {}", cost.pages);
    }
    if path == "chain" {
        println!("\n{label}, gets that read their partition, past 5 ms: {merged} of {}", cost.pages);
    }
    print_slow(&format!("{label}, alone"), &samples, cpu, &alone, &waits);
    print_foreign(&format!("{label}, alone"), &samples, cpu, alone_from, alone_to);
    print_slow(&format!("{label}, beside"), &samples, cpu, &beside, &waits);
    print_foreign(&format!("{label}, beside"), &samples, cpu, beside_from, beside_to);
    print_waits(&label, &waits);
    stop(pool).await?;
    // a chain's fragment still over every large partition's pieces, so no pass folded one and every get read one (O228)
    if path == "chain" {
        let under = under_fragments(temp_dir.path(), &docs);
        println!("\n{label}, partitions in pieces under a fragment after the run: {under} of {}", docs.len());
    }
    Ok(())
}

/// How many of a node's partitions its single shard's map holds as pieces with a fragment over them, read as a start
/// opens the map, the node stopped
/// ([O228](../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
///
/// # Arguments
///
/// * `dir` - The node's storage directory
/// * `docs` - The partitions, by document
fn under_fragments(dir: &std::path::Path, docs: &[String]) -> usize {
    use shoal::storage::fs::conf::{FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf};
    use shoal::storage::fs::ArchiveMap;
    let dir = dir.to_path_buf();
    let keys: Vec<u64> = docs.iter().map(|doc| key_of(doc)).collect();
    // the map is read through direct I/O, on an executor of its own
    std::thread::spawn(move || {
        shoal::glommio::LocalExecutor::default().run(async move {
            let conf = FileSystemTableConf::default()
                .latency_sensitive(FileSystemLatencyWriterConf::default().path(dir.as_path()))
                .throughput_sensitive(FileSystemThroughputWriterConf::default().path(dir.as_path()));
            // the single shard's map, opened as a start opens it
            let map = ArchiveMap::new("Shard-0", "Line", &conf).await.expect("the table's map opens");
            let mut under = 0;
            for key in keys {
                // a partition in pieces with a fragment over them
                let chain = map.chain_of(key).await.expect("the map reads");
                if chain.is_some_and(|chain| !chain.pieces.is_empty() && !chain.fragments.is_empty()) {
                    under += 1;
                }
            }
            map.close_all().await.expect("the map closes");
            under
        })
    })
    .join()
    .expect("the map's reader")
}

/// The first of the ports a `cut` arm's cluster of one takes, two an arm, under 32768 so no client's
/// ephemeral port holds one (O166)
const CUT_PORT_BASE: u16 = 23_811;

/// Ask a cluster node's control plane for an operation as the process, again under the same operation
/// while it has no leader or its view is behind, and answer the operation's id
///
/// # Arguments
///
/// * `pool` - The node
/// * `kind` - The operation
fn admin(pool: &ShoalPool<HoldsDb>, kind: shoal::server::AdminKind) -> shoal::uuid::Uuid {
    use shoal::shared::protocol::admin::AdminOutcome;
    let op = shoal::uuid::Uuid::new_v4();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let version = pool.topology().expect("a topology").version;
        let response = pool
            .admin(shoal::server::AdminRequest { op, expected_version: version, kind: kind.clone() })
            .expect("an admin answer");
        match response.outcome {
            Ok(AdminOutcome::Applied { .. } | AdminOutcome::Repeated { .. }) => return op,
            other => {
                assert!(std::time::Instant::now() < deadline, "{kind:?} was never applied: {other:?}");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// Wait for a backup to be done, every group of it at its last phase and its record beside its files,
/// reading its record every 5 ms so its time is read close to its end
///
/// # Arguments
///
/// * `pool` - The node
/// * `op` - The backup
/// * `under` - The directory it writes under
fn backup_done(pool: &ShoalPool<HoldsDb>, op: shoal::uuid::Uuid, under: &std::path::Path) {
    use shoal::shared::protocol::admin::AdminOutcome;
    let deadline = std::time::Instant::now() + Duration::from_secs(300);
    loop {
        let version = pool.topology().expect("a topology").version;
        let response = pool
            .admin(shoal::server::AdminRequest {
                op: shoal::uuid::Uuid::new_v4(),
                expected_version: version,
                kind: shoal::server::AdminKind::BackupStatus { op },
            })
            .expect("an admin answer");
        if let Ok(AdminOutcome::Read(record)) = &response.outcome {
            let groups = record["groups"].as_object();
            let done = groups.is_some_and(|groups| {
                !groups.is_empty() && groups.values().all(|group| group["phase"] == "Done")
            });
            if done && under.join(op.to_string()).join("backup.json").is_file() {
                // every group's file written, or the arm measured a failure
                for (group, progress) in groups.expect("groups") {
                    assert!(progress["outcome"]["Written"].is_object(), "group {group} came to {}", progress["outcome"]);
                }
                return;
            }
        }
        assert!(std::time::Instant::now() < deadline, "backup {op} never finished: {:?}", response.outcome);
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Seal a cluster node's WAL segments and merge them, until its table names every document it was
/// written and the most records any of them is in passes one
///
/// # Arguments
///
/// * `pool` - The node
/// * `partitions` - How many documents it was written
fn merge_all(pool: &ShoalPool<HoldsDb>, partitions: u64) -> u64 {
    use shoal::server::replication::ReplicationVerb;
    let deadline = std::time::Instant::now() + Duration::from_secs(300);
    loop {
        pool.replication_verb(ReplicationVerb::Rotate).expect("a rotate");
        pool.replication_verb(ReplicationVerb::Compact).expect("a compaction");
        std::thread::sleep(Duration::from_millis(500));
        let (mut named, mut most) = (0, 0);
        for answer in pool.replication_verb(ReplicationVerb::FieldsRecords { table: TableId::of("Line") }).expect("a count") {
            let answer = answer.expect("a shard reads its map");
            named += answer["partitions"].as_u64().unwrap_or(0);
            most = most.max(answer["most_records"].as_u64().unwrap_or(0));
        }
        if named >= partitions && most > 1 {
            return most;
        }
        assert!(std::time::Instant::now() < deadline, "the merges named {named} of {partitions} partitions, the most in {most} records");
    }
}

/// One `cut` arm: a cluster of one at a wire version holding four large partitions in pieces, the
/// resident cell's gets alone and then beside backups one after another, each cutting the group's
/// snapshot afresh behind a merge of a line written before it, so no backup reuses the cut before it
/// ([O166](../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)):
/// before wire 24 a cut folds each partition into one record in one poll of the shard's compactor, and
/// from it carries its pieces as they lie
///
/// # Arguments
///
/// * `arms` - The run's settings
/// * `mebibytes` - Each partition's size
/// * `kibibytes` - Its records' bound
/// * `wire` - The wire version the cluster activates
/// * `at` - The arm's place in the run, which chooses its ports
async fn cut_arm(arms: &Arms, mebibytes: usize, kibibytes: usize, wire: u8, at: usize) -> Result<(), TestError> {
    use shoal::server::conf::Cluster as ClusterConf;
    use shoal::server::replication::ReplicationVerb;
    use shoal::server::AdminKind;
    let temp_dir = storage_dir()?;
    let backups = storage_dir()?;
    // one shard at the bound, its partitions merged whole so each is a base and pieces alone, and no
    // archive pass beside the cuts
    let mut conf = conf(&temp_dir, kibibytes << 10, None, mebibytes * LOADED_PARTITIONS);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().fragment_max_chain(0).archive_pass_interval(Duration::from_secs(3600));
    // a cluster of one, its control thread shared on the lowest cpu this process may run on, which a
    // `taskset` around the run names, never the shard's
    #[allow(clippy::cast_possible_truncation)]
    let port = CUT_PORT_BASE + 2 * at as u16;
    #[allow(clippy::cast_possible_wrap)]
    let control = affinity(std::process::id() as i32).into_iter().min().unwrap_or(0);
    let cluster = ClusterConf::default()
        .bootstrap(true)
        .control_core(control)
        .control_core_shared(true)
        .replication_factor(1)
        .port(port)
        .control_port(port + 1);
    let conf = conf.cluster(cluster);
    let (client, pool) = utils::start_with_conf::<HoldsDb>(conf).await?;
    utils::report_placement(pool.shard_cpus());
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    admin(&pool, AdminKind::Activate { wire });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while pool.map().expect("a map").activated_wire < wire {
        assert!(std::time::Instant::now() < deadline, "wire {wire} was never activated");
        std::thread::sleep(Duration::from_millis(100));
    }
    // writes admitted once its map places the tablets
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while let Err(error) = write_lines(&client, vec![line("cell", 0, &body("cell"))]).await {
        assert!(std::time::Instant::now() < deadline, "writes were never admitted: {error:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // the large partitions and the cell, merged into the archives
    let lines = mebibytes * (1 << 20) / 420;
    for doc in (0..LOADED_PARTITIONS).map(|at| format!("big{at}")) {
        for chunk in (0..lines).collect::<Vec<_>>().chunks(5_000) {
            write_lines(&client, chunk.iter().map(|seq| line(&doc, *seq, &body("big"))).collect()).await?;
        }
    }
    write_lines(&client, (0..50).map(|seq| line("cell", seq, &body("cell"))).collect()).await?;
    let records = tokio::task::block_in_place(|| merge_all(&pool, LOADED_PARTITIONS as u64 + 1));
    // the cell resident, its shard found and sampled
    let client = Arc::new(client);
    client.send_one(LineGet::new(vec!["cell".to_owned()])).await?;
    let (shard, cpu) = shard_thread().expect("the shard's thread");
    let stop_sampling = Arc::new(AtomicBool::new(false));
    let sampler = sample(shard, cpu, stop_sampling.clone());
    // the cell alone
    let alone_from = now_ns();
    let alone = time_gets(&client, "cell", 3).await?;
    let alone_to = now_ns();
    // then beside backups one after another, each behind a line written and merged
    let beside_from = now_ns();
    let gets = tokio::spawn({
        let (client, secs) = (client.clone(), arms.secs);
        async move { time_gets(&client, "cell", secs).await }
    });
    let until = now_ns() + arms.secs * 1_000_000_000;
    let mut took_ms: Vec<u64> = Vec::new();
    let mut written = 1_000usize;
    while now_ns() < until {
        // a line of the cell's merged, so the group's boundary moves past the last cut
        write_lines(&client, vec![line("cell", written, &body("cell"))]).await?;
        written += 1;
        tokio::task::block_in_place(|| {
            pool.replication_verb(ReplicationVerb::Rotate).expect("a rotate");
            pool.replication_verb(ReplicationVerb::Compact).expect("a compaction");
        });
        // the backup, timed from its ask to its record
        let began = std::time::Instant::now();
        let op = tokio::task::block_in_place(|| {
            let op = admin(&pool, AdminKind::Backup { table: None, path: backups.path().display().to_string() });
            backup_done(&pool, op, backups.path());
            op
        });
        took_ms.push(u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX));
        // its files gone, so a run's backups never fill the device
        std::fs::remove_dir_all(backups.path().join(op.to_string()))?;
    }
    let beside = gets.await.expect("the gets' task")?;
    let beside_to = now_ns();
    stop_sampling.store(true, Ordering::Relaxed);
    let samples = sampler.join().expect("the sampler");
    // the arm's row and its slow gets attributed
    took_ms.sort_unstable();
    let median = took_ms.get(took_ms.len() / 2).copied().unwrap_or(0);
    let format = if wire >= shoal::shared::protocol::SNAPSHOT_PIECES_WIRE_VERSION { "pieces carried" } else { "folded" };
    let label = format!("{LOADED_PARTITIONS} x {mebibytes} MiB at {kibibytes} KiB, {records} records each, cut at wire {wire} ({format}), shard on cpu {cpu}");
    println!(
        "\n| {label} | {} backups, median {median} ms ({took_ms:?}) | {} µs, {} µs, {} | {} µs, {} µs | {}, {} in {} s |",
        took_ms.len(),
        quantile(&alone, 0.99),
        quantile(&alone, 1.0),
        past(&alone, 1_000),
        quantile(&beside, 0.99),
        quantile(&beside, 1.0),
        past(&beside, 1_000),
        past(&beside, 5_000),
        arms.secs,
    );
    print_slow(&format!("{label}, alone"), &samples, cpu, &alone, &[]);
    print_foreign(&format!("{label}, alone"), &samples, cpu, alone_from, alone_to);
    print_slow(&format!("{label}, beside"), &samples, cpu, &beside, &[]);
    print_foreign(&format!("{label}, beside"), &samples, cpu, beside_from, beside_to);
    stop(pool).await?;
    Ok(())
}

/// The first of the ports a `merge` arm's cluster of one takes, two an arm, past the cut arms' and under
/// 32768 (O167)
const MERGE_PORT_BASE: u16 = 23_851;

/// One `merge` arm: a cluster of one holding a large partition in pieces, the resident cell's gets alone and
/// then beside merges one after another, each of a batch of one line's update, the middle line's and the last
/// line's in turn, which a fragment cannot carry, so every merge reads the partition and writes it again
/// ([O167](../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)):
/// rewritten whole, as before O167, every piece is read, folded, applied and written again, and in pieces only
/// the piece the update lands in. Its row says what the merges wrote, kept and took, read from the process's
/// counters, which nothing else in this binary moves while the arm runs
///
/// # Arguments
///
/// * `arms` - The run's settings
/// * `mebibytes` - The partition's size
/// * `kibibytes` - Its records' bound
/// * `whole` - Whether its merges rewrite it whole
/// * `at` - The arm's place in the run, which chooses its ports
async fn merge_arm(arms: &Arms, mebibytes: usize, kibibytes: usize, whole: bool, at: usize) -> Result<(), TestError> {
    use shoal::server::conf::Cluster as ClusterConf;
    use shoal::server::faults::{merge_counts, rewrite_pieces_whole};
    use shoal::server::replication::ReplicationVerb;
    use shoal::server::AdminKind;
    use shoal::shared::protocol::SNAPSHOT_PIECES_WIRE_VERSION;
    let temp_dir = storage_dir()?;
    // one shard at the bound, every batch merged, and no archive pass beside the merges
    let mut conf = conf(&temp_dir, kibibytes << 10, None, mebibytes);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().fragment_max_chain(0).archive_pass_interval(Duration::from_secs(3600));
    // a cluster of one, its control thread shared on the lowest cpu this process may run on
    #[allow(clippy::cast_possible_truncation)]
    let port = MERGE_PORT_BASE + 2 * at as u16;
    #[allow(clippy::cast_possible_wrap)]
    let control = affinity(std::process::id() as i32).into_iter().min().unwrap_or(0);
    let cluster = ClusterConf::default()
        .bootstrap(true)
        .control_core(control)
        .control_core_shared(true)
        .replication_factor(1)
        .port(port)
        .control_port(port + 1);
    let conf = conf.cluster(cluster);
    let (client, pool) = utils::start_with_conf::<HoldsDb>(conf).await?;
    utils::report_placement(pool.shard_cpus());
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    admin(&pool, AdminKind::Activate { wire: SNAPSHOT_PIECES_WIRE_VERSION });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while pool.map().expect("a map").activated_wire < SNAPSHOT_PIECES_WIRE_VERSION {
        assert!(std::time::Instant::now() < deadline, "the wire was never activated");
        std::thread::sleep(Duration::from_millis(100));
    }
    // writes admitted once its map places the tablets
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while let Err(error) = write_lines(&client, vec![line("cell", 0, &body("cell"))]).await {
        assert!(std::time::Instant::now() < deadline, "writes were never admitted: {error:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // the large partition and the cell, merged into the archives
    let lines = mebibytes * (1 << 20) / 420;
    for chunk in (0..lines).collect::<Vec<_>>().chunks(5_000) {
        write_lines(&client, chunk.iter().map(|seq| line("big", *seq, &body("big"))).collect()).await?;
    }
    write_lines(&client, (0..50).map(|seq| line("cell", seq, &body("cell"))).collect()).await?;
    let records = tokio::task::block_in_place(|| merge_all(&pool, 2));
    // the cell resident, its shard found and sampled
    let client = Arc::new(client);
    client.send_one(LineGet::new(vec!["cell".to_owned()])).await?;
    let (shard, cpu) = shard_thread().expect("the shard's thread");
    let stop_sampling = Arc::new(AtomicBool::new(false));
    let sampler = sample(shard, cpu, stop_sampling.clone());
    // the cell alone
    let alone_from = now_ns();
    let alone = time_gets(&client, "cell", 3).await?;
    let alone_to = now_ns();
    // then beside merges one after another, each of one line's update, the side's way
    rewrite_pieces_whole(whole);
    let counted = merge_counts();
    let beside_from = now_ns();
    let gets = tokio::spawn({
        let (client, secs) = (client.clone(), arms.secs);
        async move { time_gets(&client, "cell", secs).await }
    });
    let until = now_ns() + arms.secs * 1_000_000_000;
    let mut took_ms: Vec<u64> = Vec::new();
    let mut updates = 0usize;
    while now_ns() < until {
        // the middle line or the last, in turn, updated
        let seq = if updates % 2 == 0 { lines / 2 } else { lines - 1 };
        client
            .send_one(LineUpdate {
                partition_key: "big".to_owned(),
                sort_key: format!("{seq:06}"),
                body: Some(format!("updated {updates}")),
            })
            .await?;
        updates += 1;
        // merged, timed from its segment's hand off to the merge's end
        let began = std::time::Instant::now();
        let before = merge_counts().merges;
        tokio::task::block_in_place(|| {
            pool.replication_verb(ReplicationVerb::Rotate).expect("a rotate");
            pool.replication_verb(ReplicationVerb::Compact).expect("a compaction");
            let deadline = std::time::Instant::now() + Duration::from_secs(120);
            while merge_counts().merges == before {
                assert!(std::time::Instant::now() < deadline, "an update was never merged");
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        took_ms.push(u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX));
    }
    let beside = gets.await.expect("the gets' task")?;
    let beside_to = now_ns();
    let done = merge_counts();
    rewrite_pieces_whole(false);
    stop_sampling.store(true, Ordering::Relaxed);
    let samples = sampler.join().expect("the sampler");
    // the arm's row: its merges, what each wrote, kept and rewrote, and the cell's gets beside them
    let merges = (done.merges - counted.merges).max(1);
    let per = |figure: u64| figure / merges;
    took_ms.sort_unstable();
    let median = took_ms.get(took_ms.len() / 2).copied().unwrap_or(0);
    let side = if whole { "rewritten whole" } else { "in pieces" };
    let label = format!("{mebibytes} MiB at {kibibytes} KiB, {records} records, merged {side}, shard on cpu {cpu}");
    println!(
        "
| {label} | {merges} merges, median {median} ms | {} KiB written, {} pieces kept, {} rewritten a merge | {} µs, {} µs, {} | {} µs, {} µs | {}, {} in {} s |",
        per(done.bytes - counted.bytes) >> 10,
        per(done.kept - counted.kept),
        per(done.rewritten - counted.rewritten),
        quantile(&alone, 0.99),
        quantile(&alone, 1.0),
        past(&alone, 1_000),
        quantile(&beside, 0.99),
        quantile(&beside, 1.0),
        past(&beside, 1_000),
        past(&beside, 5_000),
        arms.secs,
    );
    println!("
{label}, each merge's time in ms: {took_ms:?}");
    print_slow(&format!("{label}, alone"), &samples, cpu, &alone, &[]);
    print_foreign(&format!("{label}, alone"), &samples, cpu, alone_from, alone_to);
    print_slow(&format!("{label}, beside"), &samples, cpu, &beside, &[]);
    print_foreign(&format!("{label}, beside"), &samples, cpu, beside_from, beside_to);
    stop(pool).await?;
    Ok(())
}

/// The longest a scan's page of one archived partition holds its shard, seen as the tail of a
/// resident get on the same shard, every get past a millisecond set beside what the shard's thread
/// was doing over it (item 375; F133's timing, moved here from `bounded_records`)
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a timing, printed and judged by nobody"]
async fn what_a_large_partitions_page_holds_its_shard_for() -> Result<(), TestError> {
    let arms = Arms::from_env();
    // what the run was: its allocator and its purge delay, the pinning, the governor
    let allocator = if choice() == MIMALLOC { "mimalloc" } else { "system" };
    let purge = std::env::var("MIMALLOC_PURGE_DELAY").unwrap_or_else(|_| "default".to_owned());
    let governor = std::fs::read_to_string("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor").unwrap_or_default();
    println!(
        "allocator {allocator} (purge delay {purge}), harness {} the shard's cpu, governor {}, pid {}",
        if arms.pin { "off" } else { "free to share" },
        governor.trim(),
        std::process::id()
    );
    println!("\n| Partition | Pages | Alone: p99, max, past 1 ms in 3 s | Beside: p99, max | Beside: past 1 ms, past 5 ms |");
    println!("| --- | --- | --- | --- | --- |");
    for mebibytes in &arms.sizes {
        for kibibytes in &arms.bounds {
            for path in &arms.paths {
                if path == "cut" {
                    // a cluster of its own an arm, each on ports of its own
                    for (at, wire) in arms.cut_wires.iter().enumerate() {
                        cut_arm(&arms, *mebibytes, *kibibytes, *wire, at).await?;
                    }
                    continue;
                }
                if path == "merge" {
                    // a cluster of its own an arm, each a side, on ports past the cut arms' (O167)
                    for (at, whole) in arms.merge_whole.iter().enumerate() {
                        merge_arm(&arms, *mebibytes, *kibibytes, *whole, at).await?;
                    }
                    continue;
                }
                // each poll budget in turn (O224)
                for budget in &arms.budgets {
                    arm(&arms, *mebibytes, *kibibytes, path, *budget).await?;
                }
            }
        }
    }
    Ok(())
}
