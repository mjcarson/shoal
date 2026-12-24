//! Where a scan's cpu lands on its node, part by part
//! ([F157](../../docs/src/features/scan-cpu-by-part.md)): the measurement that priced scan work on
//! executors of its own and asked Q37 again
//! ([X42](../../docs/src/future-work/scans/scan-executors-priced.md))

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::Conf;
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::protocol::stats::StepTotals;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

mod utils;

use utils::TestError;

/// The allocator every allocation of this binary goes to, chosen once, at its first allocation, as
/// `page_holds` chooses its own (item 375): the system's, as every measurement here before O188 ran, or
/// mimalloc, which every Shoal node program runs with
/// ([O188](../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
struct Chosen;

/// Which allocator was chosen: none yet, the system's, or mimalloc
static CHOICE: AtomicU8 = AtomicU8::new(0);

/// The choice standing for the system's allocator
const SYSTEM: u8 = 1;

/// The choice standing for mimalloc
const MIMALLOC: u8 = 2;

/// The allocator this binary's allocations go to, read from `SHOAL_SCAN_CPU_ALLOCATOR` at the first of
/// them and the same for every one after it
fn choice() -> u8 {
    // chosen already: one load
    let chosen = CHOICE.load(Ordering::Relaxed);
    if chosen != 0 {
        return chosen;
    }
    // SAFETY: the name is a nul-terminated literal, and getenv reads the environment, allocating
    // nothing, so it may be called from inside an allocation
    let named = unsafe { libc::getenv(c"SHOAL_SCAN_CPU_ALLOCATOR".as_ptr()) };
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

/// The chosen allocator's name, as a run's JSON line says it
fn allocator_name() -> &'static str {
    // the choice made at the first allocation
    match choice() {
        MIMALLOC => "mimalloc",
        _ => "system",
    }
}

/// Have a measurement's pages read their parts' own cpu by their thread's clock if
/// `SHOAL_EXACT_POLL_CPU=1` asks, or by each poll's wall as a node does
/// ([O212](../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice))
///
/// X42's figures and O189's were taken by the thread's clock, before O212 made the wall a node's.
fn arm_poll_clock() {
    // asked for by the environment, the wall otherwise
    let exact = std::env::var("SHOAL_EXACT_POLL_CPU").is_ok_and(|value| value == "1");
    shoal::server::faults::exact_poll_cpu(exact);
}

/// The clock a run's page parts read their own cpu by, as its JSON line says it (O212)
fn poll_clock_name() -> &'static str {
    // the flag the measurement armed
    if shoal::server::faults::exact_poll_cpu_asked() {
        "thread"
    } else {
        "wall"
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

/// An item of about a kibibyte, which a scan can filter on its kind and project to its title
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ExecDb")]
pub struct Item {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// One of a hundred kinds, which a scan can filter on and an aggregate sum
    #[shoal(filter, aggregate)]
    pub kind: u32,
    /// Its title, which a scan can filter on
    /// ([O176](../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    #[shoal(filter)]
    pub title: String,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// An item's title alone
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Item")]
pub struct ItemTitle {
    /// The item
    #[shoal(partition)]
    pub id: u64,
    /// Its title
    pub title: String,
}

/// An event of about a kibibyte, many of them a partition, which O188's harness scans beside the items
/// ([O188](../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ExecDb")]
pub struct Event {
    /// The partition key
    #[shoal(partition)]
    pub group: u64,
    /// The sort key, the event's place in its group
    #[shoal(sort)]
    pub seq: u64,
    /// One of a hundred kinds, which a scan can filter on
    #[shoal(filter)]
    pub kind: u32,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A title of a type the derive does not know by name, so a filter of it is always searched in a line
/// ([O234](../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation))
pub type LineTitle = String;

/// An item laid out as an [`Item`] is, its title of a type the derive never looks up, so a filter of its
/// titles is searched in a line however many it names: the line search's cost in place, beside the
/// items' lookup
/// ([O234](../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation))
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ExecDb")]
pub struct LineItem {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// One of a hundred kinds, as an item's
    #[shoal(filter, aggregate)]
    pub kind: u32,
    /// Its title, an alias of a `String`, which a filter searches in a line
    #[shoal(filter)]
    pub title: LineTitle,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A schema of the items, since O188 the events beside them, and since O234 the items' twin whose titles
/// are searched in a line
#[db]
pub struct ExecDb {
    /// The table the scans read
    #[shoal(projections(ItemTitle))]
    pub items: PersistentUnsortedTable<Item, FileSystem>,
    /// Many rows a partition, which O188's harness scans beside the items (O188)
    pub events: PersistentSortedTable<Event, FileSystem>,
    /// The items' twin, which O234's harness fills alone (O234)
    pub line_items: PersistentUnsortedTable<LineItem, FileSystem>,
}

/// An item of a kind its id gives, a hundred kinds in turn
///
/// # Arguments
///
/// * `id` - The item
fn item(id: u64) -> Item {
    Item {
        id,
        // truncation cannot happen: the remainder is under a hundred
        #[allow(clippy::cast_possible_truncation)]
        kind: (id % 100) as u32,
        title: format!("item {id}"),
        body: "i".repeat(1_000),
    }
}

/// Write items through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The items
async fn insert_items(client: &Shoal<ExecDbClient>, rows: &[Item]) -> Result<(), TestError> {
    for chunk in rows.chunks(500) {
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    Ok(())
}

/// Every shard's scan figures, summed
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<ExecDb>) -> ScanFigures {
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

/// Every thread of this process's time on its cpu by its name, in nanoseconds, from each thread's
/// `schedstat`: the node's shards, its other executors and the client's runtime alike
fn threads_cpu() -> std::collections::BTreeMap<String, u64> {
    let mut by_name = std::collections::BTreeMap::new();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return by_name;
    };
    for task in tasks.flatten() {
        let path = task.path();
        // a thread that ended between the listing and the reads is skipped
        let (Ok(name), Ok(schedstat)) = (
            std::fs::read_to_string(path.join("comm")),
            std::fs::read_to_string(path.join("schedstat")),
        ) else {
            continue;
        };
        // its time on its cpu is the first of schedstat's three figures
        let on_cpu: u64 = schedstat.split_whitespace().next().and_then(|first| first.parse().ok()).unwrap_or(0);
        *by_name.entry(name.trim().to_string()).or_insert(0) += on_cpu;
    }
    by_name
}

/// The minor faults the node's shards' threads have taken since they started, summed: glommio names them
/// `unnamed-` and a number, and each thread's `stat` counts its own
/// ([O232](../../docs/src/appendix/optimizations.md#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows))
fn shards_minor_faults() -> u64 {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return 0;
    };
    let mut faults = 0;
    for task in tasks.flatten() {
        let path = task.path();
        // a thread that ended between the listing and the reads is skipped
        let (Ok(name), Ok(stat)) =
            (std::fs::read_to_string(path.join("comm")), std::fs::read_to_string(path.join("stat")))
        else {
            continue;
        };
        // only the shards' threads count
        if !name.starts_with("unnamed-") {
            continue;
        }
        // its minor faults, the eighth field past its name, whose parentheses may hold anything
        if let Some((_, past_name)) = stat.rsplit_once(')') {
            faults += past_name.split_whitespace().nth(7).and_then(|field| field.parse::<u64>().ok()).unwrap_or(0);
        }
    }
    faults
}

/// What one run of a way of reading the table cost its node: its wall time, and the own cpu of each
/// part of its pages, every shard's summed, in nanoseconds
#[derive(Debug, Clone, Copy, Default)]
struct Cost {
    /// The run's wall time
    took: Duration,
    /// Its loop steps, captures and encode steps, on the shards' loops
    steps_ns: u64,
    /// Its pages' merges and wave readers in the shards' scan queues
    merge_ns: u64,
    /// Its pages' tasks, on the shards
    task_ns: u64,
    /// Everything the node's shards' threads spent on their cpus across the run
    threads_ns: u64,
    /// The bytes of the records validated on its walks' path, every validation's counted
    /// ([O173](../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    validated_bytes: u64,
}

impl Cost {
    /// A run's cost, from the node's figures before and after it
    ///
    /// # Arguments
    ///
    /// * `took` - The run's wall time
    /// * `before` - The node's figures before it
    /// * `after` - Its figures after
    fn between(took: Duration, before: &ScanFigures, after: &ScanFigures) -> Self {
        // the scan class's own parts, each the later figure less the earlier
        let steps = |figures: &ScanFigures| figures.scan.captures.all.cpu_ns + figures.scan.encodes.all.cpu_ns;
        Cost {
            took,
            steps_ns: steps(after) - steps(before),
            merge_ns: after.scan.merge_cpu_ns - before.scan.merge_cpu_ns,
            task_ns: after.scan.task_cpu_ns - before.scan.task_cpu_ns,
            threads_ns: 0,
            validated_bytes: after.validated_bytes - before.validated_bytes,
        }
    }
}

/// One way of reading the table: a run's rows read, as a caller reading the table reads them
type Way<'a> = Box<dyn Fn(&'a Shoal<ExecDbClient>) -> futures::future::LocalBoxFuture<'a, Result<u64, TestError>> + 'a>;

/// The ways a scan reads the table: every row handed out, a filter keeping one kind in a hundred,
/// each row's title alone, and a count
fn ways<'a>() -> Vec<(&'static str, Way<'a>)> {
    vec![
        (
            "rows",
            Box::new(|client: &'a Shoal<ExecDbClient>| {
                Box::pin(async move {
                    let mut scan = client.scan(ItemScan::new()).start().await?;
                    let mut read = 0u64;
                    while let Some(page) = scan.next_page().await {
                        read += page?.len() as u64;
                    }
                    Ok(read)
                })
            }),
        ),
        (
            "filtered, one kind in a hundred",
            Box::new(|client: &'a Shoal<ExecDbClient>| {
                Box::pin(async move {
                    let filter = ItemFilter {
                        kind: Some(vec![1]),
                        ..Default::default()
                    };
                    let mut scan = client.scan(ItemScan::new().filters(filter)).start().await?;
                    let mut read = 0u64;
                    while let Some(page) = scan.next_page().await {
                        read += page?.len() as u64;
                    }
                    Ok(read)
                })
            }),
        ),
        (
            "projected to its title",
            Box::new(|client: &'a Shoal<ExecDbClient>| {
                Box::pin(async move {
                    let mut scan = client.scan(ItemScan::new().projection::<ItemTitle>()).start().await?;
                    let mut read = 0u64;
                    while let Some(page) = scan.next_page().await {
                        read += page?.len() as u64;
                    }
                    Ok(read)
                })
            }),
        ),
        (
            "a sum of every row's kind",
            Box::new(|client: &'a Shoal<ExecDbClient>| {
                Box::pin(async move {
                    let asked = shoal::aggregates::Aggregates::new().sum(ItemAggregate::Kind);
                    let mut running = client.aggregate(ItemScan::new(), asked).start().await?;
                    let total = running.total().await?;
                    Ok(total.rows)
                })
            }),
        ),
    ]
}

/// The median of some runs of a way by their wall time, with that run's cost
///
/// # Arguments
///
/// * `pool` - The node
/// * `client` - Its client
/// * `way` - The way
/// * `runs` - How many runs
async fn median<'a>(
    pool: &ShoalPool<ExecDb>,
    client: &'a Shoal<ExecDbClient>,
    way: &Way<'a>,
    runs: usize,
) -> Result<(Cost, u64), TestError> {
    let mut costs = Vec::with_capacity(runs);
    let mut read = 0;
    for _ in 0..runs {
        let before = walks(pool);
        let threads = threads_cpu();
        let started = Instant::now();
        read = way(client).await?;
        let took = started.elapsed();
        let after = walks(pool);
        // what each named thread spent across the run, its name's threads summed
        let mut spent: Vec<(String, u64)> = threads_cpu()
            .into_iter()
            .map(|(name, nanos)| {
                let was = threads.get(&name).copied().unwrap_or(0);
                (name, nanos.saturating_sub(was))
            })
            .filter(|(_, nanos)| *nanos > 1_000_000)
            .collect();
        spent.sort_by(|left, right| right.1.cmp(&left.1));
        // the shards are the node's pool of executors, which glommio names `unnamed-` and a number
        let mut cost = Cost::between(took, &before, &after);
        cost.threads_ns = spent.iter().filter(|(name, _)| name.starts_with("unnamed-")).map(|(_, nanos)| nanos).sum();
        costs.push((cost, spent));
    }
    costs.sort_by_key(|(cost, _)| cost.took);
    let (cost, spent) = costs.swap_remove(runs / 2);
    // the threads of the median run, every one past a millisecond on its cpu
    let threads: Vec<String> = spent.iter().map(|(name, nanos)| format!("{name} {:.1} ms", *nanos as f64 / 1e6)).collect();
    eprintln!("    threads: {}", threads.join(", "));
    Ok((cost, read))
}

/// Print one way's row of the measurement's table
///
/// # Arguments
///
/// * `state` - Whether the rows were resident or archived
/// * `way` - How they were read
/// * `rows` - The rows every way read
/// * `cost` - Its median run's cost
fn print_way(state: &str, way: &str, rows: u64, cost: &Cost) {
    // each part a row, and the task's share of what the shards spent
    #[allow(clippy::cast_precision_loss)]
    let per_row = |nanos: u64| nanos as f64 / rows as f64;
    // the tasks' share of everything the shards' threads spent, the counted parts and the rest
    #[allow(clippy::cast_precision_loss)]
    let share = if cost.threads_ns == 0 { 0.0 } else { cost.task_ns as f64 * 100.0 / cost.threads_ns as f64 };
    #[allow(clippy::cast_precision_loss)]
    let rate = rows as f64 / cost.took.as_secs_f64();
    println!(
        "| {state} | {way} | {:.3} | {rate:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {share:.0}% | {:.0} |",
        cost.took.as_secs_f64(),
        per_row(cost.steps_ns),
        per_row(cost.merge_ns),
        per_row(cost.task_ns),
        per_row(cost.threads_ns),
        per_row(cost.validated_bytes),
    );
}

/// Start a node at a configuration
///
/// # Arguments
///
/// * `conf` - The node's configuration
async fn start(conf: Conf) -> Result<(Shoal<ExecDbClient>, ShoalPool<ExecDb>), TestError> {
    utils::start_with_conf::<ExecDb>(conf).await
}

/// Where a scan's cpu lands on its node, resident and archived, read four ways: every row handed
/// out, a filter keeping one kind in a hundred, a projection, and a sum. Each part of its pages
/// counted by its own cpu a row: the shards' loop steps, the pages' merges and wave readers in their
/// scan queues, and the pages' tasks, whose work on each row is what a scan executor would take off
/// the shards (X42), and every thread's own time on its cpu beside them, which says what the counted
/// parts leave out. A measurement, not a check: run it on a quiet host in release, its storage on a
/// filesystem that reads directly, its shards placed by the physical cores they keep off; and since
/// [O173](../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)
/// the bytes each way validated a row. Since O212 a part's own cpu is its polls' wall, as a node counts
/// it, unless `SHOAL_EXACT_POLL_CPU=1` asks for its thread's clock, which X42 read it by
///
/// `SHOAL_SCAN_CPU_DIR=/optane/f157 SHOAL_SCAN_CPU_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture where_a_scans_cpu_lands`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of where a scan's cpu lands, printed rather than judged"]
async fn where_a_scans_cpu_lands() -> Result<(), TestError> {
    // the clock its pages' parts read their own cpu by, the wall unless the environment asks (O212)
    arm_poll_clock();
    // under the directory named, or cargo's own
    let temp_dir = match std::env::var("SHOAL_SCAN_CPU_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    let rows: Vec<Item> = (0..200_000).map(item).collect();
    let count = rows.len() as u64;
    println!(
        "| State | Way | Median seconds | Rows a second | Loop steps, ns a row | Merges, ns a row | Tasks, ns a row | Shards' threads, ns a row | Tasks' share | Validated, bytes a row |"
    );
    println!("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    // resident: room for every row, so the reads are of memory; archived: a restart that evicts
    // what it archived
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 2 << 30;
    // the physical cores its shards keep off, which places them: a taskset places only the client's threads
    conf.resources.exclude_cores = std::env::var("SHOAL_SCAN_CPU_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // the cores named, or else cores nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = start(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    insert_items(&client, &rows).await?;
    let mut node = Some((client, pool));
    for state in ["resident", "archived"] {
        if state == "archived" {
            let (client, pool) = node.take().expect("a node");
            pool.exit()?;
            drop(client);
            conf.resources.memory = 1;
            node = Some(start(conf.clone()).await?);
        }
        let (client, pool) = node.as_ref().expect("a node");
        for (way, read) in ways() {
            let (cost, read) = median(pool, client, &read, 3).await?;
            // every row read once, the filter's hundredth kept
            let expected = if way.starts_with("filtered") { count / 100 } else { count };
            assert_eq!(read, expected, "{state} {way}");
            print_way(state, way, count, &cost);
        }
    }
    let (client, pool) = node.take().expect("a node");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// An item of a size, one row in a partition of its own
///
/// # Arguments
///
/// * `id` - The item
/// * `body` - The bytes of its body
fn sized_item(id: u64, body: usize) -> Item {
    Item {
        id,
        // truncation cannot happen: the remainder is under a hundred
        #[allow(clippy::cast_possible_truncation)]
        kind: (id % 100) as u32,
        title: format!("item {id}"),
        body: "i".repeat(body),
    }
}

/// The time on its cpu of every thread of this process the node's executors run on, in
/// nanoseconds: glommio names them `unnamed-` and a number, and a connection's writer runs on its
/// shard's
fn shards_cpu() -> u64 {
    // the named threads' times, the shards' alone summed
    threads_cpu()
        .into_iter()
        .filter(|(name, _)| name.starts_with("unnamed-"))
        .map(|(_, nanos)| nanos)
        .sum()
}

/// The most rows and bytes a page may ask for, the largest page a scan can take
const MAX_PAGE: (u32, u32, u32) = (10_000, 4 << 20, 4 << 20);

/// The ways O175's harness reads the table: in rows at the largest page, the control, and in
/// partitions at a page's default bounds and at the largest
const BODY_WAYS: [(&str, bool, Option<(u32, u32, u32)>); 3] = [
    ("rows, max page", false, Some(MAX_PAGE)),
    ("partitions, default page", true, None),
    ("partitions, max page", true, Some(MAX_PAGE)),
];

/// Scan the table whole one way through the client, over its connection to the node, and say what the
/// run cost the node, as one JSON line: with the allocator it ran on and its start and end on the
/// monotonic clock, so a profile taken with `perf record -k mono` puts each sample in its run (O206)
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `labels` - The run's state, its rows' body size, its way and its number
/// * `partitions` - Whether its pages are answered in partitions
/// * `page` - The page's rows, answer bytes and work bytes it asks, or a page's default bounds
/// * `count` - The rows the table holds
async fn body_run(
    client: &Shoal<ExecDbClient>,
    pool: &ShoalPool<ExecDb>,
    labels: (&str, usize, &str, usize),
    partitions: bool,
    page: Option<(u32, u32, u32)>,
    count: u64,
) -> Result<serde_json::Value, TestError> {
    let (state, body, way, run) = labels;
    // the scan as its way asks it
    let ask = if partitions { ItemScan::new().partitions() } else { ItemScan::new() };
    let before = walks(pool);
    // every thread's time on its cpu, the node's executors' and the client's alike (O177), the shards'
    // minor faults (O232), and the run's start on the clock a profile's samples are stamped with (O206)
    let threads_before = threads_cpu();
    let faults_before = shards_minor_faults();
    let started_mono = monotonic_ns();
    let started = Instant::now();
    let mut builder = client.scan(ask);
    if let Some((rows, answer, work)) = page {
        builder = builder.page(rows, answer, work);
    }
    let mut scan = builder.start().await?;
    // every page taken, its rows counted
    let mut read = 0u64;
    while let Some(paged) = scan.next_page().await {
        read += paged?.len() as u64;
    }
    let took = started.elapsed();
    // and its end on that clock, so a profile puts each sample in the run that took it
    let ended_mono = monotonic_ns();
    let threads = threads_cpu_between(&threads_before, &threads_cpu());
    let faults = shards_minor_faults().saturating_sub(faults_before);
    // the node's executors are the shards' threads, its connection's writer among them; every other
    // thread is the client's, the test's own and its runtime's workers
    let cpu: u64 = threads.iter().filter(|(name, _)| name.starts_with("unnamed-")).map(|(_, nanos)| nanos).sum();
    let client_cpu: u64 = threads.iter().filter(|(name, _)| !name.starts_with("unnamed-")).map(|(_, nanos)| nanos).sum();
    let after = walks(pool);
    assert_eq!(read, count, "{state} {body} {way} handed out {read} rows");
    // the client's count of the scan, and the scan class's own figures, the later less the earlier
    let stats = scan.stats();
    let (was, now) = (&before.scan, &after.scan);
    let steps = |figures: &ScanFigures| figures.scan.captures.all.cpu_ns + figures.scan.encodes.all.cpu_ns;
    let task_polls: [u64; 3] = [0, 1, 2].map(|at| now.polls.tasks.past[at] - was.polls.tasks.past[at]);
    Ok(serde_json::json!({
        "allocator": allocator_name(),
        "poll_clock": poll_clock_name(),
        "state": state,
        "body_bytes": body,
        "way": way,
        "run": run,
        "seconds": took.as_secs_f64(),
        "started_mono_ns": started_mono,
        "ended_mono_ns": ended_mono,
        "rows": read,
        "pages": stats.pages,
        "bytes": stats.bytes,
        "longest_frame": stats.longest_frame,
        "shards_cpu_ns": cpu,
        "client_cpu_ns": client_cpu,
        "shards_minor_faults": faults,
        "threads_cpu_ns": threads,
        "steps_cpu_ns": steps(&after) - steps(&before),
        "merge_cpu_ns": now.merge_cpu_ns - was.merge_cpu_ns,
        "task_cpu_ns": now.task_cpu_ns - was.task_cpu_ns,
        "resident": now.resident - was.resident,
        "reads": now.reads - was.reads,
        "task_polls_past": task_polls,
        "task_poll_longest_us": now.polls.tasks.longest_us,
    }))
}

/// What each thread of this process spent on its cpu between two reads of [`threads_cpu`], by its
/// name, in nanoseconds; a thread that started or ended between them counts what the reads saw of it
/// ([O177](../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page))
///
/// # Arguments
///
/// * `before` - The first read
/// * `after` - The second
fn threads_cpu_between(
    before: &std::collections::BTreeMap<String, u64>,
    after: &std::collections::BTreeMap<String, u64>,
) -> std::collections::BTreeMap<String, u64> {
    // each name's later time less its earlier, none less than nothing
    after
        .iter()
        .map(|(name, nanos)| (name.clone(), nanos.saturating_sub(before.get(name).copied().unwrap_or(0))))
        .collect()
}

/// Wait until a scan of every row reads none of them from memory, once a node at the least memory
/// budget has evicted what it archived
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
async fn until_archived(client: &Shoal<ExecDbClient>, pool: &ShoalPool<ExecDb>) -> Result<(), TestError> {
    // a scan of rows counts what it took from memory, until nothing is
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let before = walks(pool);
        let mut scan = client.scan(ItemScan::new()).start().await?;
        while let Some(paged) = scan.next_page().await {
            paged?;
        }
        if walks(pool).scan.resident == before.scan.resident {
            return Ok(());
        }
        assert!(Instant::now() < deadline, "the items never left memory");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// What a page's body costs its node in partitions against in rows, a row in a partition of its own
/// ([O175](../../docs/src/appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part)):
/// unsorted items of a kibibyte, M24's shape, and of 64 bytes, each table scanned whole through the
/// client in rows at the largest page, and in partitions at a page's default bounds and at the
/// largest, resident and then archived. Each run's wall time, its pages and bytes, the node's shard
/// thread's cpu, which its connection's writer runs on too, and its minor faults (O232), its pages'
/// steps, merges and tasks, and its reads, three runs a way, a JSON line each. A measurement, not a
/// check: run it on a quiet host in release, its storage on a filesystem that reads directly, its
/// shard placed by the physical cores it keeps off. `SHOAL_O175_ROWS` sets the rows of each table (200,000), for a quick run, and
/// `SHOAL_SCAN_CPU_ALLOCATOR=mimalloc` runs it on the node's allocator rather than the system's. Each line
/// names its allocator and its run's start and end on the monotonic clock, for a profile (O206), and the
/// clock its pages' parts were read by: their polls' wall unless `SHOAL_EXACT_POLL_CPU=1` asks for their
/// thread's (O212)
///
/// `SHOAL_O175_DIR=/optane/o175 SHOAL_O175_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture --exact what_a_body_in_partitions_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a body in partitions costs, printed rather than judged"]
async fn what_a_body_in_partitions_costs() -> Result<(), TestError> {
    // the clock its pages' parts read their own cpu by, the wall unless the environment asks (O212)
    arm_poll_clock();
    // the rows of each table, and the physical cores the shard keeps off: a taskset places only the
    // client's threads
    let count: u64 = std::env::var("SHOAL_O175_ROWS")
        .ok()
        .and_then(|rows| rows.parse().ok())
        .unwrap_or(200_000);
    let exclude: Vec<usize> = std::env::var("SHOAL_O175_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    for body in [1_000usize, 64] {
        // a node of its own for each size, under the directory named or cargo's own
        let temp_dir = match std::env::var("SHOAL_O175_DIR") {
            Ok(dir) => {
                std::fs::create_dir_all(&dir)?;
                tempfile::TempDir::new_in(dir)?
            }
            Err(_) => utils::test_dir(),
        };
        // one shard with room for every row resident
        let mut conf = utils::build_single_shard_config(&temp_dir);
        conf.resources.memory = 2 << 30;
        conf.resources.exclude_cores.clone_from(&exclude);
        // the cores named, or else cores nothing else pins, said where (item 472)
        utils::place_timing(&mut conf);
        let (client, pool) = start(conf.clone()).await?;
        utils::report_placement(pool.shard_cpus());
        let rows: Vec<Item> = (0..count).map(|id| sized_item(id, body)).collect();
        insert_items(&client, &rows).await?;
        drop(rows);
        let mut node = Some((client, pool));
        for state in ["resident", "archived"] {
            // archived: a start that compacts its logs, then one at the least budget, which evicts
            // every row it archived
            if state == "archived" {
                let (client, pool) = node.take().expect("a node");
                pool.exit()?;
                drop(client);
                let (client, pool) = start(conf.clone()).await?;
                pool.exit()?;
                drop(client);
                conf.resources.memory = 1;
                let (client, pool) = start(conf.clone()).await?;
                until_archived(&client, &pool).await?;
                node = Some((client, pool));
            }
            let (client, pool) = node.as_ref().expect("a node");
            for (way, partitions, page) in BODY_WAYS {
                for run in 0..3 {
                    let line = body_run(client, pool, (state, body, way, run), partitions, page, count).await?;
                    println!("{line}");
                }
            }
        }
        let (client, pool) = node.take().expect("a node");
        pool.exit()?;
        drop(client);
    }
    Ok(())
}

/// The kind every filter of O176's harness keeps, one in a hundred
const SPEC_KIND: u32 = 7;

/// The titles a filter of titles alone names that the table holds, the rest past its last item (O207)
const SPEC_HELD_TITLES: usize = 3;

/// The items each of O207's gets names, the table's first
const SPEC_GET_ITEMS: u64 = 10_000;

/// The gets a run of one of O207's get ways sends, one after the other
const SPEC_GETS: u64 = 20;

/// The filter one of O176's or O207's ways names
#[derive(Debug, Clone, Copy)]
enum SpecFilter {
    /// No filter, every row kept
    Nothing,
    /// One kind and as many titles of its items, the titles checked only for the kind's rows (O176)
    KindAndTitles(usize),
    /// Titles alone, checked for every row: three the table holds and the rest past its last item, so
    /// every count keeps the same rows
    /// ([O207](../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
    Titles(usize),
    /// Kinds alone: the one kind and the rest kinds no item has, so every count keeps the kind's rows (O207)
    Kinds(usize),
}

/// How one of O176's or O207's ways reads the table
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpecRead {
    /// Scanned whole in rows at a page's default bounds
    Rows,
    /// Scanned whole as a sum of its rows' kinds
    Aggregate,
    /// Got by its first items, a get at a time (O207)
    Gets,
}

/// The ways O176's and O207's harness reads the table: O176's five, then O207's filters of titles alone,
/// of many kinds, and gets by titles alone
const SPEC_WAYS: [(&str, SpecFilter, SpecRead); 12] = [
    ("no filter", SpecFilter::Nothing, SpecRead::Rows),
    ("one kind", SpecFilter::KindAndTitles(0), SpecRead::Rows),
    ("one kind, 300 titles", SpecFilter::KindAndTitles(300), SpecRead::Rows),
    ("one kind, 3,000 titles", SpecFilter::KindAndTitles(3_000), SpecRead::Rows),
    ("aggregate, one kind, 3,000 titles", SpecFilter::KindAndTitles(3_000), SpecRead::Aggregate),
    ("3 titles", SpecFilter::Titles(3), SpecRead::Rows),
    ("30 titles", SpecFilter::Titles(30), SpecRead::Rows),
    ("300 titles", SpecFilter::Titles(300), SpecRead::Rows),
    ("3,000 titles", SpecFilter::Titles(3_000), SpecRead::Rows),
    ("10,000 kinds", SpecFilter::Kinds(10_000), SpecRead::Rows),
    ("gets, 3 titles", SpecFilter::Titles(3), SpecRead::Gets),
    ("gets, 3,000 titles", SpecFilter::Titles(3_000), SpecRead::Gets),
];

/// The filter one of the harness's ways names, if it names one
///
/// # Arguments
///
/// * `shape` - What the filter names
/// * `count` - The rows the table holds
fn spec_filter(shape: SpecFilter, count: u64) -> Option<ItemFilter> {
    // the titles of the kind's items in id order, then of ids the table never held
    let titles = |held: usize, titles: usize| -> Vec<String> {
        (u64::from(SPEC_KIND)..count)
            .step_by(100)
            .take(held)
            .chain(count..)
            .take(titles)
            .map(|id| format!("item {id}"))
            .collect()
    };
    match shape {
        SpecFilter::Nothing => None,
        // one kind, and as many of its items' titles as the table holds before any past it
        SpecFilter::KindAndTitles(named) => Some(ItemFilter {
            kind: Some(vec![SPEC_KIND]),
            title: (named > 0).then(|| titles(named, named)),
        }),
        // the same few held titles whatever the count, the rest matching nothing
        SpecFilter::Titles(named) => Some(ItemFilter {
            kind: None,
            title: Some(titles(SPEC_HELD_TITLES, named)),
        }),
        // the one kind, then kinds past the hundred the items take
        SpecFilter::Kinds(named) => {
            // every kind past the one held is one no item has
            let absent = (100u32..).take(named.saturating_sub(1));
            Some(ItemFilter {
                kind: Some(std::iter::once(SPEC_KIND).chain(absent).collect()),
                title: None,
            })
        }
    }
}

/// Read the table one of O176's or O207's ways through the client, over its connection to the node, and
/// say what the run cost the node, as one JSON line
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `labels` - The run's way and its number
/// * `filter` - The way's filter, if it names one
/// * `reading` - Whether the way scans in rows, sums or gets, and the items each get names
/// * `kept` - The rows the way keeps
async fn spec_run(
    client: &Shoal<ExecDbClient>,
    pool: &ShoalPool<ExecDb>,
    labels: (&str, usize),
    filter: Option<ItemFilter>,
    reading: (SpecRead, u64),
    kept: u64,
) -> Result<serde_json::Value, TestError> {
    let (reading, items) = reading;
    let (way, run) = labels;
    // the scan as its way asks it
    let ask = match filter.clone() {
        Some(filter) => ItemScan::new().filters(filter),
        None => ItemScan::new(),
    };
    // and the gets, built before the run so it times only their sends
    let gets: Vec<ItemGet> = match reading {
        SpecRead::Gets => (0..SPEC_GETS)
            .map(|_| {
                let get = ItemGet::new((0..items).collect());
                match filter.clone() {
                    Some(filter) => get.filters(filter),
                    None => get,
                }
            })
            .collect(),
        SpecRead::Rows | SpecRead::Aggregate => Vec::new(),
    };
    let before = walks(pool);
    let cpu_before = shards_cpu();
    let started = Instant::now();
    // every row the way keeps, handed out a page at a time, folded into a sum or got
    let read = match reading {
        SpecRead::Aggregate => {
            let asked = shoal::aggregates::Aggregates::new().sum(ItemAggregate::Kind);
            let mut running = client.aggregate(ask, asked).start().await?;
            running.total().await?.rows
        }
        SpecRead::Rows => {
            let mut scan = client.scan(ask).start().await?;
            let mut read = 0u64;
            while let Some(paged) = scan.next_page().await {
                read += paged?.len() as u64;
            }
            read
        }
        SpecRead::Gets => {
            let mut read = 0u64;
            for get in gets {
                let response = client.send_one(get).await?;
                read += response.access::<Item>()?.map_or(0, |rows| rows.len() as u64);
            }
            read
        }
    };
    let took = started.elapsed();
    let cpu = shards_cpu().saturating_sub(cpu_before);
    let after = walks(pool);
    assert_eq!(read, kept, "{way} kept {read} rows");
    // the scan class's own figures, the later less the earlier
    let (was, now) = (&before.scan, &after.scan);
    let steps = |figures: &ScanFigures| figures.scan.captures.all.cpu_ns + figures.scan.encodes.all.cpu_ns;
    let task_polls: [u64; 3] = [0, 1, 2].map(|at| now.polls.tasks.past[at] - was.polls.tasks.past[at]);
    // the pages the node answered, and the specs they read, which the node's figures carry beside its
    // classes
    let pages = after.client.answered - before.client.answered;
    let specs = after.specs_read - before.specs_read;
    let spec_bytes = after.spec_bytes_read - before.spec_bytes_read;
    Ok(serde_json::json!({
        "way": way,
        "run": run,
        "seconds": took.as_secs_f64(),
        "rows": read,
        "pages": pages,
        "gets": if reading == SpecRead::Gets { SPEC_GETS } else { 0 },
        "refused": after.client.refused - before.client.refused,
        "walks": now.pages - was.pages,
        "specs_read": specs,
        "spec_bytes_read": spec_bytes,
        "spec_bytes": spec_bytes.checked_div(specs).unwrap_or(0),
        "shards_cpu_ns": cpu,
        "steps_cpu_ns": steps(&after) - steps(&before),
        "task_cpu_ns": now.task_cpu_ns - was.task_cpu_ns,
        "resident": now.resident - was.resident,
        "reads": now.reads - was.reads,
        "task_polls_past": task_polls,
        "task_poll_longest_us": now.polls.tasks.longest_us,
    }))
}

/// What a scan's spec costs its node when its pages read it again for every tablet
/// ([O176](../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet)):
/// unsorted items of 64 bytes, one a partition, across every tablet of one shard, scanned whole through
/// the client in rows at a page's default bounds with no filter, with one kind in a hundred, and with
/// that kind and 300 and 3,000 titles beside it, the last about 60 KiB of spec, and as a sum under the
/// largest filter. Every row is resident: a spec's reads are the same wherever the rows lie.
///
/// [O207](../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)'s
/// ways follow: the table scanned by 3, 30, 300 and 3,000 titles alone, each checked for every row and
/// each keeping the same three, by 10,000 kinds, which keep the one kind's rows, and twenty gets of its
/// first 10,000 items by 3 and by 3,000 titles alone.
///
/// Each run's wall time, its pages, the specs its node read and their bytes, the node's shard thread's
/// cpu, its pages' steps and tasks, three runs a way, a JSON line each. A measurement, not a check: run
/// it on a quiet host in release, its shard placed by the physical cores it keeps off. `SHOAL_O176_ROWS`
/// sets the table's rows (200,000), for a quick run
///
/// `SHOAL_O176_DIR=/optane/o176 SHOAL_O176_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture --exact what_a_spec_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a scan's spec costs, printed rather than judged"]
async fn what_a_spec_costs() -> Result<(), TestError> {
    // the table's rows, and the physical cores the shard keeps off: a taskset places only the client's
    // threads
    let count: u64 = std::env::var("SHOAL_O176_ROWS")
        .ok()
        .and_then(|rows| rows.parse().ok())
        .unwrap_or(200_000);
    let exclude: Vec<usize> = std::env::var("SHOAL_O176_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // a node of its own, under the directory named or cargo's own
    let temp_dir = match std::env::var("SHOAL_O176_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // one shard with room for every row resident
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.memory = 2 << 30;
    conf.resources.exclude_cores.clone_from(&exclude);
    // the cores named, or else cores nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = start(conf).await?;
    utils::report_placement(pool.shard_cpus());
    let rows: Vec<Item> = (0..count).map(|id| sized_item(id, 64)).collect();
    insert_items(&client, &rows).await?;
    for (way, shape, reading) in SPEC_WAYS {
        // the rows the way reads: every row a scan reads, or the first items a get names, every one held,
        // since a get of an item the table lacks waits on its disk
        let filter = spec_filter(shape, count);
        let items = SPEC_GET_ITEMS.min(count);
        let (read, times) = match reading {
            SpecRead::Rows | SpecRead::Aggregate => (rows.as_slice(), 1),
            // truncation cannot happen: a get names fewer items than the table holds
            #[allow(clippy::cast_possible_truncation)]
            SpecRead::Gets => (&rows[..items as usize], SPEC_GETS),
        };
        // and of them those it keeps: its kinds', and of them those its titles name
        let kept = read
            .iter()
            .filter(|row| match &filter {
                None => true,
                Some(filter) => {
                    filter.kind.as_ref().is_none_or(|kinds| kinds.contains(&row.kind))
                        && filter.title.as_ref().is_none_or(|titles| titles.contains(&row.title))
                }
            })
            .count() as u64
            * times;
        for run in 0..3 {
            let line = spec_run(&client, &pool, (way, run), filter.clone(), (reading, items), kept).await?;
            println!("{line}");
        }
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// The items each of O233's archived gets names at most, a run of them a get, each get's its own
const PARKED_GET_ITEMS: u64 = 1_000;

/// The filters O233's harness gets the table by: titles alone, 3 and 3,000, each keeping the same rows
const PARKED_WAYS: [(&str, usize); 2] = [("3 titles", 3), ("3,000 titles", 3_000)];

/// The filter of titles alone one of O233's gets names: three of its own items' titles, then titles past
/// the table's last item, so every get of a way keeps three rows whatever the count
///
/// # Arguments
///
/// * `items` - The items the get names
/// * `titles` - How many titles the filter names
/// * `count` - The rows the table holds
fn titles_of_get(items: &[u64], titles: usize, count: u64) -> ItemFilter {
    // the held titles one in a hundred from the get's kind, as O207's filters of titles alone, the rest
    // matching nothing
    let held = items
        .iter()
        .skip(SPEC_KIND as usize)
        .step_by(100)
        .take(SPEC_HELD_TITLES)
        .copied();
    ItemFilter {
        kind: None,
        title: Some(held.chain(count..).take(titles).map(|id| format!("item {id}")).collect()),
    }
}

/// How many of a get's named items its filter of titles alone keeps
///
/// # Arguments
///
/// * `filter` - The get's filter
/// * `items` - The items the get names
fn kept_by_titles(filter: &ItemFilter, items: &[u64]) -> u64 {
    // the titles the filter names, looked up once
    let titles: std::collections::HashSet<&str> =
        filter.title.iter().flatten().map(String::as_str).collect();
    // every named item whose title is one of them, an item's title its id's
    items
        .iter()
        .filter(|id| titles.contains(format!("item {id}").as_str()))
        .count() as u64
}

/// Send one run of O233's gets through the client, one after the other, and say what the run cost the
/// node, as one JSON line
///
/// # Arguments
///
/// * `client` - The client
/// * `labels` - Whether the rows were resident or archived, the way, and the run's number
/// * `titles` - How many titles each get's filter names
/// * `gets` - The items each get of the run names
/// * `count` - The rows the table holds
async fn parked_run(
    client: &Shoal<ExecDbClient>,
    labels: (&str, &str, usize),
    titles: usize,
    gets: &[Vec<u64>],
    count: u64,
) -> Result<serde_json::Value, TestError> {
    let (state, way, run) = labels;
    // each get with its filter, and the rows they keep, built before the run so it times only their sends
    let mut kept = 0;
    let asks: Vec<ItemGet> = gets
        .iter()
        .map(|items| {
            let filter = titles_of_get(items, titles, count);
            kept += kept_by_titles(&filter, items);
            ItemGet::new(items.clone()).filters(filter)
        })
        .collect();
    let cpu_before = shards_cpu();
    let started = Instant::now();
    // every get in turn, each answered before the next is sent
    let mut read = 0u64;
    for ask in asks {
        let response = client.send_one(ask).await?;
        read += response.access::<Item>()?.map_or(0, |rows| rows.len() as u64);
    }
    let took = started.elapsed();
    let cpu = shards_cpu().saturating_sub(cpu_before);
    assert_eq!(read, kept, "{state} {way} kept {read} rows");
    Ok(serde_json::json!({
        "state": state,
        "way": way,
        "run": run,
        "allocator": allocator_name(),
        "seconds": took.as_secs_f64(),
        "gets": gets.len(),
        "items": gets.iter().map(Vec::len).sum::<usize>(),
        "rows": read,
        "shards_cpu_ns": cpu,
    }))
}

/// What a get parked on its partitions' reads costs its shard under a long filter
/// ([O233](../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)):
/// unsorted items of 64 bytes, one a partition, on one shard, got by 3 titles alone and by 3,000, three
/// of the get's own items' titles and the rest past the table's last item, so every get keeps three rows.
/// Resident first, twenty gets of the table's first 10,000 items, O207's get
/// ways; then archived, the node restarted twice and then at a memory of one byte so every item is
/// evicted, and twenty gets a run of their own 1,000 items each, every one parked on its partition's
/// read, the items waited out of memory before each run.
///
/// Each run's wall time, its gets and the items they named, the rows they kept and the node's shard
/// thread's cpu, three runs a way taken in turn, a JSON line each. A measurement, not a check: run it on
/// a quiet host in release, its storage on a filesystem that reads directly, its shard placed by the
/// physical cores it keeps off. `SHOAL_O233_ROWS` sets the table's rows (200,000), for a quick run, and
/// `SHOAL_SCAN_CPU_ALLOCATOR=mimalloc` runs it on the node's allocator rather than the system's
///
/// `SHOAL_SCAN_CPU_ALLOCATOR=mimalloc SHOAL_O233_DIR=/optane/o233 SHOAL_O233_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture --exact what_a_parked_get_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a parked get's filter costs, printed rather than judged"]
async fn what_a_parked_get_costs() -> Result<(), TestError> {
    // the table's rows, and the physical cores the shard keeps off: a taskset places only the client's
    // threads
    let count: u64 = std::env::var("SHOAL_O233_ROWS")
        .ok()
        .and_then(|rows| rows.parse().ok())
        .unwrap_or(200_000);
    let exclude: Vec<usize> = std::env::var("SHOAL_O233_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // a node of its own, under the directory named or cargo's own
    let temp_dir = match std::env::var("SHOAL_O233_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // one shard with room for every row resident
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.memory = 2 << 30;
    conf.resources.exclude_cores.clone_from(&exclude);
    // the cores named, or else cores nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = start(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    let rows: Vec<Item> = (0..count).map(|id| sized_item(id, 64)).collect();
    insert_items(&client, &rows).await?;
    // resident: twenty gets of the first items, every one answered from memory, as O207's get ways
    let resident: Vec<Vec<u64>> = (0..SPEC_GETS)
        .map(|_| (0..SPEC_GET_ITEMS.min(count)).collect())
        .collect();
    for run in 0..3 {
        for (way, titles) in PARKED_WAYS {
            let line = parked_run(&client, ("resident", way, run), titles, &resident, count).await?;
            println!("{line}");
        }
    }
    // archived: restarted once to merge every log, again so the merges' rows are read back, and then at a
    // memory of one byte, so every item is evicted
    pool.exit()?;
    drop(client);
    let (client, pool) = start(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    conf.resources.memory = 1;
    let (client, pool) = start(conf.clone()).await?;
    // twenty gets a run, each naming its own items, so each reads every partition it names
    let per = PARKED_GET_ITEMS.min(count / SPEC_GETS).max(1);
    let archived: Vec<Vec<u64>> = (0..SPEC_GETS)
        .map(|get| (get * per..(get + 1) * per).filter(|id| *id < count).collect())
        .collect();
    for run in 0..3 {
        for (way, titles) in PARKED_WAYS {
            // every item out of memory again, the last run's reads included
            until_archived(&client, &pool).await?;
            let line = parked_run(&client, ("archived", way, run), titles, &archived, count).await?;
            println!("{line}");
        }
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// The ways O177's harness reads the table: in rows and in partitions, each at a page's default bounds
/// and at the largest
const COPY_WAYS: [(&str, bool, Option<(u32, u32, u32)>); 4] = [
    ("rows, default page", false, None),
    ("rows, max page", false, Some(MAX_PAGE)),
    ("partitions, default page", true, None),
    ("partitions, max page", true, Some(MAX_PAGE)),
];

/// What a scan's small copies cost its node and its client
/// ([O177](../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)):
/// unsorted items of 64 bytes and of a kibibyte, one a partition, every row resident, each table
/// scanned whole through the client in rows and in partitions, each at a page's default bounds and at
/// the largest. A chunk of rows is gathered and serialized on its shard, and a page in partitions is
/// read into rows on the client, so each run says the node's shard thread's cpu, its connection's
/// writer's included, and the client's: every other thread of the process, the test's own and its
/// runtime's workers, by name. Each run's wall time, its pages and bytes, those figures and the
/// node's counted parts, three runs a way, a JSON line each. A measurement, not a check: run it on a
/// quiet host in release, its storage on a filesystem that reads directly, its shard placed by the
/// physical cores it keeps off and the client by a taskset. `SHOAL_O177_ROWS` sets the rows of each
/// table (200,000), for a quick run
///
/// `SHOAL_O177_DIR=/optane/o177 SHOAL_O177_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture --exact what_small_copies_cost`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a scan's small copies cost, printed rather than judged"]
async fn what_small_copies_cost() -> Result<(), TestError> {
    // the rows of each table, and the physical cores the shard keeps off: a taskset places only the
    // client's threads
    let count: u64 = std::env::var("SHOAL_O177_ROWS")
        .ok()
        .and_then(|rows| rows.parse().ok())
        .unwrap_or(200_000);
    let exclude: Vec<usize> = std::env::var("SHOAL_O177_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    for body in [64usize, 1_000] {
        // a node of its own for each size, under the directory named or cargo's own
        let temp_dir = match std::env::var("SHOAL_O177_DIR") {
            Ok(dir) => {
                std::fs::create_dir_all(&dir)?;
                tempfile::TempDir::new_in(dir)?
            }
            Err(_) => utils::test_dir(),
        };
        // one shard with room for every row resident
        let mut conf = utils::build_single_shard_config(&temp_dir);
        conf.resources.memory = 2 << 30;
        conf.resources.exclude_cores.clone_from(&exclude);
        // the cores named, or else cores nothing else pins, said where (item 472)
        utils::place_timing(&mut conf);
        let (client, pool) = start(conf).await?;
        utils::report_placement(pool.shard_cpus());
        let rows: Vec<Item> = (0..count).map(|id| sized_item(id, body)).collect();
        insert_items(&client, &rows).await?;
        drop(rows);
        // every way three times, a JSON line a run
        for (way, partitions, page) in COPY_WAYS {
            for run in 0..3 {
                let line = body_run(&client, &pool, ("resident", body, way, run), partitions, page, count).await?;
                println!("{line}");
            }
        }
        pool.exit()?;
        drop(client);
    }
    Ok(())
}

/// The rows of a group of O188's events, each group one partition
const EVENTS_A_GROUP: u64 = 100;

/// The kind every filter of O188's harness keeps, one in a hundred
const ENCODE_KIND: u32 = 1;

/// Which of O188's tables a run reads
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EncodeTable {
    /// The unsorted items, one row a partition
    Items,
    /// The sorted events, [`EVENTS_A_GROUP`] rows a partition
    Events,
}

impl EncodeTable {
    /// The table's name in a run's JSON line
    fn name(self) -> &'static str {
        // the items by their one row a partition, the events by their many
        match self {
            Self::Items => "items",
            Self::Events => "events",
        }
    }
}

/// How one of O188's runs reads its table
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EncodeWay {
    /// Every row, in rows at a page's default bounds
    Rows,
    /// One kind in a hundred, in rows
    Filtered,
    /// Each row's title alone, in rows
    Projected,
    /// A sum of every row's kind
    Summed,
}

impl EncodeWay {
    /// The way's name in a run's JSON line
    fn name(self) -> &'static str {
        // each way by what it keeps of a row
        match self {
            Self::Rows => "rows",
            Self::Filtered => "filtered, one kind in a hundred",
            Self::Projected => "projected to its title",
            Self::Summed => "a sum of every row's kind",
        }
    }

    /// The rows the way keeps of a table of some rows, every kind as common as another
    ///
    /// # Arguments
    ///
    /// * `count` - The rows the table holds
    fn kept(self, count: u64) -> u64 {
        // a filter keeps its kind's hundredth, and every other way every row
        match self {
            Self::Filtered => count / 100,
            Self::Rows | Self::Projected | Self::Summed => count,
        }
    }
}

/// The ways O188's harness reads each table: the items every way X42 read them, the events in rows and
/// filtered
const ENCODE_WAYS: [(EncodeTable, EncodeWay); 6] = [
    (EncodeTable::Items, EncodeWay::Rows),
    (EncodeTable::Items, EncodeWay::Filtered),
    (EncodeTable::Items, EncodeWay::Projected),
    (EncodeTable::Items, EncodeWay::Summed),
    (EncodeTable::Events, EncodeWay::Rows),
    (EncodeTable::Events, EncodeWay::Filtered),
];

/// Count every row a started scan hands out, a page at a time
macro_rules! rows_of {
    ($scan:expr) => {{
        // every page taken, its rows counted
        let mut scan = $scan;
        let mut read = 0u64;
        while let Some(page) = scan.next_page().await {
            read += page?.len() as u64;
        }
        read
    }};
}

/// Read one of O188's tables whole one way through the client, and say how many rows it kept
///
/// # Arguments
///
/// * `client` - The client
/// * `table` - The table
/// * `way` - How it is read
async fn read_encode_way(client: &Shoal<ExecDbClient>, table: EncodeTable, way: EncodeWay) -> Result<u64, TestError> {
    // each table's own scan, as the way asks it
    Ok(match (table, way) {
        (EncodeTable::Items, EncodeWay::Rows) => rows_of!(client.scan(ItemScan::new()).start().await?),
        (EncodeTable::Items, EncodeWay::Filtered) => {
            let filter = ItemFilter {
                kind: Some(vec![ENCODE_KIND]),
                ..Default::default()
            };
            rows_of!(client.scan(ItemScan::new().filters(filter)).start().await?)
        }
        (EncodeTable::Items, EncodeWay::Projected) => {
            rows_of!(client.scan(ItemScan::new().projection::<ItemTitle>()).start().await?)
        }
        (EncodeTable::Items, EncodeWay::Summed) => {
            let asked = shoal::aggregates::Aggregates::new().sum(ItemAggregate::Kind);
            let mut running = client.aggregate(ItemScan::new(), asked).start().await?;
            running.total().await?.rows
        }
        (EncodeTable::Events, EncodeWay::Rows) => rows_of!(client.scan(EventScan::new()).start().await?),
        (EncodeTable::Events, EncodeWay::Filtered) => {
            let filter = EventFilter {
                kind: Some(vec![ENCODE_KIND]),
                ..Default::default()
            };
            rows_of!(client.scan(EventScan::new().filters(filter)).start().await?)
        }
        (EncodeTable::Events, other) => panic!("the events are never read {}", other.name()),
    })
}

/// One kind of loop step's figures across a run, the later less the earlier, as JSON
///
/// # Arguments
///
/// * `was` - The step kind's totals before the run
/// * `now` - Its totals after
fn step_figures(was: &StepTotals, now: &StepTotals) -> serde_json::Value {
    // each figure the later less the earlier
    serde_json::json!({
        "steps": now.steps - was.steps,
        "wall_ns": now.wall_ns - was.wall_ns,
        "cpu_ns": now.cpu_ns - was.cpu_ns,
        "keys": now.keys - was.keys,
        "rows": now.rows - was.rows,
        "bytes": now.bytes - was.bytes,
    })
}

/// Read one of O188's tables whole one way through the client, over its connection to the node, and
/// say what the run cost the node, its captures and its encode steps apart, as one JSON line
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `labels` - The run's items' body size and its number
/// * `table` - The table read
/// * `way` - How it is read
/// * `count` - The rows the table holds
async fn encode_run(
    client: &Shoal<ExecDbClient>,
    pool: &ShoalPool<ExecDb>,
    labels: (usize, usize),
    table: EncodeTable,
    way: EncodeWay,
    count: u64,
) -> Result<serde_json::Value, TestError> {
    let (body, run) = labels;
    let before = walks(pool);
    // every thread's time on its cpu, the node's executors' and the client's alike (O177)
    let threads_before = threads_cpu();
    let started = Instant::now();
    let read = read_encode_way(client, table, way).await?;
    let took = started.elapsed();
    let threads = threads_cpu_between(&threads_before, &threads_cpu());
    // the node's executors are the shards' threads, its connection's writer among them; every other
    // thread is the client's, the test's own and its runtime's workers
    let cpu: u64 = threads.iter().filter(|(name, _)| name.starts_with("unnamed-")).map(|(_, nanos)| nanos).sum();
    let client_cpu: u64 = threads.iter().filter(|(name, _)| !name.starts_with("unnamed-")).map(|(_, nanos)| nanos).sum();
    let after = walks(pool);
    let kept = way.kept(count);
    assert_eq!(read, kept, "{} {} kept {read} rows", table.name(), way.name());
    // the scan class's own figures, the later less the earlier: its captures and its encode steps apart
    let (was, now) = (&before.scan, &after.scan);
    let captures = step_figures(&was.captures.all, &now.captures.all);
    let encodes = step_figures(&was.encodes.all, &now.encodes.all);
    // an encode step's keys and its cpu a key, which a table of a row a partition pays a row
    let encode_steps = now.encodes.all.steps - was.encodes.all.steps;
    let encode_keys = now.encodes.all.keys - was.encodes.all.keys;
    let encode_cpu = now.encodes.all.cpu_ns - was.encodes.all.cpu_ns;
    #[allow(clippy::cast_precision_loss)]
    let keys_a_step = if encode_steps == 0 { 0.0 } else { encode_keys as f64 / encode_steps as f64 };
    #[allow(clippy::cast_precision_loss)]
    let cpu_a_key = if encode_keys == 0 { 0.0 } else { encode_cpu as f64 / encode_keys as f64 };
    Ok(serde_json::json!({
        "allocator": allocator_name(),
        "poll_clock": poll_clock_name(),
        "table": table.name(),
        "body_bytes": body,
        "way": way.name(),
        "run": run,
        "seconds": took.as_secs_f64(),
        "rows": count,
        "kept": read,
        "pages": after.client.answered - before.client.answered,
        "shards_cpu_ns": cpu,
        "client_cpu_ns": client_cpu,
        "threads_cpu_ns": threads,
        "captures": captures,
        "encodes": encodes,
        "encode_keys_a_step": keys_a_step,
        "encode_cpu_a_key_ns": cpu_a_key,
        "merge_cpu_ns": now.merge_cpu_ns - was.merge_cpu_ns,
        "task_cpu_ns": now.task_cpu_ns - was.task_cpu_ns,
        "resident": now.resident - was.resident,
        "reads": now.reads - was.reads,
    }))
}

/// Write events, five hundred a bundle, every one acknowledged
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The events
async fn insert_events(client: &Shoal<ExecDbClient>, rows: &[Event]) -> Result<(), TestError> {
    for chunk in rows.chunks(500) {
        // a bundle of the chunk's inserts, each answered without an error
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    Ok(())
}

/// An event of a group, of a kind its place gives, a hundred kinds in turn
///
/// # Arguments
///
/// * `at` - Its place among every event
/// * `body` - The bytes of its body
fn event(at: u64, body: usize) -> Event {
    Event {
        group: at / EVENTS_A_GROUP,
        seq: at % EVENTS_A_GROUP,
        // truncation cannot happen: the remainder is under a hundred
        #[allow(clippy::cast_possible_truncation)]
        kind: (at % 100) as u32,
        body: "e".repeat(body),
    }
}

/// What a resident scan's encode steps cost their shard's loop
/// ([O188](../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)):
/// unsorted items of 64 bytes and of a kibibyte, one a partition, each table read whole through the
/// client every way X42 read it, in rows, filtered to one kind in a hundred, projected to its title, and
/// summed; and beside the kibibyte items as many sorted events of a kibibyte, a hundred a partition,
/// read in rows and filtered. Every row resident. Each run says its captures and its encode steps apart,
/// each kind's steps, own cpu, keys, rows and bytes, an encode step's keys and its cpu a key, beside its
/// pages' merges and tasks, the shard thread's cpu and the client's, three runs a way, a JSON line each.
/// A measurement, not a check: run it on a quiet host in release, its storage on a filesystem that reads
/// directly, its shard placed by the physical cores it keeps off and the client by a taskset.
/// `SHOAL_O188_ROWS` sets the rows of each table (200,000), for a quick run, and
/// `SHOAL_SCAN_CPU_ALLOCATOR=mimalloc` runs the binary on the allocator a node program runs with, the
/// system's otherwise; each line names it
///
/// `SHOAL_O188_DIR=/optane/o188 SHOAL_O188_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture --exact what_an_encode_step_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a resident scan's encode steps cost, printed rather than judged"]
async fn what_an_encode_step_costs() -> Result<(), TestError> {
    // the rows of each table, and the physical cores the shard keeps off: a taskset places only the
    // client's threads
    let count: u64 = std::env::var("SHOAL_O188_ROWS")
        .ok()
        .and_then(|rows| rows.parse().ok())
        .unwrap_or(200_000);
    let exclude: Vec<usize> = std::env::var("SHOAL_O188_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    for body in [64usize, 1_000] {
        // a node of its own for each size, under the directory named or cargo's own
        let temp_dir = match std::env::var("SHOAL_O188_DIR") {
            Ok(dir) => {
                std::fs::create_dir_all(&dir)?;
                tempfile::TempDir::new_in(dir)?
            }
            Err(_) => utils::test_dir(),
        };
        // one shard with room for every row resident
        let mut conf = utils::build_single_shard_config(&temp_dir);
        conf.resources.memory = 2 << 30;
        conf.resources.exclude_cores.clone_from(&exclude);
        // the cores named, or else cores nothing else pins, said where (item 472)
        utils::place_timing(&mut conf);
        let (client, pool) = start(conf).await?;
        utils::report_placement(pool.shard_cpus());
        let rows: Vec<Item> = (0..count).map(|id| sized_item(id, body)).collect();
        insert_items(&client, &rows).await?;
        drop(rows);
        // the events beside the kibibyte items alone, a hundred a partition
        if body == 1_000 {
            let events: Vec<Event> = (0..count).map(|at| event(at, body)).collect();
            insert_events(&client, &events).await?;
        }
        // every way of the tables this node holds three times, a JSON line a run
        for (table, way) in ENCODE_WAYS {
            if table == EncodeTable::Events && body != 1_000 {
                continue;
            }
            for run in 0..3 {
                let line = encode_run(&client, &pool, (body, run), table, way, count).await?;
                println!("{line}");
            }
        }
        pool.exit()?;
        drop(client);
    }
    Ok(())
}

/// The node's shard threads' own figures from the kernel, every `unnamed-` executor's summed: its time on
/// its cpu and its runs from `schedstat`, and its user and system time from `stat`
/// ([O189](../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
#[derive(Debug, Clone, Copy, Default)]
struct ShardThreads {
    /// Their time on their cpus, in nanoseconds
    on_cpu_ns: u64,
    /// The times they were put on their cpus, which a thread that parks and wakes adds one to each wake
    runs: u64,
    /// Their time in user mode, in clock ticks
    user_ticks: u64,
    /// Their time in the kernel, in clock ticks
    system_ticks: u64,
}

impl ShardThreads {
    /// Read the shard threads' figures now
    fn read() -> Self {
        let mut threads = ShardThreads::default();
        let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
            return threads;
        };
        for task in tasks.flatten() {
            let path = task.path();
            // only the node's executors, which glommio names `unnamed-` and a number
            let Ok(name) = std::fs::read_to_string(path.join("comm")) else {
                continue;
            };
            if !name.trim().starts_with("unnamed-") {
                continue;
            }
            // a thread that ended between the listing and the reads is skipped
            let (Ok(schedstat), Ok(stat)) =
                (std::fs::read_to_string(path.join("schedstat")), std::fs::read_to_string(path.join("stat")))
            else {
                continue;
            };
            // schedstat's first figure is its time on its cpu, its third its runs
            let figures: Vec<u64> = schedstat.split_whitespace().filter_map(|figure| figure.parse().ok()).collect();
            threads.on_cpu_ns += figures.first().copied().unwrap_or(0);
            threads.runs += figures.get(2).copied().unwrap_or(0);
            // stat's fields after its name's closing parenthesis start at its third, so utime and stime,
            // its fourteenth and fifteenth, are the twelfth and thirteenth after it
            let after = stat.rsplit_once(')').map_or("", |(_, rest)| rest);
            let fields: Vec<&str> = after.split_whitespace().collect();
            threads.user_ticks += fields.get(11).and_then(|ticks| ticks.parse().ok()).unwrap_or(0);
            threads.system_ticks += fields.get(12).and_then(|ticks| ticks.parse().ok()).unwrap_or(0);
        }
        threads
    }

    /// What the threads spent between an earlier read and this one, as JSON, the ticks in nanoseconds
    ///
    /// # Arguments
    ///
    /// * `was` - The earlier read
    fn since(&self, was: &ShardThreads) -> serde_json::Value {
        // the kernel's clock ticks a second, 100 on every Linux this runs on
        // SAFETY: sysconf reads a constant of the system and writes nothing
        let ticks = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).unwrap_or(100).max(1);
        let tick_ns = 1_000_000_000 / ticks;
        serde_json::json!({
            "on_cpu_ns": self.on_cpu_ns.saturating_sub(was.on_cpu_ns),
            "runs": self.runs.saturating_sub(was.runs),
            "user_ns": self.user_ticks.saturating_sub(was.user_ticks) * tick_ns,
            "system_ns": self.system_ticks.saturating_sub(was.system_ticks) * tick_ns,
        })
    }
}

/// The monotonic clock now, in nanoseconds: the clock `perf record -k mono` stamps its samples with, so a
/// profile's samples are put in the run they fell in (O189)
fn monotonic_ns() -> u64 {
    // SAFETY: a zeroed timespec is a valid value of a plain C struct, and only an out parameter
    let mut now: libc::timespec = unsafe { std::mem::zeroed() };
    // SAFETY: CLOCK_MONOTONIC is a clock every Linux has, and the pointer is to a timespec that lives across
    // the call; the call writes nothing else
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
    let secs = u64::try_from(now.tv_sec).unwrap_or(0);
    let nanos = u64::try_from(now.tv_nsec).unwrap_or(0);
    secs * 1_000_000_000 + nanos
}

/// One part of a page's polls across a run, the later less the earlier, as JSON
///
/// # Arguments
///
/// * `was` - The part's figures before the run
/// * `now` - Its figures after
fn poll_figures(
    was: &shoal::shared::protocol::stats::PollFigures,
    now: &shoal::shared::protocol::stats::PollFigures,
) -> serde_json::Value {
    // each figure the later less the earlier
    let past: [u64; 3] = [0, 1, 2].map(|at| now.past[at] - was.past[at]);
    serde_json::json!({
        "polls": now.polls - was.polls,
        "cpu_ns": now.cpu_ns - was.cpu_ns,
        "past": past,
    })
}

/// The ways O189's harness reads its items, every way X42 read them
const MERGE_WAYS: [EncodeWay; 4] = [EncodeWay::Rows, EncodeWay::Filtered, EncodeWay::Projected, EncodeWay::Summed];

/// Read O189's items whole one way through the client, over its connection to the node, and say what the
/// run cost the node, its pages' merges, readers and tasks apart with their polls, as one JSON line
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `labels` - The run's state, its items' body size and its number
/// * `way` - How it is read
/// * `count` - The rows the table holds
async fn merge_run(
    client: &Shoal<ExecDbClient>,
    pool: &ShoalPool<ExecDb>,
    labels: (&str, usize, usize),
    way: EncodeWay,
    count: u64,
) -> Result<serde_json::Value, TestError> {
    let (state, body, run) = labels;
    let before = walks(pool);
    // every thread's time on its cpu, the node's executors' and the client's alike (O177), and the shard
    // threads' runs and modes
    let threads_before = threads_cpu();
    let shards_before = ShardThreads::read();
    let started_mono = monotonic_ns();
    let started = Instant::now();
    let read = read_encode_way(client, EncodeTable::Items, way).await?;
    let took = started.elapsed();
    let ended_mono = monotonic_ns();
    let shards = ShardThreads::read().since(&shards_before);
    let threads = threads_cpu_between(&threads_before, &threads_cpu());
    // the node's executors are the shards' threads, its connection's writer among them; every other
    // thread is the client's, the test's own and its runtime's workers
    let cpu: u64 = threads.iter().filter(|(name, _)| name.starts_with("unnamed-")).map(|(_, nanos)| nanos).sum();
    let client_cpu: u64 = threads.iter().filter(|(name, _)| !name.starts_with("unnamed-")).map(|(_, nanos)| nanos).sum();
    let after = walks(pool);
    // a filter keeps the ids of its kind, which a table of rows not a multiple of a hundred holds one
    // more of if its last hundred reaches the kind
    let kept = match way {
        EncodeWay::Filtered => count / 100 + u64::from(count % 100 > u64::from(ENCODE_KIND)),
        other => other.kept(count),
    };
    assert_eq!(read, kept, "{state} {body} {} kept {read} rows", way.name());
    // the scan class's own figures, the later less the earlier
    let (was, now) = (&before.scan, &after.scan);
    Ok(serde_json::json!({
        "allocator": allocator_name(),
        "poll_clock": poll_clock_name(),
        "state": state,
        "body_bytes": body,
        "rows": count,
        "way": way.name(),
        "run": run,
        "seconds": took.as_secs_f64(),
        "started_mono_ns": started_mono,
        "ended_mono_ns": ended_mono,
        "kept": read,
        "pages": after.client.answered - before.client.answered,
        "walks": now.pages - was.pages,
        "partitions": now.partitions - was.partitions,
        "resident": now.resident - was.resident,
        "archived": now.archived - was.archived,
        "reads": now.reads - was.reads,
        "map_reads": now.map_reads - was.map_reads,
        "map_cached": now.map_cached - was.map_cached,
        "validated_bytes": after.validated_bytes - before.validated_bytes,
        "busy_us": after.busy_us - before.busy_us,
        "take_waits": after.take_waits - before.take_waits,
        "take_wait_us": after.take_wait_us - before.take_wait_us,
        "read_waits": after.read_waits - before.read_waits,
        "read_wait_us": after.read_wait_us - before.read_wait_us,
        "shards_cpu_ns": cpu,
        "shard_threads": shards,
        "client_cpu_ns": client_cpu,
        "threads_cpu_ns": threads,
        "captures": step_figures(&was.captures.all, &now.captures.all),
        "encodes": step_figures(&was.encodes.all, &now.encodes.all),
        "merge_cpu_ns": now.merge_cpu_ns - was.merge_cpu_ns,
        "task_cpu_ns": now.task_cpu_ns - was.task_cpu_ns,
        "merges": poll_figures(&was.polls.merges, &now.polls.merges),
        "readers": poll_figures(&was.polls.readers, &now.polls.readers),
        "tasks": poll_figures(&was.polls.tasks, &now.polls.tasks),
        // what its waves read on past their tablets and its walks took kept, with no read (O191)
        "read_on": if shoal::server::faults::read_on_held() { "held" } else { "on" },
        "records_read_on": now.read_on - was.read_on,
        "kept_records": now.kept - was.kept,
    }))
}

/// What a scan page's merge costs its shard
/// ([O189](../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows)):
/// unsorted items of 64 bytes and of a kibibyte, one a partition, and kibibyte items at a quarter of the
/// rows, so a tablet's walk holds about 12 partitions where the others' hold about 49, each a node of its
/// own of one shard. Each table read whole through the client every way X42 read it, in rows, filtered
/// to one kind in a hundred, projected to its title and summed, resident and then archived. Each run says
/// its walks, partitions, reads and the map's, its pages' merges, wave readers and tasks apart, each with
/// its polls and own cpu, its captures and encode steps, the shard thread's cpu, runs and user and system
/// time, the client's cpu and its device's waits, and its start and end on the monotonic clock, three
/// runs a way, a JSON line each. A measurement, not a check: run it on a quiet host in release, its
/// storage on a filesystem that reads directly, its shard placed by the physical cores it keeps off and
/// the client by a taskset. `SHOAL_O189_ROWS` sets the rows of the full tables (200,000), for a quick run,
/// and `SHOAL_SCAN_CPU_ALLOCATOR=mimalloc` runs the binary on the allocator a node program runs with.
/// `SHOAL_O191_AB` runs every way eight times instead, a page's reading on held and on alternating, the
/// first of each pair alternating too, each line saying its side and what was read on and kept
/// ([O191](../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)).
/// Since [O212](../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)
/// each part's own cpu is its polls' wall, as a node counts it, unless `SHOAL_EXACT_POLL_CPU=1` asks for
/// its thread's clock, which O189's figures were read by; each line names the clock
///
/// `SHOAL_O189_DIR=/optane/o189 SHOAL_O189_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture --exact what_a_merge_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a scan page's merge costs, printed rather than judged"]
async fn what_a_merge_costs() -> Result<(), TestError> {
    // the clock its pages' parts read their own cpu by, the wall unless the environment asks (O212)
    arm_poll_clock();
    // the rows of the full tables, and the physical cores the shard keeps off: a taskset places only the
    // client's threads
    let count: u64 = std::env::var("SHOAL_O189_ROWS")
        .ok()
        .and_then(|rows| rows.parse().ok())
        .unwrap_or(200_000);
    let exclude: Vec<usize> = std::env::var("SHOAL_O189_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // each node's items: their body's bytes and their rows, the last a quarter of the rows a tablet
    for (body, rows) in [(64usize, count), (1_000, count), (1_000, count / 4)] {
        // a node of its own for each, under the directory named or cargo's own
        let temp_dir = match std::env::var("SHOAL_O189_DIR") {
            Ok(dir) => {
                std::fs::create_dir_all(&dir)?;
                tempfile::TempDir::new_in(dir)?
            }
            Err(_) => utils::test_dir(),
        };
        // one shard with room for every row resident
        let mut conf = utils::build_single_shard_config(&temp_dir);
        conf.resources.memory = 2 << 30;
        conf.resources.exclude_cores.clone_from(&exclude);
        // the cores named, or else cores nothing else pins, said where (item 472)
        utils::place_timing(&mut conf);
        let (client, pool) = start(conf.clone()).await?;
        utils::report_placement(pool.shard_cpus());
        let items: Vec<Item> = (0..rows).map(|id| sized_item(id, body)).collect();
        insert_items(&client, &items).await?;
        drop(items);
        let mut node = Some((client, pool));
        for state in ["resident", "archived"] {
            // archived: a start that compacts its logs, then one at the least budget, which evicts every
            // row it archived (O175's sequence)
            if state == "archived" {
                let (client, pool) = node.take().expect("a node");
                pool.exit()?;
                drop(client);
                let (client, pool) = start(conf.clone()).await?;
                pool.exit()?;
                drop(client);
                conf.resources.memory = 1;
                let (client, pool) = start(conf.clone()).await?;
                until_archived(&client, &pool).await?;
                node = Some((client, pool));
            }
            let (client, pool) = node.as_ref().expect("a node");
            // every way three times, or O191's sides alternating eight, a JSON line a run
            let sides: &[bool] = if std::env::var("SHOAL_O191_AB").is_ok() {
                &[true, false, false, true, true, false, false, true]
            } else {
                &[false, false, false]
            };
            for way in MERGE_WAYS {
                for (run, held) in sides.iter().enumerate() {
                    shoal::server::faults::hold_read_on(*held);
                    let line = merge_run(client, pool, (state, body, run), way, rows).await;
                    shoal::server::faults::hold_read_on(false);
                    println!("{}", line?);
                }
            }
        }
        let (client, pool) = node.take().expect("a node");
        pool.exit()?;
        drop(client);
    }
    Ok(())
}

/// The lengths of the titles no row holds that one of O234's filters names
/// ([O234](../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TitleShape {
    /// Titles of eleven and ten bytes in turn, the lengths nearly every row's title has, so a lookup's
    /// lengths let nearly every row through to its hash
    RowsLengths,
    /// Titles of twelve bytes, a length no row's title has
    LengthsLacked,
}

impl TitleShape {
    /// The shape's name in a run's JSON line
    fn name(self) -> &'static str {
        // each by the lengths its absent titles take
        match self {
            TitleShape::RowsLengths => "rows' lengths",
            TitleShape::LengthsLacked => "lengths lacked",
        }
    }
}

/// Which of O234's twin tables a way scans
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TitleTable {
    /// The items, whose titles a filter looks up past its cut-over
    Items,
    /// The line items, whose titles a filter always searches in a line
    LineItems,
}

impl TitleTable {
    /// The table's name in a run's JSON line
    fn name(self) -> &'static str {
        // each by how its filter of titles is matched
        match self {
            TitleTable::Items => "items",
            TitleTable::LineItems => "line items",
        }
    }
}

/// How many titles O234's filters name: 3, which every build searches in a line, and counts past O207's
/// cut-over of 4
const TITLE_COUNTS: [usize; 5] = [3, 5, 10, 20, 30];

/// The titles one of O234's filters names: the three titles the table holds that O207's filters of titles
/// alone name, then titles no row holds, of the rows' lengths or of a length they lack
///
/// # Arguments
///
/// * `shape` - The lengths of the titles no row holds
/// * `named` - How many titles the filter names
/// * `count` - The rows the table holds
fn titles_of_shape(shape: TitleShape, named: usize, count: u64) -> Vec<String> {
    // the held titles, one in a hundred from the kind, as `spec_filter` names them
    let held = (u64::from(SPEC_KIND)..count)
        .step_by(100)
        .take(SPEC_HELD_TITLES)
        .map(|id| format!("item {id}"));
    // then titles no row holds
    let absent = (0u64..).map(move |at| match shape {
        // eleven bytes past the table's last item, and ten no item's title takes, in turn
        TitleShape::RowsLengths if at % 2 == 0 => format!("item {}", count + at),
        TitleShape::RowsLengths => format!("itemx{at:05}"),
        // twelve bytes, past every item's
        TitleShape::LengthsLacked => format!("item {}", 2_000_000 + at),
    });
    held.chain(absent).take(named).collect()
}

/// A line item twin to an item: the same key, kind, title and body
///
/// # Arguments
///
/// * `item` - The item
fn line_item_of(item: &Item) -> LineItem {
    LineItem {
        id: item.id,
        kind: item.kind,
        title: item.title.clone(),
        body: item.body.clone(),
    }
}

/// Write line items through the client, a bundle at a time, as `insert_items` writes items
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The line items
async fn insert_line_items(client: &Shoal<ExecDbClient>, rows: &[LineItem]) -> Result<(), TestError> {
    for chunk in rows.chunks(500) {
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    Ok(())
}

/// Scan one of O234's twin tables whole by a filter of titles alone through the client, over its
/// connection to the node, and say what the run cost the node, as one JSON line
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `labels` - The table, the shape of its titles, how many it names, and the run's number
/// * `count` - The rows the table holds
async fn title_run(
    client: &Shoal<ExecDbClient>,
    pool: &ShoalPool<ExecDb>,
    labels: (TitleTable, TitleShape, usize, usize),
    count: u64,
) -> Result<serde_json::Value, TestError> {
    let (table, shape, named, run) = labels;
    let titles = titles_of_shape(shape, named, count);
    // the rows it keeps: the items its titles name, an item's title its id's
    let kept = titles
        .iter()
        .filter(|title| {
            title
                .strip_prefix("item ")
                .and_then(|id| id.parse::<u64>().ok())
                .is_some_and(|id| id < count)
        })
        .count() as u64;
    // the scan its table asks, built before the run so it times only the scan
    let (items_ask, line_ask) = match table {
        TitleTable::Items => (Some(ItemScan::new().filters(ItemFilter { kind: None, title: Some(titles) })), None),
        TitleTable::LineItems => (
            None,
            Some(LineItemScan::new().filters(LineItemFilter { kind: None, title: Some(titles) })),
        ),
    };
    let before = walks(pool);
    let cpu_before = shards_cpu();
    let started = Instant::now();
    // every row the filter keeps, handed out a page at a time
    let read = match (items_ask, line_ask) {
        (Some(ask), _) => rows_of!(client.scan(ask).start().await?),
        (None, Some(ask)) => rows_of!(client.scan(ask).start().await?),
        (None, None) => unreachable!("every table asks a scan"),
    };
    let took = started.elapsed();
    let cpu = shards_cpu().saturating_sub(cpu_before);
    let after = walks(pool);
    assert_eq!(read, kept, "{} by {named} titles of the {} kept {read} rows", table.name(), shape.name());
    // the scan class's own figures, the later less the earlier
    let (was, now) = (&before.scan, &after.scan);
    let steps = |figures: &ScanFigures| figures.scan.captures.all.cpu_ns + figures.scan.encodes.all.cpu_ns;
    Ok(serde_json::json!({
        "way": format!("{}, {named} titles, {}", table.name(), shape.name()),
        "table": table.name(),
        "shape": shape.name(),
        "titles": named,
        "run": run,
        "allocator": allocator_name(),
        "seconds": took.as_secs_f64(),
        "rows": read,
        "pages": after.client.answered - before.client.answered,
        "walks": now.pages - was.pages,
        "resident": now.resident - was.resident,
        "reads": now.reads - was.reads,
        "shards_cpu_ns": cpu,
        "steps_cpu_ns": steps(&after) - steps(&before),
        "task_cpu_ns": now.task_cpu_ns - was.task_cpu_ns,
    }))
}

/// What a filter of titles alone costs a resident scan looked up, against the same filter searched in a
/// line
/// ([O234](../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation)):
/// unsorted items of 64 bytes, one a partition, on one shard, and the same rows again as line items,
/// whose titles are of a type the derive never looks up. Each table is scanned whole in rows at a page's
/// default bounds by 3, 5, 10, 20 and 30 titles alone: the three O207's filters of titles alone name,
/// which every way keeps, then titles no row holds, of the rows' lengths (eleven and ten bytes in turn)
/// or of a length they lack (twelve). By 3 titles both tables search in a line, so the two are held to
/// costing alike; past the items' cut-over the items look their titles up and the line items search.
///
/// Each run's wall time, its pages and the node's shard thread's cpu, three runs a way taken in turn, a
/// JSON line each. A measurement, not a check: run it on a quiet host in release, its shard placed by
/// the physical cores it keeps off. `SHOAL_O234_ROWS` sets each table's rows (200,000), for a quick run,
/// and `SHOAL_SCAN_CPU_ALLOCATOR=mimalloc` runs it on the node's allocator rather than the system's
///
/// `SHOAL_SCAN_CPU_ALLOCATOR=mimalloc SHOAL_O234_DIR=/optane/o234 SHOAL_O234_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_cpu -- --ignored --nocapture --exact what_a_title_lookup_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a filter of titles costs looked up and searched, printed rather than judged"]
async fn what_a_title_lookup_costs() -> Result<(), TestError> {
    // each table's rows, and the physical cores the shard keeps off: a taskset places only the client's
    // threads
    let count: u64 = std::env::var("SHOAL_O234_ROWS")
        .ok()
        .and_then(|rows| rows.parse().ok())
        .unwrap_or(200_000);
    let exclude: Vec<usize> = std::env::var("SHOAL_O234_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // a node of its own, under the directory named or cargo's own
    let temp_dir = match std::env::var("SHOAL_O234_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // one shard with room for both tables' rows resident
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.memory = 2 << 30;
    conf.resources.exclude_cores.clone_from(&exclude);
    // the cores named, or else cores nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = start(conf).await?;
    utils::report_placement(pool.shard_cpus());
    // the items, then their twins, the same rows in the same order
    let rows: Vec<Item> = (0..count).map(|id| sized_item(id, 64)).collect();
    insert_items(&client, &rows).await?;
    let lines: Vec<LineItem> = rows.iter().map(line_item_of).collect();
    drop(rows);
    insert_line_items(&client, &lines).await?;
    drop(lines);
    // every way once a run, taken in turn, three runs
    for run in 0..3 {
        for named in TITLE_COUNTS {
            for shape in [TitleShape::RowsLengths, TitleShape::LengthsLacked] {
                for table in [TitleTable::Items, TitleTable::LineItems] {
                    let line = title_run(&client, &pool, (table, shape, named, run), count).await?;
                    println!("{line}");
                }
            }
        }
    }
    pool.exit()?;
    drop(client);
    Ok(())
}
