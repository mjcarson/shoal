//! X40: what a page costs to find its place again in a tablet many pages deep, priced
//!
//! An ignored timing, never a benchmark, run in release on a quiet host
//! ([X40](../../docs/src/future-work/scans/spikes.md#x40-saved-positions-between-pages-priced)):
//!
//! ```text
//! cargo test --release -p shoal --test scan_depth -- --ignored --nocapture
//! ```
//!
//! A planned page looks at every resident key of its tablet on every page, so a tablet many pages
//! deep pays that pass once a page. This measures K_max, what a 6 GiB node holds resident of a
//! table of the smallest rows a schema can declare over its 4,096 tablets, then reads one tablet at
//! K_max and at four times it a page at a time, resident and from its archives after a restart, and
//! one sorted partition cut across pages, each page's capture parts and steps read from its shard.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::Conf;
use shoal::shared::placement::tablet_of;
use shoal::shared::protocol::scan::TabletSet;
use shoal::shared::protocol::stats::{ScanFigures, WalkClassFigures};
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::time::{Duration, Instant};

mod utils;

use utils::TestError;

/// The smallest row a table can hold: its partition key alone
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DepthDb")]
pub struct Key {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
}

/// A row of a sorted table, many to a partition
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DepthDb")]
pub struct Piece {
    /// The partition key
    #[shoal(partition)]
    pub group: u64,
    /// Where in the partition
    #[shoal(sort)]
    pub seq: u64,
    /// Some bytes
    pub body: String,
}

/// A schema of the two
#[db]
pub struct DepthDb {
    /// Partitions of a key alone
    pub keys: PersistentUnsortedTable<Key, FileSystem>,
    /// One partition of many rows
    pub pieces: PersistentSortedTable<Piece, FileSystem>,
}

/// The node's memory the depth is priced at, the lab's
const LAB_NODE_MEMORY: usize = 6 << 30;

/// The lab node's shards, titan's
const LAB_SHARDS: usize = 5;

/// The rows of the cut partition
const PIECES: u64 = 100_000;

/// What one page cost its shard and its client
#[derive(Debug, Default, Clone, Copy)]
struct PageCost {
    /// Resident keys its capture looked at
    keys: u64,
    /// Its keys looked at, kept, selected and sorted, in nanoseconds
    keys_ns: u64,
    /// Its keys planned, in nanoseconds
    plan_ns: u64,
    /// Its archive's view taken, in nanoseconds
    view_ns: u64,
    /// Its capture's wall on its loop, in nanoseconds
    capture_ns: u64,
    /// Its encode steps' wall on its loop, in nanoseconds
    encode_ns: u64,
    /// Its partitions read from memory and from archives
    resident: u64,
    /// Its partitions read from archives
    archived: u64,
    /// Its rows
    rows: u64,
    /// The client's wait for it, in nanoseconds
    wall_ns: u64,
}

impl PageCost {
    /// Its time on its shard: its capture and its encode steps
    fn on_shard_ns(&self) -> u64 {
        self.capture_ns + self.encode_ns
    }
}

/// A shard's figures of its scan pages
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<DepthDb>) -> WalkClassFigures {
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures =
            serde_json::from_value(answer.expect("a shard's walk figures")).expect("walk figures read back");
        figures.absorb(&shard);
    }
    figures.scan
}

/// What one page cost, between a shard's figures before it and after it
///
/// # Arguments
///
/// * `before` - The figures before the page
/// * `after` - The figures after it
/// * `rows` - Its rows
/// * `wall` - The client's wait for it
fn cost_of(before: &WalkClassFigures, after: &WalkClassFigures, rows: usize, wall: Duration) -> PageCost {
    let (now, then) = (&after.capture_parts.all, &before.capture_parts.all);
    PageCost {
        keys: after.captures.all.keys - before.captures.all.keys,
        keys_ns: now.keys_ns - then.keys_ns,
        plan_ns: now.plan_ns - then.plan_ns,
        view_ns: now.view_ns - then.view_ns,
        capture_ns: after.captures.all.wall_ns - before.captures.all.wall_ns,
        encode_ns: after.encodes.all.wall_ns - before.encodes.all.wall_ns,
        resident: after.resident - before.resident,
        archived: after.archived - before.archived,
        rows: rows as u64,
        wall_ns: u64::try_from(wall.as_nanos()).unwrap_or(u64::MAX),
    }
}

/// Write rows a bundle of a thousand at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The rows, as queries
async fn load<Q>(client: &Shoal<DepthDbClient>, rows: impl Iterator<Item = Q>) -> Result<(), TestError>
where
    Q: Into<<DepthDbClient as shoal::shared::traits::QuerySupport>::QueryKinds>,
{
    let mut rows = rows.peekable();
    while rows.peek().is_some() {
        let mut bundle = client.query();
        for row in rows.by_ref().take(1_000) {
            bundle = bundle.add(row);
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    Ok(())
}

/// Read one tablet of a table a page at a time, each page's cost read from its shard
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `tablet` - The tablet
/// * `sorted` - Whether it is the sorted table's
async fn pages_of(
    client: &Shoal<DepthDbClient>,
    pool: &ShoalPool<DepthDb>,
    tablet: u16,
    sorted: bool,
) -> Result<Vec<PageCost>, TestError> {
    let tablets: TabletSet = [tablet].into_iter().collect();
    let mut costs = Vec::new();
    // one stream, so a page is asked only once the one before it was handed out
    if sorted {
        let mut scan = client.scan(PieceScan::new()).tablets(tablets).streams_per_shard(1).start().await?;
        loop {
            let (before, started) = (walks(pool), Instant::now());
            let Some(page) = scan.next_page().await else { break };
            let page = page?;
            costs.push(cost_of(&before, &walks(pool), page.len(), started.elapsed()));
        }
    } else {
        let mut scan = client.scan(KeyScan::new()).tablets(tablets).streams_per_shard(1).start().await?;
        loop {
            let (before, started) = (walks(pool), Instant::now());
            let Some(page) = scan.next_page().await else { break };
            let page = page?;
            costs.push(cost_of(&before, &walks(pool), page.len(), started.elapsed()));
        }
    }
    // a page with no row is a scan's end, not a page of the tablet
    costs.retain(|cost| cost.rows > 0);
    Ok(costs)
}

/// The keys of a table's partitions that one tablet holds, as many as asked
///
/// # Arguments
///
/// * `tablet` - The tablet
/// * `count` - How many
fn keys_in(tablet: u16, count: usize) -> Vec<u64> {
    (0u64..)
        .filter(|id| tablet_of(Key { id: *id }.get_partition_key()) == usize::from(tablet))
        .take(count)
        .collect()
}

/// Microseconds, from nanoseconds
///
/// # Arguments
///
/// * `ns` - The nanoseconds
fn us(ns: u64) -> f64 {
    ns as f64 / 1_000.0
}

/// Print a run of pages, the first, the middle and the last, and return the worst keys and plan, the
/// keys pass's share of the pages' time on the shard, and the last pages' cost against the first's
///
/// # Arguments
///
/// * `label` - What was read
/// * `costs` - Each page's cost, in order
fn report(label: &str, costs: &[PageCost]) -> (f64, f64, f64) {
    println!("\n{label}: {} pages", costs.len());
    println!("| Page | Keys looked at | Keys, µs | Plan, µs | View, µs | Capture, µs | Encodes, µs | Resident | Archived | Rows | Client's wait, µs |");
    println!("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |");
    let shown: Vec<usize> = match costs.len() {
        0 => Vec::new(),
        1..=6 => (0..costs.len()).collect(),
        n => vec![0, 1, n / 2, n - 2, n - 1],
    };
    for index in shown {
        let cost = costs[index];
        println!(
            "| {} | {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {} | {} | {} | {:.1} |",
            index + 1,
            cost.keys,
            us(cost.keys_ns),
            us(cost.plan_ns),
            us(cost.view_ns),
            us(cost.capture_ns),
            us(cost.encode_ns),
            cost.resident,
            cost.archived,
            cost.rows,
            us(cost.wall_ns)
        );
    }
    // the worst keys and plan, the keys pass's share of the time on the shard, and the last pages against the first
    let worst = costs.iter().map(|cost| us(cost.keys_ns + cost.plan_ns)).fold(0.0, f64::max);
    let keys: u64 = costs.iter().map(|cost| cost.keys_ns).sum();
    let on_shard: u64 = costs.iter().map(PageCost::on_shard_ns).sum();
    let share = if on_shard == 0 { 0.0 } else { keys as f64 / on_shard as f64 };
    let tail = costs.len().saturating_sub(costs.len() / 10).max(1).min(costs.len());
    let last: Vec<u64> = costs[tail.min(costs.len() - 1)..].iter().map(PageCost::on_shard_ns).collect();
    let first = costs.first().map_or(1, PageCost::on_shard_ns).max(1);
    let last_mean = last.iter().sum::<u64>() as f64 / last.len().max(1) as f64;
    let ratio = last_mean / first as f64;
    println!(
        "worst keys and plan {worst:.1} µs; the keys pass {:.1}% of the pages' time on the shard; the last tenth of the pages {ratio:.2} times the first's",
        share * 100.0
    );
    (worst, share, ratio)
}

/// The ids a scan of one tablet of keys hands out, a page at a time, and the keys each page looked at
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `tablet` - The tablet
/// * `between` - Run after each page, with its index
async fn scan_keys<F, Fut>(
    client: &Shoal<DepthDbClient>,
    pool: &ShoalPool<DepthDb>,
    tablet: u16,
    mut between: F,
) -> Result<(Vec<u64>, Vec<u64>), TestError>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = Result<(), TestError>>,
{
    let tablets: TabletSet = [tablet].into_iter().collect();
    let mut scan = client.scan(KeyScan::new()).tablets(tablets).streams_per_shard(1).start().await?;
    let (mut ids, mut looked) = (Vec::new(), Vec::new());
    loop {
        let before = walks(pool);
        let Some(page) = scan.next_page().await else { break };
        let page = page?;
        if page.is_empty() {
            continue;
        }
        looked.push(walks(pool).captures.all.keys - before.captures.all.keys);
        ids.extend(page.iter().map(|key| key.id));
        between(looked.len()).await?;
    }
    Ok((ids, looked))
}

/// A tablet many pages deep is passed over once: its first page looks at every resident key and
/// saves them, every later page looks at no more than a page's keys, and every key is handed out
/// once, in order ([F150](../../docs/src/features/saved-positions.md))
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deep_tablets_pages_go_on_from_where_the_last_left_its_keys() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<DepthDb>(conf).await?;
    let mut keys = keys_in(5, 20_000);
    load(&client, keys.iter().map(|id| Key { id: *id })).await?;
    let (ids, looked) = scan_keys(&client, &pool, 5, |_| async { Ok(()) }).await?;
    // every key once, in the order their partition keys run
    keys.sort_by_key(|id| Key { id: *id }.get_partition_key());
    assert_eq!(ids, keys, "the tablet's keys were not handed out once each, in order");
    // the first page looked at the whole tablet, every later one at a page's keys
    assert_eq!(looked[0], 20_000, "{looked:?}");
    assert!(looked.len() >= 20, "{} pages", looked.len());
    assert!(looked[1..].iter().all(|keys| *keys <= 1_000), "a later page passed over the tablet: {looked:?}");
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A key added to a tablet while a scan is part way through it moves the tablet's stamp, so the next
/// page passes over the tablet's keys again and hands the new key out, and a key removed meanwhile is
/// not handed out ([F150](../../docs/src/features/saved-positions.md))
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_added_to_a_tablet_mid_scan_is_never_missed() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<DepthDb>(conf).await?;
    let mut keys = keys_in(9, 10_000);
    keys.sort_by_key(|id| Key { id: *id }.get_partition_key());
    load(&client, keys.iter().map(|id| Key { id: *id })).await?;
    // after the second page: a key past where the scan is then, and one not yet handed out removed
    let past = Key { id: keys[2_500] }.get_partition_key();
    let added = keys_in(9, 10_100)
        .into_iter()
        .find(|id| !keys.contains(id) && Key { id: *id }.get_partition_key() > past)
        .expect("a key of the tablet not yet written, past the scan's position");
    let removed = keys[9_000];
    let client_ref = &client;
    let (ids, looked) = scan_keys(&client, &pool, 9, |page| async move {
        if page == 2 {
            load(client_ref, std::iter::once(Key { id: added })).await?;
            let mut gone = client_ref.send(client_ref.query().add(KeyDelete::new(removed))).await?;
            while let Some(answer) = gone.next().await? {
                assert!(answer.error().is_none(), "the delete failed");
            }
        }
        Ok(())
    })
    .await?;
    // the page after the add passed over the tablet again, its stamp having moved
    assert_eq!(looked[1], 1_000, "the second page went on from the first's keys: {looked:?}");
    assert!(looked[2] > 1_000, "a page after a key was added went on from keys saved before it: {looked:?}");
    // the added key handed out, since it lay past where the scan was, and the removed one never
    assert!(ids.contains(&added), "a key added past the scan's position was missed");
    assert!(!ids.contains(&removed), "a key removed before its page was handed out");
    let mut seen = ids.clone();
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen.len(), ids.len(), "a key was handed out twice");
    drop(client);
    pool.exit()?;
    Ok(())
}

/// What a page costs to find its place again in a tablet many pages deep: K_max measured, a tablet at
/// K_max and four times it read resident and archived, and a sorted partition cut across pages, each
/// judged by X40's rule
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn a_deep_tablets_pages_cost() -> Result<(), TestError> {
    // K_max: what a resident partition of a key alone is charged, from a shard's own count of its rows
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.memory = 1 << 30;
    // on a core nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = utils::start_with_conf::<DepthDb>(conf).await?;
    utils::report_placement(pool.shard_cpus());
    let charged = |pool: &ShoalPool<DepthDb>| pool.replication().expect("the node's report").shards[0].memory_bytes;
    let before = charged(&pool);
    let sample = 200_000u64;
    load(&client, (1_000_000_000..1_000_000_000 + sample).map(|id| Key { id })).await?;
    let charge = (charged(&pool) - before) as f64 / sample as f64;
    drop(client);
    pool.exit()?;
    // a lab node keeps all but what it carves out for its rows, over its shards
    let mut lab = Conf::default();
    lab.resources.cores = Some(LAB_SHARDS);
    lab.resources.memory = LAB_NODE_MEMORY;
    lab.resources.node_memory = Some(LAB_NODE_MEMORY);
    let rows_budget = lab.resources.shard_budget(LAB_SHARDS) * LAB_SHARDS;
    let k_max = (rows_budget as f64 / charge / 4096.0) as usize;
    println!("a resident partition of a key alone is charged {charge:.1} bytes; a 6 GiB node of {LAB_SHARDS} shards keeps {rows_budget} bytes for rows; K_max is {k_max} a tablet");
    let mut verdicts = Vec::new();
    // a tablet at K_max and at four times it, resident and after a restart
    for depth in [k_max, 4 * k_max] {
        let temp_dir = utils::test_dir();
        let mut conf = utils::build_single_shard_config(&temp_dir);
        conf.resources.memory = 1 << 30;
        // on a core nothing else pins, said where (item 472)
        utils::place_timing(&mut conf);
        let (client, pool) = utils::start_with_conf::<DepthDb>(conf.clone()).await?;
        utils::report_placement(pool.shard_cpus());
        load(&client, keys_in(0, depth).into_iter().map(|id| Key { id })).await?;
        let resident = pages_of(&client, &pool, 0, false).await?;
        verdicts.push(report(&format!("A tablet of {depth} resident partitions"), &resident));
        drop(client);
        pool.exit()?;
        let (client, pool) = utils::start_with_conf::<DepthDb>(conf).await?;
        let archived = pages_of(&client, &pool, 0, false).await?;
        verdicts.push(report(&format!("The same tablet after a restart"), &archived));
        drop(client);
        pool.exit()?;
    }
    // one sorted partition cut across pages, resident and after a restart
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.memory = 1 << 30;
    // on a core nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = utils::start_with_conf::<DepthDb>(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    let group = 7u64;
    // truncation cannot happen: a tablet is below the count
    #[allow(clippy::cast_possible_truncation)]
    let tablet = tablet_of(Piece { group, seq: 0, body: String::new() }.get_partition_key()) as u16;
    load(&client, (0..PIECES).map(|seq| Piece { group, seq, body: format!("{seq:0100}") })).await?;
    let resident = pages_of(&client, &pool, tablet, true).await?;
    verdicts.push(report(&format!("A sorted partition of {PIECES} rows, resident"), &resident));
    drop(client);
    pool.exit()?;
    let (client, pool) = utils::start_with_conf::<DepthDb>(conf).await?;
    let archived = pages_of(&client, &pool, tablet, true).await?;
    verdicts.push(report("The same partition after a restart", &archived));
    drop(client);
    pool.exit()?;
    // X40's rule, against every run
    let past_bound = verdicts.iter().any(|(worst, _, _)| *worst > 100.0);
    let keys_share = verdicts.iter().any(|(_, share, _)| *share >= 0.10);
    let later_dearer = verdicts[4..].iter().any(|(_, _, ratio)| *ratio >= 1.5);
    println!(
        "\nX40's rule: keys and plan past 100 µs {past_bound}; the keys pass 10% or more of a page's time {keys_share}; a cut partition's later pages 1.5 times its first {later_dearer}"
    );
    Ok(())
}
