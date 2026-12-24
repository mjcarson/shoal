//! Integration tests for aggregates pushed to the shards (F156)
//!
//! A client asks an aggregate of a table: a count of the rows its scan keeps and its terms, sums, leasts and
//! greatests of fields marked `#[shoal(aggregate)]`, each page answering its part as a partial the client
//! folds ([F156](../../docs/src/features/shard-aggregates.md)). These drive a standalone node through the
//! client and hold every total to the client's own arithmetic over the rows it wrote.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::aggregates::{AggregateKind, Aggregates, AggregateFields, Number, Partial};
use shoal::client::{Errors, Shoal};
use shoal::shared::placement::tablet_of;
use shoal::shared::protocol::scan::{ScanEnded, TokenError};
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU8, Ordering};

mod utils;

use utils::TestError;

/// The allocator every allocation of this binary goes to, chosen once, at its first allocation
/// ([O231](../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow))
struct Chosen;

/// Which allocator was chosen: none yet, the system's, or mimalloc
static CHOICE: AtomicU8 = AtomicU8::new(0);

/// The choice standing for the system's allocator
const SYSTEM: u8 = 1;

/// The choice standing for mimalloc, a deployed node's allocator
const MIMALLOC: u8 = 2;

/// The allocator this binary's allocations go to, read from `SHOAL_AGGREGATE_ALLOCATOR` at the first
/// of them and the same for every one after it
fn choice() -> u8 {
    // chosen already: one load
    let chosen = CHOICE.load(Ordering::Relaxed);
    if chosen != 0 {
        return chosen;
    }
    // SAFETY: the name is a nul-terminated literal, and getenv reads the environment, allocating
    // nothing, so it may be called from inside an allocation
    let named = unsafe { libc::getenv(c"SHOAL_AGGREGATE_ALLOCATOR".as_ptr()) };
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

/// Every allocation of this binary, the node's and the client's alike: the system's unless
/// `SHOAL_AGGREGATE_ALLOCATOR=mimalloc` (O231)
#[global_allocator]
static GLOBAL: Chosen = Chosen;

/// A sale, with numbers of every kind an aggregate folds
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TallyDb")]
pub struct Sale {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The region it was made in, which a scan can filter on
    #[shoal(filter)]
    pub region: u32,
    /// How many units it moved
    #[shoal(aggregate)]
    pub units: u32,
    /// What it changed a balance by, below zero as often as above
    #[shoal(aggregate)]
    pub change: i64,
    /// Its price, when it had one
    #[shoal(aggregate)]
    pub price: Option<f64>,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A reading of a sensor, many to a partition
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TallyDb")]
pub struct Reading {
    /// The sensor, which a partition is
    #[shoal(partition)]
    pub sensor: u64,
    /// When it was taken, which its partition is sorted by and an aggregate sums
    #[shoal(sort, aggregate)]
    pub at: u64,
    /// What kind of reading it is, which a scan can filter on
    #[shoal(filter)]
    pub kind: u32,
    /// What it read
    #[shoal(aggregate)]
    pub value: f32,
    /// Some bytes, so a partition grows past a page
    pub body: String,
}

/// A tick of a counter, one small row a partition, so a tablet can hold more of them than one walk hands a page
/// ([O186](../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions))
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TallyDb")]
pub struct Tick {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// What it counted, which an aggregate sums
    #[shoal(aggregate)]
    pub n: u32,
}

/// A schema of two unsorted tables and a sorted one, each with fields that aggregate
#[db]
pub struct TallyDb {
    /// The sales
    pub sales: PersistentUnsortedTable<Sale, FileSystem>,
    /// The readings
    pub readings: PersistentSortedTable<Reading, FileSystem>,
    /// The ticks, small partitions packed into a few tablets (O186)
    pub ticks: PersistentUnsortedTable<Tick, FileSystem>,
}

/// A sale, its numbers a function of its id
///
/// # Arguments
///
/// * `id` - The sale
fn sale(id: u64) -> Sale {
    // every seventh sale has no price
    let price = (id % 7 != 0).then(|| (id % 1000) as f64 * 0.25 + 0.5);
    Sale {
        id,
        region: (id % 5) as u32,
        units: (id % 97) as u32 * 3,
        change: (id as i64 % 211) - 105,
        price,
        body: "s".repeat(300),
    }
}

/// A reading of a sensor, about a kibibyte
///
/// # Arguments
///
/// * `sensor` - The sensor
/// * `at` - When it was taken
fn reading(sensor: u64, at: u64) -> Reading {
    Reading {
        sensor,
        at,
        kind: (at % 3) as u32,
        value: (at % 50) as f32 - 20.5,
        body: format!("{at:08} {}", "r".repeat(1000)),
    }
}

/// The first ids whose partitions lie in some tablets, in id order
///
/// One key in 4,096 lies in a given tablet, so a tablet of more partitions than a walk hands a page takes tens of
/// millions of ids looked at: they are looked at in rounds, each split among a few threads.
///
/// # Arguments
///
/// * `count` - How many ids
/// * `tablets` - The tablets they lie in
/// * `key_of` - An id's partition key in its table
fn ids_in_tablets<K>(count: usize, tablets: std::ops::Range<usize>, key_of: K) -> Vec<u64>
where
    K: Fn(&u64) -> u64 + Copy + Send,
{
    // the ids a round looks at, and the threads it is split among
    const ROUND: u64 = 1 << 24;
    let threads = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get).min(8) as u64;
    let share = ROUND / threads;
    let mut ids: Vec<u64> = Vec::with_capacity(count);
    let mut start = 0u64;
    while ids.len() < count {
        // each thread's share of the round, the ids it found in order, joined in the threads' order
        let found: Vec<Vec<u64>> = std::thread::scope(|scope| {
            let searches: Vec<_> = (0..threads)
                .map(|at| {
                    let low = start + at * share;
                    let tablets = tablets.clone();
                    scope.spawn(move || {
                        (low..low + share)
                            .filter(|id| tablets.contains(&tablet_of(key_of(id))))
                            .collect::<Vec<u64>>()
                    })
                })
                .collect();
            searches
                .into_iter()
                .map(|search| search.join().expect("a search of ids"))
                .collect()
        });
        ids.extend(found.into_iter().flatten());
        start += share * threads;
    }
    // the first of them
    ids.truncate(count);
    ids
}

/// The first ticks whose partitions lie in some tablets, in id order, each counting a function of its id
///
/// # Arguments
///
/// * `count` - How many ticks
/// * `tablets` - The tablets they lie in
fn ticks_in_tablets(count: usize, tablets: std::ops::Range<usize>) -> Vec<Tick> {
    // the ids found, each a tick
    ids_in_tablets(count, tablets, |id| Tick::get_partition_key_from_values(id))
        .into_iter()
        .map(|id| Tick {
            id,
            n: (id % 13) as u32 + 1,
        })
        .collect()
}

/// Write ticks through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The ticks
async fn insert_ticks(client: &Shoal<TallyDbClient>, rows: &[Tick]) -> Result<(), TestError> {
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

/// How many rows a scan of every tick hands out
///
/// # Arguments
///
/// * `client` - The client
async fn ticks_scanned(client: &Shoal<TallyDbClient>) -> Result<u64, TestError> {
    let mut scan = client.scan(TickScan::new()).start().await?;
    let mut rows = 0;
    while let Some(page) = scan.next_page().await {
        rows += page?.len() as u64;
    }
    Ok(rows)
}

/// Fold a whole aggregate of every tick
///
/// # Arguments
///
/// * `client` - The client
/// * `aggregates` - What it folds
async fn ticks_total(client: &Shoal<TallyDbClient>, aggregates: Aggregates<TickAggregate>) -> Result<Partial, TestError> {
    Ok(client.aggregate(TickScan::new(), aggregates).start().await?.total().await?)
}

/// Write sales through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The sales
async fn insert_sales(client: &Shoal<TallyDbClient>, rows: &[Sale]) -> Result<(), TestError> {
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

/// Write readings through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The readings
async fn insert_readings(client: &Shoal<TallyDbClient>, rows: &[Reading]) -> Result<(), TestError> {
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

/// How many rows a scan of every sale hands out
///
/// # Arguments
///
/// * `client` - The client
async fn rows_scanned(client: &Shoal<TallyDbClient>) -> Result<u64, TestError> {
    let mut scan = client.scan(SaleScan::new()).start().await?;
    let mut rows = 0;
    while let Some(page) = scan.next_page().await {
        rows += page?.len() as u64;
    }
    Ok(rows)
}

/// The totals a client's own arithmetic comes to over some sales: their count, the units' sum, least and
/// greatest, the changes' sum, and the prices' count and sum
///
/// # Arguments
///
/// * `sales` - The sales kept
fn expected(sales: &[Sale]) -> (u64, i128, i128, i128, i128, u64, f64) {
    let units: Vec<i128> = sales.iter().map(|sale| i128::from(sale.units)).collect();
    let prices: Vec<f64> = sales.iter().filter_map(|sale| sale.price).collect();
    (
        sales.len() as u64,
        units.iter().sum(),
        units.iter().copied().min().unwrap_or_default(),
        units.iter().copied().max().unwrap_or_default(),
        sales.iter().map(|sale| i128::from(sale.change)).sum(),
        prices.len() as u64,
        prices.iter().sum(),
    )
}

/// What every sales aggregate here asks: the units' sum, least and greatest, the changes' sum and least,
/// and the prices' sum (with its average)
fn every_term() -> Aggregates<SaleAggregate> {
    Aggregates::new()
        .sum(SaleAggregate::Units)
        .min(SaleAggregate::Units)
        .max(SaleAggregate::Units)
        .sum(SaleAggregate::Change)
        .min(SaleAggregate::Change)
        .avg(SaleAggregate::Price)
}

/// Hold a total of every term to what the client's own arithmetic comes to over the same sales
///
/// # Arguments
///
/// * `total` - The aggregate's total
/// * `sales` - The sales its scan kept
fn assert_totals(total: &Partial, sales: &[Sale]) {
    let (count, units, least, greatest, change, priced, price) = expected(sales);
    assert_eq!(total.rows, count, "the count");
    assert_eq!(total.sum(SaleAggregate::Units), (count > 0).then_some(Number::Int(units)));
    assert_eq!(total.min(SaleAggregate::Units), (count > 0).then_some(Number::Int(least)));
    assert_eq!(total.max(SaleAggregate::Units), (count > 0).then_some(Number::Int(greatest)));
    assert_eq!(total.sum(SaleAggregate::Change), (count > 0).then_some(Number::Int(change)));
    // a float's sum is folded in pages' order, so its last bits are the order's
    let sum = total.sum(SaleAggregate::Price).map(Number::as_f64);
    match sum {
        Some(got) => assert!((got - price).abs() <= price.abs() * 1e-12, "the prices summed to {got}, not {price}"),
        None => assert_eq!(priced, 0),
    }
    // the average is over the sales that had a price alone
    let counted = total
        .term(shoal::aggregates::AggregateOp::Sum, SaleAggregate::Price.position())
        .map(|term| term.counted);
    assert_eq!(counted, Some(priced), "the prices counted");
    if priced > 0 {
        let average = total.average(SaleAggregate::Price).expect("an average");
        assert!((average - price / priced as f64).abs() < 1e-9);
    }
}

/// Fold a whole aggregate of the sales
///
/// # Arguments
///
/// * `client` - The client
/// * `scan` - Which sales it keeps
/// * `aggregates` - What it folds
async fn total_of(
    client: &Shoal<TallyDbClient>,
    scan: SaleScan,
    aggregates: Aggregates<SaleAggregate>,
) -> Result<Partial, TestError> {
    Ok(client.aggregate(scan, aggregates).start().await?.total().await?)
}

/// A count is every row a scan hands out, resident, archived after a restart, and with resident rows and
/// deletes over the archived ones; and every term is the client's own over the same rows
#[tokio::test]
async fn a_count_and_its_terms_are_every_row_resident_archived_and_overlaid() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    let mut sales: Vec<Sale> = (0..1500).map(sale).collect();
    insert_sales(&client, &sales).await?;
    // resident, as written: a count alone, which reads no row, and every term
    let count = total_of(&client, SaleScan::new(), Aggregates::new()).await?;
    assert_eq!(count.rows, 1500);
    assert_eq!(count.rows, rows_scanned(&client).await?, "a count is not the rows a scan hands out");
    assert_totals(&total_of(&client, SaleScan::new(), every_term()).await?, &sales);
    // archived, after a restart that compacted every log and evicted what it archived
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    assert_eq!(total_of(&client, SaleScan::new(), Aggregates::new()).await?.rows, 1500);
    assert_totals(&total_of(&client, SaleScan::new(), every_term()).await?, &sales);
    // overlaid: a hundred archived sales deleted and fifty new ones written over the archives
    for id in 0..100 {
        client.send_one(SaleDelete::new(id)).await?;
    }
    sales.retain(|sale| sale.id >= 100);
    let more: Vec<Sale> = (10_000..10_050).map(sale).collect();
    insert_sales(&client, &more).await?;
    sales.extend(more);
    assert_eq!(total_of(&client, SaleScan::new(), Aggregates::new()).await?.rows, 1450);
    assert_eq!(rows_scanned(&client).await?, 1450);
    assert_totals(&total_of(&client, SaleScan::new(), every_term()).await?, &sales);
    // and a filter's rows alone, held to it on the shard
    let filter = SaleFilter {
        region: Some(vec![1, 3]),
        ..Default::default()
    };
    let kept: Vec<Sale> = sales.iter().filter(|sale| sale.region == 1 || sale.region == 3).cloned().collect();
    assert_totals(&total_of(&client, SaleScan::new().filters(filter), every_term()).await?, &kept);
    // a filter that keeps nothing counts nothing and has no value
    let none = SaleFilter {
        region: Some(vec![99]),
        ..Default::default()
    };
    let nothing = total_of(&client, SaleScan::new().filters(none), every_term()).await?;
    assert_totals(&nothing, &[]);
    assert!(nothing.values.iter().all(|value| value.value.is_none() && value.counted == 0));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A NaN makes a float's sum NaN, as IEEE does, and a least and a greatest skip it
#[tokio::test]
async fn a_nan_makes_a_sum_nan_and_is_skipped_by_a_least_and_a_greatest() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<TallyDb>(&temp_dir).await?;
    let mut sales: Vec<Sale> = (0..300).map(sale).collect();
    sales[10].price = Some(f64::NAN);
    insert_sales(&client, &sales).await?;
    let asked = Aggregates::new()
        .sum(SaleAggregate::Price)
        .min(SaleAggregate::Price)
        .max(SaleAggregate::Price);
    let total = total_of(&client, SaleScan::new(), asked).await?;
    assert!(total.sum(SaleAggregate::Price).expect("a sum").as_f64().is_nan());
    let prices: Vec<f64> = sales.iter().filter_map(|sale| sale.price).filter(|price| !price.is_nan()).collect();
    let least = prices.iter().copied().fold(f64::INFINITY, f64::min);
    let greatest = prices.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    assert_eq!(total.min(SaleAggregate::Price), Some(Number::Float(least)));
    assert_eq!(total.max(SaleAggregate::Price), Some(Number::Float(greatest)));
    // the NaN was counted: it is a value
    let counted = total
        .term(shoal::aggregates::AggregateOp::Sum, SaleAggregate::Price.position())
        .map(|term| term.counted);
    assert_eq!(counted, Some(prices.len() as u64 + 1));
    assert_eq!(SaleAggregate::Price.kind(), AggregateKind::Float(64));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sorted partition past a page, handed out part way across pages, is counted and summed once, filtered
/// and not
#[tokio::test]
async fn a_sorted_partition_split_over_pages_is_counted_once() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<TallyDb>(&temp_dir).await?;
    // 4,000 readings of a kibibyte in one partition, past a page's megabyte of answer, and a few elsewhere
    let mut readings: Vec<Reading> = (0..4_000).map(|at| reading(7, at)).collect();
    readings.extend((0..50).map(|at| reading(8, at)));
    insert_readings(&client, &readings).await?;
    let asked = || {
        Aggregates::new()
            .sum(ReadingAggregate::At)
            .max(ReadingAggregate::At)
            .sum(ReadingAggregate::Value)
    };
    // pages of 256 KiB of work, so the partition is read in many
    let total = client
        .aggregate(ReadingScan::new(), asked())
        .page(0, 0, 256 << 10)
        .start()
        .await?
        .total()
        .await?;
    assert_eq!(total.rows, 4_050);
    let ats: i128 = readings.iter().map(|reading| i128::from(reading.at)).sum();
    assert_eq!(total.sum(ReadingAggregate::At), Some(Number::Int(ats)));
    assert_eq!(total.max(ReadingAggregate::At), Some(Number::Int(3_999)));
    let values: f64 = readings.iter().map(|reading| f64::from(reading.value)).sum();
    let summed = total.sum(ReadingAggregate::Value).expect("a sum").as_f64();
    assert!((summed - values).abs() < 1e-6, "the values summed to {summed}, not {values}");
    // a filter's rows alone, across the same pages
    let filter = ReadingFilter {
        kind: Some(vec![0]),
        ..Default::default()
    };
    let kept: Vec<&Reading> = readings.iter().filter(|reading| reading.kind == 0).collect();
    let filtered = client
        .aggregate(ReadingScan::new().filters(filter), asked())
        .page(0, 0, 256 << 10)
        .start()
        .await?
        .total()
        .await?;
    assert_eq!(filtered.rows, kept.len() as u64);
    let ats: i128 = kept.iter().map(|reading| i128::from(reading.at)).sum();
    assert_eq!(filtered.sum(ReadingAggregate::At), Some(Number::Int(ats)));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// An aggregate taken a page at a time, checkpointed part way and resumed on another client with the total
/// kept beside its checkpoint, folds to the whole; a token of other terms is refused by name; and a scan
/// split in parts folds to the whole
#[tokio::test]
async fn an_aggregate_resumed_or_split_folds_to_the_whole() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<TallyDb>(&temp_dir).await?;
    let sales: Vec<Sale> = (0..3000).map(sale).collect();
    insert_sales(&client, &sales).await?;
    let whole = total_of(&client, SaleScan::new(), every_term()).await?;
    assert_totals(&whole, &sales);
    // a few pages folded, then a checkpoint taken beside the total so far
    let mut scan = client
        .aggregate(SaleScan::new(), every_term())
        .page(0, 0, 64 << 10)
        .start()
        .await?;
    let mut kept = Partial::empty(scan.terms());
    for _ in 0..3 {
        let partial = scan.next().await.expect("a page")?;
        kept.fold(&partial).expect("partials fold");
    }
    let token = scan.checkpoint();
    drop(scan);
    // resumed on another client, folding the rest onto the total kept
    let other = Shoal::<TallyDbClient>::new(&pool.bound_addr().to_string()).await?;
    let mut rest = other.resume_aggregate(&token, SaleScan::new(), every_term())?.start().await?;
    while let Some(partial) = rest.next().await {
        kept.fold(&partial?).expect("partials fold");
    }
    assert_eq!(kept, whole, "an aggregate resumed with its total kept folded to another total");
    // a token of other terms is refused before any page is sent
    let refused = other.resume_aggregate(&token, SaleScan::new(), Aggregates::new().sum(SaleAggregate::Units));
    assert!(matches!(refused, Err(Errors::ScanToken(TokenError::WrongSpec))), "{:?}", refused.err());
    // split in four parts, their totals folded
    let mut parts = Partial::empty(every_term().terms());
    for part in client.aggregate(SaleScan::new(), every_term()).split(4) {
        parts.fold(&part.start().await?.total().await?).expect("partials fold");
    }
    assert_eq!(parts.rows, whole.rows);
    assert_eq!(parts.sum(SaleAggregate::Units), whole.sum(SaleAggregate::Units));
    assert_eq!(parts.min(SaleAggregate::Change), whole.min(SaleAggregate::Change));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// How many rows a scan of every reading hands out
///
/// # Arguments
///
/// * `client` - The client
async fn readings_scanned(client: &Shoal<TallyDbClient>) -> Result<u64, TestError> {
    let mut scan = client.scan(ReadingScan::new()).start().await?;
    let mut rows = 0;
    while let Some(page) = scan.next_page().await {
        rows += page?.len() as u64;
    }
    Ok(rows)
}

/// A count of every reading, its pages bounded by some work
///
/// # Arguments
///
/// * `client` - The client
/// * `work` - Each page's bound of work, none for the default
async fn readings_counted(client: &Shoal<TallyDbClient>, work: Option<u32>) -> Result<u64, TestError> {
    let mut count = client.aggregate(ReadingScan::new(), Aggregates::new());
    if let Some(work) = work {
        count = count.page(0, 0, work);
    }
    Ok(count.start().await?.total().await?.rows)
}

/// The encode steps a node's scans asked of its shards' loops between two readings of its walk figures
///
/// # Arguments
///
/// * `before` - The figures before
/// * `pool` - The node, read again now
fn encodes_since(before: &ScanFigures, pool: &ShoalPool<TallyDb>) -> u64 {
    walks(pool).scan.encodes.all.steps - before.scan.encodes.all.steps
}

/// A count of resident rows comes to every row a scan hands out and takes no encode step: unsorted sales,
/// a hundred deleted, and sorted partitions of twenty readings, some with rows deleted, each counted at
/// its page's capture where it lies; and a sorted partition past what a capture counts is planned and
/// encoded as a page of rows's is, and counted once across pages that go on inside it
/// ([O184](../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
#[tokio::test]
async fn a_count_of_resident_partitions_takes_no_encode_step() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<TallyDb>(&temp_dir).await?;
    // 1,500 sales, the first hundred deleted, every one resident with its tombstones
    let sales: Vec<Sale> = (0..1500).map(sale).collect();
    insert_sales(&client, &sales).await?;
    for id in 0..100 {
        client.send_one(SaleDelete::new(id)).await?;
    }
    // forty sensors of twenty readings, the first five of ten of them deleted
    let readings: Vec<Reading> = (100..140u64).flat_map(|sensor| (0..20).map(move |at| reading(sensor, at))).collect();
    insert_readings(&client, &readings).await?;
    for sensor in 100..110 {
        for at in 0..5 {
            client.send_one(ReadingDelete::new(sensor, at)).await?;
        }
    }
    let live_readings = 40 * 20 - 10 * 5;
    // every count, in pages of the default work and in pages of 16 KiB, before any scan of rows
    let before = walks(&pool);
    assert_eq!(total_of(&client, SaleScan::new(), Aggregates::new()).await?.rows, 1400);
    let small = client
        .aggregate(SaleScan::new(), Aggregates::new())
        .page(0, 0, 16 << 10)
        .start()
        .await?
        .total()
        .await?;
    assert_eq!(small.rows, 1400, "a count in small pages");
    assert_eq!(readings_counted(&client, None).await?, live_readings);
    assert_eq!(readings_counted(&client, Some(16 << 10)).await?, live_readings, "a count in small pages");
    assert_eq!(encodes_since(&before, &pool), 0, "a count of resident partitions took encode steps");
    // which is every row a scan hands out
    assert_eq!(rows_scanned(&client).await?, 1400);
    assert_eq!(readings_scanned(&client).await?, live_readings);
    // one sensor of more readings than a capture counts: planned, encoded, and counted once across the
    // 256 KiB pages that go on inside it
    let past = shoal::tables::walk::COUNT_ROWS as u64 + 500;
    let many: Vec<Reading> = (0..past).map(|at| reading(7, at)).collect();
    insert_readings(&client, &many).await?;
    let before = walks(&pool);
    assert_eq!(readings_counted(&client, Some(256 << 10)).await?, live_readings + past);
    assert!(encodes_since(&before, &pool) > 0, "a partition past what a capture counts was not encoded");
    assert_eq!(readings_scanned(&client).await?, live_readings + past);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A count over archives after a restart comes to every row a scan hands out: partitions read back by gets,
/// and new readings over an archived partition, some at sort keys its archive holds, and deletes of
/// archived rows, an overlay over an archived record planned and encoded over it
/// ([O184](../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
#[tokio::test]
async fn a_count_over_archives_counts_overlays_deletes_and_rows_read_back() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    let sales: Vec<Sale> = (0..600).map(sale).collect();
    insert_sales(&client, &sales).await?;
    let readings: Vec<Reading> = (100..130u64).flat_map(|sensor| (0..20).map(move |at| reading(sensor, at))).collect();
    insert_readings(&client, &readings).await?;
    // archived by the restart, which compacts every log
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf).await?;
    // some of each read back by gets, which hold them as their archives' bytes
    for id in (0..600).step_by(7) {
        let answer = client.send_one(SaleGet::new(vec![id])).await?;
        assert!(answer.error().is_none(), "a get of sale {id} failed");
    }
    for sensor in (100..130).step_by(3) {
        let answer = client.send_one(ReadingGet::new(vec![sensor])).await?;
        assert!(answer.error().is_none(), "a get of sensor {sensor} failed");
    }
    assert_eq!(total_of(&client, SaleScan::new(), Aggregates::new()).await?.rows, 600);
    assert_eq!(readings_counted(&client, None).await?, 600);
    assert_eq!((rows_scanned(&client).await?, readings_scanned(&client).await?), (600, 600));
    // new readings over two archived sensors, half of them at sort keys their archives hold, and archived
    // rows deleted: a sale, and readings of a third sensor
    let over: Vec<Reading> = [101u64, 104]
        .into_iter()
        .flat_map(|sensor| (10..30).map(move |at| reading(sensor, at)))
        .collect();
    insert_readings(&client, &over).await?;
    for id in [3, 4, 5] {
        client.send_one(SaleDelete::new(id)).await?;
    }
    for at in 0..8 {
        client.send_one(ReadingDelete::new(110, at)).await?;
    }
    // ten new readings each over the two sensors, and eight deleted of the third
    let live = 600 + 2 * 10 - 8;
    let before = walks(&pool);
    assert_eq!(total_of(&client, SaleScan::new(), Aggregates::new()).await?.rows, 597);
    assert_eq!(readings_counted(&client, None).await?, live);
    assert!(encodes_since(&before, &pool) > 0, "an overlay was not encoded over its archive");
    assert_eq!(rows_scanned(&client).await?, 597);
    assert_eq!(readings_scanned(&client).await?, live);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// The archive reads of records a node's scans issued between two readings of its walk figures
///
/// # Arguments
///
/// * `before` - The figures before
/// * `pool` - The node, read again now
fn reads_since(before: &ScanFigures, pool: &ShoalPool<TallyDb>) -> u64 {
    walks(pool).scan.reads - before.scan.reads
}

/// Wait until a scan of every sale reads none of them from memory, which a node that evicts what it archived
/// reaches soon after its start
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
async fn wait_sales_archived(client: &Shoal<TallyDbClient>, pool: &ShoalPool<TallyDb>) -> Result<(), TestError> {
    // a scan of rows counts what it took from memory, until nothing is
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let before = walks(pool);
        rows_scanned(client).await?;
        if walks(pool).scan.resident == before.scan.resident {
            return Ok(());
        }
        assert!(std::time::Instant::now() < deadline, "the sales never left memory");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Wait until a scan of every reading reads none of them from memory, as [`wait_sales_archived`] waits for the sales
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `within` - How long eviction may take
async fn wait_readings_archived(
    client: &Shoal<TallyDbClient>,
    pool: &ShoalPool<TallyDb>,
    within: std::time::Duration,
) -> Result<(), TestError> {
    // a scan of rows counts what it took from memory, until nothing is
    let deadline = std::time::Instant::now() + within;
    loop {
        let before = walks(pool);
        readings_scanned(client).await?;
        if walks(pool).scan.resident == before.scan.resident {
            return Ok(());
        }
        assert!(std::time::Instant::now() < deadline, "the readings never left memory");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// A count of a sorted table read back from its archives takes each archived partition's live rows from its
/// index slot and reads no record, those in pieces past a page's bytes among them, and comes to every row a scan
/// hands out; with new readings over some sensors and readings deleted from others, a sensor in pieces among
/// each, it still comes to every row; and once a restart merged them, every partition is counted from its slot
/// again, the sensors whose deletes that start's log replayed among them
/// ([O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot),
/// [item 492](../../docs/src/appendix/resolved/replayed-deletes-left-resident.md))
#[tokio::test]
async fn a_count_of_archived_sorted_rows_reads_no_record() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // a node that evicts what it archived, whose merges cut a sensor past 64 KiB into pieces and write no
    // fragment, so every partition a restart merges is a base and its pieces alone
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().max_record_bytes(64 << 10).fragment_max_chain(0);
    let (mut client, mut pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    // forty sensors of twenty readings, a record of about 20 KiB each, and four of 150, each in three records
    let mut held: std::collections::BTreeSet<(u64, u64)> = std::collections::BTreeSet::new();
    let shapes = (0..40u64).map(|sensor| (sensor, 20u64)).chain((100..104u64).map(|sensor| (sensor, 150u64)));
    let readings: Vec<Reading> = shapes.flat_map(|(sensor, ats)| (0..ats).map(move |at| reading(sensor, at))).collect();
    held.extend(readings.iter().map(|reading| (reading.sensor, reading.at)));
    insert_readings(&client, &readings).await?;
    // archived by the restart, which merges every log
    pool.exit()?;
    drop(client);
    (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    wait_readings_archived(&client, &pool, std::time::Duration::from_secs(30)).await?;
    // every sensor counted from its slot alone, and a count of pages bounded far under a sensor in pieces too
    let live = held.len() as u64;
    let before = walks(&pool);
    assert_eq!(readings_counted(&client, None).await?, live);
    assert_eq!(readings_counted(&client, Some(16 << 10)).await?, live);
    assert_eq!(reads_since(&before, &pool), 0, "a count of archived readings read their records");
    assert_eq!(readings_scanned(&client).await?, live);
    // new readings over a sensor of one record and one in pieces, and readings deleted from two others
    let over: Vec<Reading> = [(1u64, 20u64..25), (101, 150..155)]
        .into_iter()
        .flat_map(|(sensor, ats)| ats.map(move |at| reading(sensor, at)))
        .collect();
    held.extend(over.iter().map(|reading| (reading.sensor, reading.at)));
    insert_readings(&client, &over).await?;
    for (sensor, at) in (0..5u64).map(|at| (2u64, at)).chain((0..10u64).map(|at| (102u64, at))) {
        client.send_one(ReadingDelete::new(sensor, at)).await?;
        held.remove(&(sensor, at));
    }
    let live = held.len() as u64;
    assert_eq!(readings_counted(&client, None).await?, live);
    assert_eq!(readings_scanned(&client).await?, live);
    // a restart merges them, and every sensor is read back from its archives, each counted from its slot again
    pool.exit()?;
    drop(client);
    (client, pool) = utils::start_with_conf::<TallyDb>(conf).await?;
    wait_readings_archived(&client, &pool, std::time::Duration::from_secs(30)).await?;
    let before = walks(&pool);
    assert_eq!(readings_counted(&client, None).await?, live);
    assert_eq!(reads_since(&before, &pool), 0, "a count after the writes were merged read records");
    assert_eq!(readings_scanned(&client).await?, live);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sorted partition whose deletes a start's log replayed leaves memory once that start's merge marks it: after a
/// restart that replays readings deleted from two archived sensors, one of a record and one in pieces, and nothing
/// else, a scan reads every sensor from its archives within the eviction check's few seconds and comes to every row
/// held, and a count of them reads no record. The sweep of their tombstones left them holding no row, charged
/// nothing, so no shard holding only them passed its budget again to evict them
/// ([item 492](../../docs/src/appendix/resolved/replayed-deletes-left-resident.md))
#[tokio::test]
async fn a_sorted_partition_whose_deletes_a_start_replayed_is_evicted() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // a node that evicts what it archived, whose merges cut a sensor past 64 KiB into pieces and write no
    // fragment, so every partition a restart merges is a base and its pieces alone
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().max_record_bytes(64 << 10).fragment_max_chain(0);
    let (mut client, mut pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    // eight sensors of twenty readings, a record of about 20 KiB each, and two of 150, each in three records
    let mut held: std::collections::BTreeSet<(u64, u64)> = std::collections::BTreeSet::new();
    let shapes = (0..8u64).map(|sensor| (sensor, 20u64)).chain((100..102u64).map(|sensor| (sensor, 150u64)));
    let readings: Vec<Reading> = shapes.flat_map(|(sensor, ats)| (0..ats).map(move |at| reading(sensor, at))).collect();
    held.extend(readings.iter().map(|reading| (reading.sensor, reading.at)));
    insert_readings(&client, &readings).await?;
    // archived by the restart, which merges its log
    pool.exit()?;
    drop(client);
    (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    wait_readings_archived(&client, &pool, std::time::Duration::from_secs(30)).await?;
    // readings deleted from a sensor of one record and one in pieces, and no other write, so the partitions the
    // next start replays hold tombstones alone, whichever shards they are dealt to
    for (sensor, at) in (0..5u64).map(|at| (2u64, at)).chain((0..10u64).map(|at| (101u64, at))) {
        client.send_one(ReadingDelete::new(sensor, at)).await?;
        held.remove(&(sensor, at));
    }
    // a restart replays them from its log, and its merge archives them
    pool.exit()?;
    drop(client);
    (client, pool) = utils::start_with_conf::<TallyDb>(conf).await?;
    // every sensor read from its archives within the eviction check's few seconds, the deleted ones among them
    wait_readings_archived(&client, &pool, std::time::Duration::from_secs(10)).await?;
    let live = held.len() as u64;
    assert_eq!(readings_scanned(&client).await?, live, "a scan's rows after the deletes were merged");
    // and counted from their slots, with no overlay left to merge over a record
    let before = walks(&pool);
    assert_eq!(readings_counted(&client, None).await?, live, "a count after the deletes were merged");
    assert_eq!(reads_since(&before, &pool), 0, "a count after the deletes were merged read records");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Wait until a scan of every tick reads none of them from memory, as [`wait_sales_archived`] waits for the sales
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `within` - How long eviction may take
async fn wait_ticks_archived(
    client: &Shoal<TallyDbClient>,
    pool: &ShoalPool<TallyDb>,
    within: std::time::Duration,
) -> Result<(), TestError> {
    // a scan of rows counts what it took from memory, until nothing is
    let deadline = std::time::Instant::now() + within;
    loop {
        let before = walks(pool);
        ticks_scanned(client).await?;
        if walks(pool).scan.resident == before.scan.resident {
            return Ok(());
        }
        assert!(std::time::Instant::now() < deadline, "the ticks never left memory");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// A count and a sum over one tablet of more one-row partitions than a walk hands a page come to every row a scan
/// hands out, resident and archived after a restart: a page reads its tablet on past a walk's bound of
/// partitions, every partition counted once
/// ([O186](../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions))
#[tokio::test]
async fn a_count_past_walk_max_limit_in_one_tablet_is_every_row() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    // 12,000 ticks, every one in tablet 7: past a walk's 10,000 partitions
    let ticks = ticks_in_tablets(12_000, 7..8);
    insert_ticks(&client, &ticks).await?;
    let rows = ticks.len() as u64;
    let summed: i128 = ticks.iter().map(|tick| i128::from(tick.n)).sum();
    // resident: every tick counted from memory, and summed
    let before = walks(&pool);
    assert_eq!(ticks_total(&client, Aggregates::new()).await?.rows, rows);
    let counted = walks(&pool);
    assert_eq!(counted.scan.resident - before.scan.resident, rows, "a resident count read from its archives");
    // its tablet's walks stopped at their bound of partitions, read on from where each stopped
    assert!(
        counted.scan.ended_limit > before.scan.ended_limit,
        "no walk of the tablet stopped at its bound of partitions: {:?}",
        counted.scan
    );
    let total = ticks_total(&client, Aggregates::new().sum(TickAggregate::N)).await?;
    assert_eq!((total.rows, total.sum(TickAggregate::N)), (rows, Some(Number::Int(summed))));
    assert_eq!(ticks_scanned(&client).await?, rows);
    // archived: after a restart that evicts what it archived, every tick counted from its archive's entries
    pool.exit()?;
    drop(client);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf).await?;
    wait_ticks_archived(&client, &pool, std::time::Duration::from_secs(30)).await?;
    let before = walks(&pool);
    assert_eq!(ticks_total(&client, Aggregates::new()).await?.rows, rows);
    let counted = walks(&pool);
    assert_eq!(counted.scan.archived - before.scan.archived, rows, "an archived count read from memory");
    let total = ticks_total(&client, Aggregates::new().sum(TickAggregate::N)).await?;
    assert_eq!((total.rows, total.sum(TickAggregate::N)), (rows, Some(Number::Int(summed))));
    assert_eq!(ticks_scanned(&client).await?, rows);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A node's scan figures once every page it answered is counted: a page is counted as its task ends, which
/// may be a moment after its client has its answer, so two readings apart must agree
///
/// # Arguments
///
/// * `pool` - The node
async fn settled(pool: &ShoalPool<TallyDb>) -> ScanFigures {
    loop {
        // two readings a little apart, the pages answered the same in both
        let first = walks(pool);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let second = walks(pool);
        if first.client.answered == second.client.answered {
            return second;
        }
    }
}

/// Why each of a node's scan pages ended since an earlier reading of its figures, once it has counted the
/// pages a client took since then, each end's count in [`ScanEnded`]'s order
///
/// # Arguments
///
/// * `pool` - The node
/// * `before` - Its figures before the pages were asked
/// * `pages` - The pages the client took
async fn ends_since(pool: &ShoalPool<TallyDb>, before: &ScanFigures, pages: u64) -> [u64; 6] {
    // a page is counted as its task ends, a moment after its client may have its answer
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let now = walks(pool);
        if now.client.answered - before.client.answered >= pages {
            // each end's count since the earlier reading
            return std::array::from_fn(|at| now.client.ended[at] - before.client.ended[at]);
        }
        assert!(std::time::Instant::now() < deadline, "the node counted {:?} of {pages} pages", now.client);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Hold an aggregate's pages to its work: every page read its tablets to their end within its 4 MiB, so each
/// ended `Tablets`, and none at the answer bound it holds nothing of
///
/// # Arguments
///
/// * `ended` - Why each of its pages ended, in [`ScanEnded`]'s order
/// * `pages` - The pages it took
/// * `case` - What it folded, for a failure's message
fn assert_read_to_work(ended: [u64; 6], pages: u64, case: &str) {
    // no page ended at its answer bound, which an aggregate's page holds nothing of
    assert_eq!(ended[ScanEnded::AnswerBytes as usize - 1], 0, "{case}: pages ended {ended:?}");
    // and every page read its tablets to their end, the rows of each executor under a page's work
    assert_eq!(ended[ScanEnded::Tablets as usize - 1], pages, "{case}: {pages} pages ended {ended:?}");
}

/// The first sales whose partitions lie in one tablet, in id order
///
/// # Arguments
///
/// * `count` - How many sales
/// * `tablet` - The tablet they lie in
fn sales_in_tablet(count: usize, tablet: usize) -> Vec<Sale> {
    // the sales of a span of one tablet
    sales_in_tablets(count, tablet..tablet + 1)
}

/// The first sales whose partitions lie in some tablets, in id order
///
/// # Arguments
///
/// * `count` - How many sales
/// * `tablets` - The tablets they lie in
fn sales_in_tablets(count: usize, tablets: std::ops::Range<usize>) -> Vec<Sale> {
    // the ids found, each a sale
    ids_in_tablets(count, tablets, |id| Sale::get_partition_key_from_values(id))
        .into_iter()
        .map(sale)
        .collect()
}

/// A count and every term of a set of sales, held to the sales written and to pages each read to its work
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `sales` - The sales written
/// * `state` - Whether they are resident or archived, for a failure's message
async fn sales_read_on(
    client: &Shoal<TallyDbClient>,
    pool: &ShoalPool<TallyDb>,
    sales: &[Sale],
    state: &str,
) -> Result<(), TestError> {
    // a count alone, then every term
    for (way, asked) in [("count", Aggregates::new()), ("terms", every_term())] {
        // the node's figures once every page asked before is counted
        let before = settled(pool).await;
        let mut running = client.aggregate(SaleScan::new(), asked).start().await?;
        let total = running.total().await?;
        let pages = running.stats().pages;
        let ended = ends_since(pool, &before, pages).await;
        // every sale counted once, and each term the client's own
        assert_eq!(total.rows, sales.len() as u64, "{state} {way}: a sale was counted twice or missed");
        if way == "terms" {
            assert_totals(&total, sales);
        }
        // its pages ended at their tablets' end, never at an answer bound
        assert_read_to_work(ended, pages, &format!("{state} {way}"));
    }
    Ok(())
}

/// An aggregate over a tablet of partitions past its pages' 1 MiB answer bound reads on to its work, resident and
/// archived after a restart: about 2.1 MiB of sales in one tablet are counted and summed in one page of it, which
/// ends at its tablets' end and never `AnswerBytes`, an answer bound it holds nothing of
/// ([item 479](../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md))
#[tokio::test]
async fn an_aggregates_page_reads_on_past_its_answer_bound() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    // 6,000 sales of about 365 bytes in tablet 7: twice an aggregate's answer bound, half a page's work
    let sales = sales_in_tablet(6_000, 7);
    insert_sales(&client, &sales).await?;
    // resident: every sale counted and folded from memory
    sales_read_on(&client, &pool, &sales, "resident").await?;
    // archived: after a restart that evicts what it archived, every sale read from its archive
    pool.exit()?;
    drop(client);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf).await?;
    wait_sales_archived(&client, &pool).await?;
    sales_read_on(&client, &pool, &sales, "archived").await?;
    pool.exit()?;
    drop(client);
    Ok(())
}

/// The walks of a tablet one aggregate of the sales took, once every sale was counted and folded once and every
/// page read its tablets to their end
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `sales` - The sales written
/// * `terms` - Whether it folds every term, or counts the sales alone
/// * `case` - Which aggregate in which state, for a failure's message
async fn sales_walked(
    client: &Shoal<TallyDbClient>,
    pool: &ShoalPool<TallyDb>,
    sales: &[Sale],
    terms: bool,
    case: &str,
) -> Result<u64, TestError> {
    // every term, or a count alone
    let asked = if terms { every_term() } else { Aggregates::new() };
    // the node's figures once every page asked before is counted
    let before = settled(pool).await;
    let mut running = client.aggregate(SaleScan::new(), asked).start().await?;
    let total = running.total().await?;
    let pages = running.stats().pages;
    let ended = ends_since(pool, &before, pages).await;
    // every sale counted once, and each term the client's own
    assert_eq!(total.rows, sales.len() as u64, "{case}: a sale was counted twice or missed");
    if terms {
        assert_totals(&total, sales);
    }
    // its pages ended at their tablets' end, never at an answer bound
    assert_read_to_work(ended, pages, case);
    // the walks of a tablet its pages took
    Ok(walks(pool).scan.pages - before.scan.pages)
}

/// Hold a count of the sales to one walk of their tablet, and a sum of every term to a walk for each mebibyte
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `sales` - The sales written, about 2.1 MiB in one tablet
/// * `state` - Whether they are resident or archived, for a failure's message
async fn sales_walked_by_work(
    client: &Shoal<TallyDbClient>,
    pool: &ShoalPool<TallyDb>,
    sales: &[Sale],
    state: &str,
) -> Result<(), TestError> {
    // a count holds nothing of what it walks, so one walk of its 4 MiB of work reads the tablet whole
    let counted = sales_walked(client, pool, sales, false, &format!("{state} count")).await?;
    assert_eq!(counted, 1, "{state}: a count took {counted} walks of a tablet its work holds whole");
    // a sum holds what it walks until it folds it, so its walks stay at its 1 MiB answer bound
    let summed = sales_walked(client, pool, sales, true, &format!("{state} terms")).await?;
    assert!(summed >= 3, "{state}: every term took {summed} walks of a tablet past twice its answer bound");
    Ok(())
}

/// A page that counts its rows alone sizes each walk of a tablet by its work, not by the answer bound it holds
/// nothing of: about 2.1 MiB of sales in one tablet are counted in one walk, resident and archived after a restart,
/// where walks of 1 MiB took three. Every term over the same sales, which holds what it walks until it folds it,
/// still takes a walk for each mebibyte, and every sale is counted and folded once
/// ([O204](../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer))
#[tokio::test]
async fn a_counts_walk_is_sized_by_its_work() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    // 6,000 sales of about 365 bytes in tablet 7: twice an aggregate's answer bound, half a page's work
    let sales = sales_in_tablet(6_000, 7);
    insert_sales(&client, &sales).await?;
    // resident: every sale counted where it lies, and folded from memory
    sales_walked_by_work(&client, &pool, &sales, "resident").await?;
    // archived: after a restart that evicts what it archived, every sale counted from its entry, and read to fold
    pool.exit()?;
    drop(client);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf).await?;
    wait_sales_archived(&client, &pool).await?;
    sales_walked_by_work(&client, &pool, &sales, "archived").await?;
    pool.exit()?;
    drop(client);
    Ok(())
}

/// An aggregate of the readings, filtered to one kind in three and not, held to the readings it keeps and to
/// pages each read to its work
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `readings` - The readings written
/// * `state` - Whether they are resident or archived, for a failure's message
async fn readings_read_on(
    client: &Shoal<TallyDbClient>,
    pool: &ShoalPool<TallyDb>,
    readings: &[Reading],
    state: &str,
) -> Result<(), TestError> {
    // every reading, and those of one kind in three
    for kind in [None, Some(0u32)] {
        let scan = match kind {
            Some(kind) => ReadingScan::new().filters(ReadingFilter {
                kind: Some(vec![kind]),
                ..Default::default()
            }),
            None => ReadingScan::new(),
        };
        let kept: Vec<&Reading> = readings
            .iter()
            .filter(|reading| kind.is_none_or(|kind| reading.kind == kind))
            .collect();
        // the sum and greatest of each kept reading's time and the sum of its values
        let asked = Aggregates::new()
            .sum(ReadingAggregate::At)
            .max(ReadingAggregate::At)
            .sum(ReadingAggregate::Value);
        // the node's figures once every page asked before is counted
        let before = settled(pool).await;
        let mut running = client.aggregate(scan, asked).start().await?;
        let total = running.total().await?;
        let pages = running.stats().pages;
        let ended = ends_since(pool, &before, pages).await;
        // every reading kept folded once
        assert_eq!(total.rows, kept.len() as u64, "{state} {kind:?}: a reading was folded twice or missed");
        let ats: i128 = kept.iter().map(|reading| i128::from(reading.at)).sum();
        assert_eq!(total.sum(ReadingAggregate::At), Some(Number::Int(ats)), "{state} {kind:?}");
        let most = kept.iter().map(|reading| reading.at).max().expect("a reading kept");
        assert_eq!(total.max(ReadingAggregate::At), Some(Number::Int(i128::from(most))), "{state} {kind:?}");
        let values: f64 = kept.iter().map(|reading| f64::from(reading.value)).sum();
        let summed = total.sum(ReadingAggregate::Value).expect("a sum").as_f64();
        assert!((summed - values).abs() < 1e-6, "{state} {kind:?}: the values summed to {summed}, not {values}");
        // its pages ended at their tablets' end, never at an answer bound
        assert_read_to_work(ended, pages, &format!("{state} {kind:?}"));
    }
    Ok(())
}

/// An aggregate over a sorted partition past its walks' 1 MiB reads on inside it from where each walk cut it,
/// filtered and not, resident and archived after a restart: its about 2 MiB are folded in one page, which ends at
/// its tablets' end and never `AnswerBytes`, and every reading is folded once
/// ([item 479](../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md))
#[tokio::test]
async fn an_aggregate_reads_on_inside_a_partition_it_cut() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    // 2,000 readings of a kibibyte in one partition, cut by a walk of 1 MiB once or twice, and a few elsewhere
    let mut readings: Vec<Reading> = (0..2_000).map(|at| reading(7, at)).collect();
    readings.extend((0..50).map(|at| reading(8, at)));
    insert_readings(&client, &readings).await?;
    // resident: the partition cut a step of its encode at a time
    readings_read_on(&client, &pool, &readings, "resident").await?;
    // archived: after a restart that evicts what it archived, the partition cut a record at a time
    pool.exit()?;
    drop(client);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf).await?;
    wait_readings_archived(&client, &pool, std::time::Duration::from_secs(30)).await?;
    readings_read_on(&client, &pool, &readings, "archived").await?;
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A count of an unsorted table read back from its archives takes each archived partition's one row from
/// its index entry and reads no record, beside sales read back by gets, deleted and written since; after a
/// second restart, which prunes the deleted sales from the map, it still reads none. A count of a filter
/// and a sum still read their records, ~~and a sorted table's count~~ which since
/// [O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)
/// reads none either, and every count comes to every row a scan hands out
/// ([O185](../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
#[tokio::test]
async fn a_count_of_archived_unsorted_rows_reads_no_record() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // a node that evicts what it archived, so a restart's sales are read from their archives
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    let sales: Vec<Sale> = (0..1500).map(sale).collect();
    insert_sales(&client, &sales).await?;
    let readings: Vec<Reading> = (100..130u64).flat_map(|sensor| (0..20).map(move |at| reading(sensor, at))).collect();
    insert_readings(&client, &readings).await?;
    // archived by the restart, which compacts every log
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    wait_sales_archived(&client, &pool).await?;
    // every sale counted from its archive's index alone, and none read on for a later walk of its page,
    // which counts it from its entry too
    // ([O191](../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    let before = walks(&pool);
    assert_eq!(total_of(&client, SaleScan::new(), Aggregates::new()).await?.rows, 1500);
    assert_eq!(reads_since(&before, &pool), 0, "a count of archived sales read their records");
    let after = walks(&pool);
    assert_eq!(
        (after.scan.read_on - before.scan.read_on, after.scan.kept - before.scan.kept),
        (0, 0),
        "a count of archived sales read records on or took kept ones"
    );
    assert_eq!(rows_scanned(&client).await?, 1500);
    // some read back by gets, which hold them as their archives' bytes until they are evicted again, three
    // deleted and fifty written
    for id in (0..1500).step_by(7) {
        let answer = client.send_one(SaleGet::new(vec![id])).await?;
        assert!(answer.error().is_none(), "a get of sale {id} failed");
    }
    for id in [3, 4, 5] {
        client.send_one(SaleDelete::new(id)).await?;
    }
    let new: Vec<Sale> = (2000..2050).map(sale).collect();
    insert_sales(&client, &new).await?;
    let live = 1500 - 3 + 50;
    let before = walks(&pool);
    assert_eq!(total_of(&client, SaleScan::new(), Aggregates::new()).await?.rows, live);
    assert_eq!(reads_since(&before, &pool), 0, "a count beside resident sales read archived records");
    assert_eq!(rows_scanned(&client).await?, live);
    // a count of a filter and a sum read every row, so they read the records
    let region = SaleFilter {
        region: Some(vec![1]),
        ..Default::default()
    };
    let kept = sales
        .iter()
        .chain(new.iter())
        .filter(|sale| ![3, 4, 5].contains(&sale.id) && sale.region == 1)
        .count() as u64;
    let before = walks(&pool);
    assert_eq!(total_of(&client, SaleScan::new().filters(region), Aggregates::new()).await?.rows, kept);
    assert!(reads_since(&before, &pool) > 0, "a count of a filter read no record");
    let before = walks(&pool);
    let summed = total_of(&client, SaleScan::new(), Aggregates::new().sum(SaleAggregate::Units)).await?;
    assert_eq!(summed.rows, live);
    assert!(reads_since(&before, &pool) > 0, "a sum read no record");
    // a sorted table's count takes each partition's live rows from its slot too since O203, and comes to every
    // row
    let before = walks(&pool);
    assert_eq!(readings_counted(&client, None).await?, 600);
    assert_eq!(reads_since(&before, &pool), 0, "a sorted table's count of archived rows read their records");
    assert_eq!(readings_scanned(&client).await?, 600);
    // a second restart archives the new sales and prunes the deleted ones from the map
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf).await?;
    wait_sales_archived(&client, &pool).await?;
    let before = walks(&pool);
    assert_eq!(total_of(&client, SaleScan::new(), Aggregates::new()).await?.rows, live);
    assert_eq!(reads_since(&before, &pool), 0, "a count after the deletes were merged read records");
    assert_eq!(rows_scanned(&client).await?, live);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sum over archived sales reads its records on into its page's later tablets, and the walks of those
/// tablets its capture steps took ahead take what was kept: a capture step takes up to sixteen small
/// tablets after its own ahead of their walks, so most of a page's walks are of such tablets, and most of
/// its archived partitions are kept records only if those walks take them
/// ([O174](../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything),
/// [O191](../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
#[tokio::test]
async fn tablets_taken_ahead_take_what_their_page_kept() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // a node that evicts what it archived, so a restart's sales are read from their archives
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    let sales: Vec<Sale> = (0..1500).map(sale).collect();
    insert_sales(&client, &sales).await?;
    // archived by the restart, which compacts every log
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf).await?;
    wait_sales_archived(&client, &pool).await?;
    // a sum reads every record, most of them kept by an earlier walk of their page
    let before = walks(&pool);
    let summed = total_of(&client, SaleScan::new(), Aggregates::new().sum(SaleAggregate::Units)).await?;
    assert_eq!(summed.rows, 1500);
    let after = walks(&pool).scan;
    let was = before.scan;
    let (archived, kept, read_on) = (after.archived - was.archived, after.kept - was.kept, after.read_on - was.read_on);
    let (walked, ahead) = (after.pages - was.pages, after.ahead_read - was.ahead_read);
    assert_eq!(archived, 1500, "a sale was not read from its archive");
    assert!(read_on > 0, "nothing was read on");
    assert!(ahead * 2 > walked, "{ahead} of {walked} walks were of tablets taken ahead");
    assert!(kept * 2 > archived, "only {kept} of {archived} sales were kept records: a tablet taken ahead took none");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// An aggregate is answered as partials, so its client refuses a limit and partitions by name before any
/// page is sent
#[tokio::test]
async fn an_aggregate_with_a_limit_or_in_partitions_is_refused_at_its_start() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<TallyDb>(&temp_dir).await?;
    for scan in [SaleScan::new().limit(5), SaleScan::new().partitions()] {
        let refused = client.aggregate(scan, Aggregates::new()).start().await;
        assert!(matches!(refused, Err(Errors::Config(_))), "{:?}", refused.err());
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// How long one way of reading every sale takes, its median of some runs, what its client was answered and
/// how many pages it took
///
/// # Arguments
///
/// * `runs` - How many runs
/// * `read` - One run: its pages and its answers' bytes
async fn timed<F, Fut>(runs: usize, read: F) -> Result<(std::time::Duration, u64, u64), TestError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(u64, u64), TestError>>,
{
    // every run's time, the median of them
    let (took, pages, bytes) = timed_runs(runs, read).await?;
    Ok((took[runs / 2], pages, bytes))
}

/// Every run's time of one way of reading, least first, and what its last run's client was answered and how
/// many pages it took
/// ([O204](../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer))
///
/// # Arguments
///
/// * `runs` - How many runs
/// * `read` - One run: its pages and its answers' bytes
async fn timed_runs<F, Fut>(runs: usize, mut read: F) -> Result<(Vec<std::time::Duration>, u64, u64), TestError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(u64, u64), TestError>>,
{
    let mut took = Vec::with_capacity(runs);
    let mut last = (0, 0);
    for _ in 0..runs {
        let started = std::time::Instant::now();
        last = read().await?;
        took.push(started.elapsed());
    }
    took.sort();
    Ok((took, last.0, last.1))
}

/// What every shard of a node's walk pages did since it started, read through each shard
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<TallyDb>) -> ScanFigures {
    // each shard's figures, summed as the control thread sums them
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures =
            serde_json::from_value(answer.expect("a shard's walk figures")).expect("walk figures read back");
        figures.absorb(&shard);
    }
    figures
}

/// What a scan's pages held their shards' loops for between two readings of their figures: encode steps,
/// captures, the captures' own cpu, and the captures past 100 µs of it; and since
/// [O185](../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)
/// the reads they made of their archives' records and of their maps' runs; and since
/// [O186](../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions)
/// their walks of a tablet and why each ended, and the map reads the scans' cache answered; and since
/// [O204](../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)
/// what their devices held them for and what their tasks and merges spent
#[derive(Debug, Clone, Copy)]
struct LoopSteps {
    /// The walks of a tablet the pages took
    walks: u64,
    /// The walks that ended at their bound of partitions
    ended_limit: u64,
    /// The walks that ended at their bound of bytes
    ended_bytes: u64,
    /// The walks that ended at the end of their range
    ended_range: u64,
    /// The walks that ended short, their budget spent
    ended_short: u64,
    /// The reads of the archive maps' runs the scans' cache answered
    map_cached: u64,
    /// The encode steps
    encodes: u64,
    /// The captures
    captures: u64,
    /// The captures' own cpu, in nanoseconds
    capture_cpu_ns: u64,
    /// The captures that held their loop past 100 µs of their own cpu
    captures_past: u64,
    /// The archive reads of records issued, a chain's records a read each
    reads: u64,
    /// The reads of the archive maps' runs from the device
    map_reads: u64,
    /// The scans' busy time on the node's devices, in microseconds (F128)
    busy_us: u64,
    /// The pages' takes that waited for their device's pace, and how long, in microseconds (O155)
    take_waits: (u64, u64),
    /// The scan reads that waited for a place among their device's reads in flight, and how long, in microseconds
    read_waits: (u64, u64),
    /// The cpu the pages' tasks spent, in nanoseconds
    task_cpu_ns: u64,
    /// The cpu the pages' merges spent, in nanoseconds
    merge_cpu_ns: u64,
}

impl LoopSteps {
    /// The scan class's loop steps between two readings of a node's walk figures
    ///
    /// # Arguments
    ///
    /// * `before` - The figures before
    /// * `after` - The figures after
    fn between(before: &ScanFigures, after: &ScanFigures) -> Self {
        // the scan class's alone: a count and a scan of rows are both a scan's pages
        let (was, now) = (&before.scan, &after.scan);
        LoopSteps {
            walks: now.pages - was.pages,
            ended_limit: now.ended_limit - was.ended_limit,
            ended_bytes: now.ended_bytes - was.ended_bytes,
            ended_range: now.ended_range - was.ended_range,
            ended_short: now.ended_short - was.ended_short,
            map_cached: now.map_cached - was.map_cached,
            encodes: now.encodes.all.steps - was.encodes.all.steps,
            captures: now.captures.all.steps - was.captures.all.steps,
            capture_cpu_ns: now.captures.all.cpu_ns - was.captures.all.cpu_ns,
            captures_past: now.captures.past_cpu[0] - was.captures.past_cpu[0],
            reads: now.reads - was.reads,
            map_reads: now.map_reads - was.map_reads,
            // the node's devices' figures, which every shard reads alike
            busy_us: after.busy_us - before.busy_us,
            take_waits: (after.take_waits - before.take_waits, after.take_wait_us - before.take_wait_us),
            read_waits: (after.read_waits - before.read_waits, after.read_wait_us - before.read_wait_us),
            task_cpu_ns: now.task_cpu_ns - was.task_cpu_ns,
            merge_cpu_ns: now.merge_cpu_ns - was.merge_cpu_ns,
        }
    }
}

/// What an aggregate costs beside a scan of rows of the same table, resident and archived: the wall time of
/// a scan handing every row out, a count alone, two sums of every row and a count held to a filter, and
/// what each answered its client (F156); and since
/// [O184](../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)
/// the same of a sorted table of ten rows a partition, a scan of its rows and a count, and the encode steps
/// and captures each way held its shards' loops for; and since
/// [O185](../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)
/// the reads each way made of its archives' records and of their maps; and since
/// [O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)
/// a get of every sensor, last, which reads the sorted table's map a lookup each. A measurement, not a check: run it on a quiet host in
/// release, its storage on a filesystem that reads directly, its shards placed by the physical cores they
/// keep off
///
/// `SHOAL_AGGREGATE_DIR=/optane/f156 SHOAL_AGGREGATE_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_aggregates -- --ignored --nocapture what_an_aggregate_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what an aggregate costs, printed rather than judged"]
async fn what_an_aggregate_costs_beside_a_scan_of_rows() -> Result<(), TestError> {
    // under the directory named, or cargo's own
    let temp_dir = match std::env::var("SHOAL_AGGREGATE_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // resident: room for every row, so the first reads are of memory
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 2 << 30;
    // the physical cores its shards keep off, which places them: a taskset places only the client's threads
    conf.resources.exclude_cores = std::env::var("SHOAL_AGGREGATE_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // the cores named, or else cores nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    // and archived after a restart that evicts what it archived
    conf.resources.memory = 1;
    let sales: Vec<Sale> = (0..200_000).map(sale).collect();
    insert_sales(&client, &sales).await?;
    // and 10,000 sensors of ten readings each, a sorted partition of ten rows of about a kibibyte
    let readings: Vec<Reading> = (0..10_000u64)
        .flat_map(|sensor| (0..10).map(move |at| reading(sensor, at)))
        .collect();
    insert_readings(&client, &readings).await?;
    println!(
        "| State | Way | Median seconds | Rows a second | Pages | Answer bytes | Encode steps | Captures | Capture cpu µs | Captures past 100 µs | Archive reads | Map reads |"
    );
    println!("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    let mut pool = Some(pool);
    let mut client = Some(client);
    for state in ["resident", "archived"] {
        // archived: after a restart, which compacted every log and evicts what it archived
        if state == "archived" {
            pool.take().expect("a node").exit()?;
            client.take();
            let (restarted, started) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
            client = Some(restarted);
            pool = Some(started);
        }
        let client = client.as_ref().expect("a client");
        let node = pool.as_ref().expect("a node");
        let rows = sales.len() as u64;
        // every row handed out and decoded, as a caller reading the table reads it
        let before = walks(node);
        let (took, pages, bytes) = timed(3, || async {
            let mut scan = client.scan(SaleScan::new()).start().await?;
            let mut read = 0u64;
            while let Some(page) = scan.next_page().await {
                read += page?.len() as u64;
            }
            assert_eq!(read, rows);
            Ok((scan.stats().pages, scan.stats().bytes))
        })
        .await?;
        let steps = LoopSteps::between(&before, &walks(node));
        print_way(state, "rows", took, rows, pages, bytes, steps);
        // aggregates: a count alone, two sums of every row, and a count of a filter's rows
        let filter = SaleFilter {
            region: Some(vec![1]),
            ..Default::default()
        };
        let ways: [(&str, SaleScan, Aggregates<SaleAggregate>); 3] = [
            ("count", SaleScan::new(), Aggregates::new()),
            (
                "sum of two fields",
                SaleScan::new(),
                Aggregates::new().sum(SaleAggregate::Units).sum(SaleAggregate::Change),
            ),
            ("count of a filter", SaleScan::new().filters(filter), Aggregates::new()),
        ];
        for (way, scan, asked) in ways {
            let before = walks(node);
            let (took, pages, bytes) = timed(3, || {
                let (scan, asked) = (scan.clone(), asked.clone());
                async move {
                    let mut running = client.aggregate(scan, asked).start().await?;
                    let total = running.total().await?;
                    assert!(total.rows > 0);
                    Ok((running.stats().pages, running.stats().bytes))
                }
            })
            .await?;
            let steps = LoopSteps::between(&before, &walks(node));
            print_way(state, way, took, rows, pages, bytes, steps);
        }
        // the sorted table: every reading handed out, then a count of them
        let rows = readings.len() as u64;
        let before = walks(node);
        let (took, pages, bytes) = timed(3, || async {
            let mut scan = client.scan(ReadingScan::new()).start().await?;
            let mut read = 0u64;
            while let Some(page) = scan.next_page().await {
                read += page?.len() as u64;
            }
            assert_eq!(read, rows);
            Ok((scan.stats().pages, scan.stats().bytes))
        })
        .await?;
        let steps = LoopSteps::between(&before, &walks(node));
        print_way(state, "sorted rows", took, rows, pages, bytes, steps);
        let before = walks(node);
        let (took, pages, bytes) = timed(3, || async {
            let mut running = client.aggregate(ReadingScan::new(), Aggregates::new()).start().await?;
            let total = running.total().await?;
            assert_eq!(total.rows, rows);
            Ok((running.stats().pages, running.stats().bytes))
        })
        .await?;
        let steps = LoopSteps::between(&before, &walks(node));
        print_way(state, "sorted count", took, rows, pages, bytes, steps);
        // and every sensor read back by a get of its own, last, since a get holds what it read until it is
        // evicted again: what a lookup of the sorted table's map costs, which since
        // [O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)
        // takes wider slots
        let sensors = readings.iter().map(|reading| reading.sensor).max().map_or(0, |last| last + 1);
        let before = walks(node);
        let (took, pages, bytes) = timed(3, || async {
            for sensor in 0..sensors {
                let answer = client.send_one(ReadingGet::new(vec![sensor])).await?;
                assert!(answer.error().is_none(), "a get of sensor {sensor} failed");
            }
            Ok((0, 0))
        })
        .await?;
        let steps = LoopSteps::between(&before, &walks(node));
        print_way(state, "sorted gets", took, rows, pages, bytes, steps);
    }
    pool.take().expect("a node").exit()?;
    Ok(())
}

/// Print one way's row of the measurement's table
///
/// # Arguments
///
/// * `state` - Whether the rows were resident or archived
/// * `way` - How they were read
/// * `took` - The median run's wall time
/// * `rows` - The rows read
/// * `pages` - The pages it took
/// * `bytes` - What its answers' bodies held
/// * `steps` - What its runs held their shards' loops for and read, every run's together
fn print_way(state: &str, way: &str, took: std::time::Duration, rows: u64, pages: u64, bytes: u64, steps: LoopSteps) {
    #[allow(clippy::cast_precision_loss)]
    let rate = rows as f64 / took.as_secs_f64();
    // the captures' own cpu each, in microseconds
    #[allow(clippy::cast_precision_loss)]
    let capture_us = steps.capture_cpu_ns as f64 / steps.captures.max(1) as f64 / 1_000.0;
    println!(
        "| {state} | {way} | {:.3} | {rate:.0} | {pages} | {bytes} | {} | {} | {capture_us:.1} | {} | {} | {} |",
        took.as_secs_f64(),
        steps.encodes,
        steps.captures,
        steps.captures_past,
        steps.reads,
        steps.map_reads
    );
}

/// How many runs each way of [`what_a_count_of_small_partitions_costs`] takes, its median the one printed
const TICK_RUNS: usize = 3;

/// The runs each way of [`what_a_count_of_small_partitions_costs`] takes: `SHOAL_AGGREGATE_RUNS`, or
/// [`TICK_RUNS`] unless it names at least one
/// ([O231](../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow))
fn tick_runs() -> usize {
    // the run's own count, or the three every capture before O231 took
    std::env::var("SHOAL_AGGREGATE_RUNS")
        .ok()
        .and_then(|runs| runs.trim().parse::<usize>().ok())
        .filter(|runs| *runs > 0)
        .unwrap_or(TICK_RUNS)
}

/// What some threads of this process spent: their time on a cpu, their time runnable and waiting for one, and
/// the minor faults they took (O231)
#[derive(Debug, Clone, Copy, Default)]
struct ThreadTimes {
    /// Their time on a cpu, in nanoseconds (`schedstat`'s first field)
    on_cpu_ns: u64,
    /// Their time runnable and waiting in a run queue, in nanoseconds (`schedstat`'s second field)
    waiting_ns: u64,
    /// The minor faults they took (`stat`'s tenth field)
    minor_faults: u64,
}

impl ThreadTimes {
    /// Read what the threads named have spent since they started, a thread gone since counted as nothing
    ///
    /// # Arguments
    ///
    /// * `tids` - The threads of this process to read
    fn read(tids: &[i32]) -> Self {
        let mut times = ThreadTimes::default();
        for tid in tids {
            // its time on a cpu and waiting for one
            if let Ok(schedstat) = std::fs::read_to_string(format!("/proc/self/task/{tid}/schedstat")) {
                let mut fields = schedstat.split_whitespace().filter_map(|field| field.parse::<u64>().ok());
                times.on_cpu_ns += fields.next().unwrap_or(0);
                times.waiting_ns += fields.next().unwrap_or(0);
            }
            // its minor faults, the eighth field past its name, whose parentheses may hold anything
            if let Ok(stat) = std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")) {
                if let Some((_, past_name)) = stat.rsplit_once(')') {
                    times.minor_faults += past_name.split_whitespace().nth(7).and_then(|field| field.parse::<u64>().ok()).unwrap_or(0);
                }
            }
        }
        times
    }

    /// What was spent between an earlier reading and this one
    ///
    /// # Arguments
    ///
    /// * `before` - The earlier reading
    fn since(&self, before: &ThreadTimes) -> Self {
        ThreadTimes {
            on_cpu_ns: self.on_cpu_ns.saturating_sub(before.on_cpu_ns),
            waiting_ns: self.waiting_ns.saturating_sub(before.waiting_ns),
            minor_faults: self.minor_faults.saturating_sub(before.minor_faults),
        }
    }
}

/// What this whole process spent, by `getrusage`: its minor faults and its user and system time (O231)
#[derive(Debug, Clone, Copy, Default)]
struct ProcessTimes {
    /// The minor faults its threads took
    minor_faults: u64,
    /// Its threads' user time, in microseconds
    user_us: u64,
    /// Its threads' system time, in microseconds
    system_us: u64,
}

impl ProcessTimes {
    /// Read what this process has spent since it started
    fn read() -> Self {
        // SAFETY: a zeroed rusage is a valid one, and getrusage only writes the one it is handed
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: the pointer is to a live rusage this frame owns
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
            return ProcessTimes::default();
        }
        // a timeval in microseconds, neither field below zero for a process's own times
        let micros = |time: libc::timeval| {
            u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000 + u64::try_from(time.tv_usec).unwrap_or(0)
        };
        ProcessTimes {
            minor_faults: u64::try_from(usage.ru_minflt).unwrap_or(0),
            user_us: micros(usage.ru_utime),
            system_us: micros(usage.ru_stime),
        }
    }

    /// What was spent between an earlier reading and this one
    ///
    /// # Arguments
    ///
    /// * `before` - The earlier reading
    fn since(&self, before: &ProcessTimes) -> Self {
        ProcessTimes {
            minor_faults: self.minor_faults.saturating_sub(before.minor_faults),
            user_us: self.user_us.saturating_sub(before.user_us),
            system_us: self.system_us.saturating_sub(before.system_us),
        }
    }
}

/// One run of a way of [`what_a_count_of_small_partitions_costs`]: its wall time, what its pages walked and held
/// their shards' loops for, what its node's shard threads spent across it, and what the whole process did (O231)
#[derive(Debug, Clone, Copy)]
struct RunFigures {
    /// The run's wall time
    took: std::time::Duration,
    /// What its pages walked, held their shards' loops for and read
    steps: LoopSteps,
    /// What the node's shard threads spent across it
    shards: ThreadTimes,
    /// What the whole process spent across it, the client's threads among them
    process: ProcessTimes,
}

/// The threads of this process pinned within a node's shard cpus: its shards' executors, found again after every
/// start, since a restart's shards are threads of their own (O231)
///
/// # Arguments
///
/// * `shard_cpus` - The cpus the node pinned its shards to (`ShoalPool::shard_cpus`)
fn shard_threads(shard_cpus: &[usize]) -> Vec<i32> {
    // this process's threads pinned to some of those cpus and to no other
    let me = i32::try_from(std::process::id()).unwrap_or(i32::MAX);
    let cpus: std::collections::BTreeSet<usize> = shard_cpus.iter().copied().collect();
    utils::pinned_threads()
        .into_iter()
        .filter(|thread| thread.pid == me && !thread.cpus.is_empty() && thread.cpus.is_subset(&cpus))
        .map(|thread| thread.tid)
        .collect()
}

/// Run one way of [`what_a_count_of_small_partitions_costs`] some times in turn, keeping each run's figures in
/// the order it ran, so a slow run can be told from the rest
/// ([O231](../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow))
///
/// # Arguments
///
/// * `node` - The node, whose walk figures are read around each run, outside its time
/// * `shards` - Its shards' threads
/// * `runs` - How many runs to take
/// * `read` - One run, returning the pages its scan took and the bytes it answered
///
/// # Errors
///
/// Whatever a run returned.
async fn figured_runs<F, Fut>(
    node: &ShoalPool<TallyDb>,
    shards: &[i32],
    runs: usize,
    mut read: F,
) -> Result<(Vec<RunFigures>, u64), TestError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(u64, u64), TestError>>,
{
    let mut figures = Vec::with_capacity(runs);
    let mut pages = 0;
    for _ in 0..runs {
        // what the node, its shards and the process stood at before the run
        let walked = walks(node);
        let threads = ThreadTimes::read(shards);
        let process = ProcessTimes::read();
        // the run itself, timed alone
        let started = std::time::Instant::now();
        pages = read().await?.0;
        let took = started.elapsed();
        // and what each spent across it
        let process = ProcessTimes::read().since(&process);
        let threads = ThreadTimes::read(shards).since(&threads);
        let steps = LoopSteps::between(&walked, &walks(node));
        figures.push(RunFigures {
            took,
            steps,
            shards: threads,
            process,
        });
    }
    Ok((figures, pages))
}

/// Each run's line of [`what_a_count_of_small_partitions_costs`]'s second table, in the order the runs ran (O231)
///
/// # Arguments
///
/// * `state` - Whether the rows were resident or archived
/// * `way` - How they were read
/// * `figures` - Every run's figures, in the order it ran
fn each_run_lines(state: &str, way: &str, figures: &[RunFigures]) -> Vec<String> {
    // nanoseconds and microseconds as milliseconds
    #[allow(clippy::cast_precision_loss)]
    let ms = |ns: u64| ns as f64 / 1e6;
    #[allow(clippy::cast_precision_loss)]
    let us_ms = |us: u64| us as f64 / 1e3;
    figures
        .iter()
        .enumerate()
        .map(|(run, figures)| {
            let (steps, shards, process) = (&figures.steps, &figures.shards, &figures.process);
            format!(
                "| {state} | {way} | {} | {:.4} | {:.2} | {:.2} | {} | {} | {:.2} | {:.2} | {:.2} | {:.2} | {} | {} | {} | {} | {} | {} |",
                run + 1,
                figures.took.as_secs_f64(),
                ms(shards.on_cpu_ns),
                ms(shards.waiting_ns),
                shards.minor_faults,
                process.minor_faults,
                us_ms(process.system_us),
                us_ms(process.user_us),
                ms(steps.merge_cpu_ns),
                ms(steps.task_cpu_ns),
                steps.walks,
                steps.map_reads,
                steps.map_cached,
                steps.take_waits.0,
                steps.take_waits.1,
                steps.busy_us
            )
        })
        .collect()
}

/// What a count of small partitions costs, packed so a tablet holds more of them than one walk hands a page: the
/// wall time of a scan handing every tick out, a count alone and a sum of every tick, resident and archived, with
/// the walks of a tablet each way took a run, why each ended, and what they held their shards' loops for and read
/// ([O186](../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions)); and
/// since [O204](../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)
/// the same of a count and a sum of 44,000 sales packed into four tablets, about 11,000 a tablet, more than a
/// page's 4 MiB of work: a walk of an aggregate's 1 MiB answer bound holds about 2,200 of them in memory and 2,400
/// archived. Since
/// [O231](../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow)
/// it prints each run's own line too, in the order the runs ran, with what its node's shard threads spent across it
/// (time on a cpu, waiting for one, and minor faults) and what the process did, on the allocator
/// `SHOAL_AGGREGATE_ALLOCATOR` names (`mimalloc`, a node's, or else the system's), `SHOAL_AGGREGATE_RUNS` runs a
/// way (three unless named). A measurement, not a check, run as [`what_an_aggregate_costs_beside_a_scan_of_rows`] is
///
/// `SHOAL_AGGREGATE_DIR=/optane/o186 SHOAL_AGGREGATE_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_aggregates -- --ignored --nocapture --exact what_a_count_of_small_partitions_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a count of small partitions costs, printed rather than judged"]
async fn what_a_count_of_small_partitions_costs() -> Result<(), TestError> {
    // under the directory named, or cargo's own
    let temp_dir = match std::env::var("SHOAL_AGGREGATE_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // resident: room for every row, so the first reads are of memory
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 2 << 30;
    // the physical cores its shards keep off, which places them: a taskset places only the client's threads
    conf.resources.exclude_cores = std::env::var("SHOAL_AGGREGATE_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // the cores named, or else cores nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    // the runs each way takes, and the allocator every allocation of the process went to (O231)
    let runs = tick_runs();
    println!(
        "runs: {runs} a way; allocator: {}",
        if choice() == MIMALLOC { "mimalloc" } else { "the system's" }
    );
    // and archived after a restart that evicts what it archived
    conf.resources.memory = 1;
    // 400,000 ticks in four tablets, about 100,000 a tablet: ten walks' worth of partitions each
    let ticks = ticks_in_tablets(400_000, 0..4);
    insert_ticks(&client, &ticks).await?;
    let rows = ticks.len() as u64;
    let summed: i128 = ticks.iter().map(|tick| i128::from(tick.n)).sum();
    // 44,000 sales in the same four tablets of their own table, about 11,000 and 4 MiB a tablet (O204)
    let sales = sales_in_tablets(44_000, 0..4);
    insert_sales(&client, &sales).await?;
    let sale_rows = sales.len() as u64;
    let units: i128 = sales.iter().map(|sale| i128::from(sale.units)).sum();
    println!(
        "| State | Way | Median seconds | Rows a second | Pages | Walks | Walks a page | Ended at limit | Ended at bytes | Ended at range | Ended short | Captures | Capture cpu µs | Captures past 100 µs | Archive reads | Map reads | Map reads cached | Slowest seconds | Device busy µs | Take waits | Take wait µs | Read waits | Read wait µs | Task cpu ms | Merge cpu ms |"
    );
    println!("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    let mut pool = Some(pool);
    let mut client = Some(client);
    // every run's line of the second table, printed once the first is whole (O231)
    let mut each_run = Vec::new();
    for state in ["resident", "archived"] {
        // archived: after a restart, which compacted every log, and once eviction has let every tick go
        if state == "archived" {
            pool.take().expect("a node").exit()?;
            client.take();
            let (restarted, started) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
            wait_ticks_archived(&restarted, &started, std::time::Duration::from_secs(120)).await?;
            wait_sales_archived(&restarted, &started).await?;
            client = Some(restarted);
            pool = Some(started);
        }
        let client = client.as_ref().expect("a client");
        let node = pool.as_ref().expect("a node");
        // this start's shard threads, whose cpu and faults each run reads (O231)
        let shards = shard_threads(node.shard_cpus());
        // every tick handed out and decoded, the control: a page in rows keeps its walks' bound
        let before = walks(node);
        let (figures, pages) = figured_runs(node, &shards, runs, || async {
            let mut scan = client.scan(TickScan::new()).start().await?;
            let mut read = 0u64;
            while let Some(page) = scan.next_page().await {
                read += page?.len() as u64;
            }
            assert_eq!(read, rows);
            Ok((scan.stats().pages, scan.stats().bytes))
        })
        .await?;
        print_tick_way(state, "rows", &figures, rows, pages, LoopSteps::between(&before, &walks(node)));
        each_run.extend(each_run_lines(state, "rows", &figures));
        // a count alone, and a sum of every tick
        let ways: [(&str, Aggregates<TickAggregate>); 2] =
            [("count", Aggregates::new()), ("sum", Aggregates::new().sum(TickAggregate::N))];
        for (way, asked) in ways {
            let before = walks(node);
            let (figures, pages) = figured_runs(node, &shards, runs, || {
                let asked = asked.clone();
                async move {
                    let mut running = client.aggregate(TickScan::new(), asked).start().await?;
                    let total = running.total().await?;
                    // every tick counted once, and summed where a sum was asked
                    assert_eq!(total.rows, rows);
                    if let Some(sum) = total.sum(TickAggregate::N) {
                        assert_eq!(sum, Number::Int(summed));
                    }
                    Ok((running.stats().pages, running.stats().bytes))
                }
            })
            .await?;
            print_tick_way(state, way, &figures, rows, pages, LoopSteps::between(&before, &walks(node)));
            each_run.extend(each_run_lines(state, way, &figures));
        }
        // a count alone and a sum of every sale packed four tablets deep, whose walks meet an aggregate's answer
        // bound at about a quarter of a page's work (O204)
        let ways: [(&str, Aggregates<SaleAggregate>); 2] = [
            ("sales count", Aggregates::new()),
            ("sales sum", Aggregates::new().sum(SaleAggregate::Units)),
        ];
        for (way, asked) in ways {
            let before = walks(node);
            let (figures, pages) = figured_runs(node, &shards, runs, || {
                let asked = asked.clone();
                async move {
                    let mut running = client.aggregate(SaleScan::new(), asked).start().await?;
                    let total = running.total().await?;
                    // every sale counted once, and its units summed where a sum was asked
                    assert_eq!(total.rows, sale_rows);
                    if let Some(sum) = total.sum(SaleAggregate::Units) {
                        assert_eq!(sum, Number::Int(units));
                    }
                    Ok((running.stats().pages, running.stats().bytes))
                }
            })
            .await?;
            print_tick_way(state, way, &figures, sale_rows, pages, LoopSteps::between(&before, &walks(node)));
            each_run.extend(each_run_lines(state, way, &figures));
        }
    }
    // every run of every way, in the order each ran, its shards' cpu and faults beside its walks (O231)
    println!();
    println!("Each run, in the order it ran:");
    println!();
    println!(
        "| State | Way | Run | Seconds | Shard cpu ms | Shard run-queue ms | Shard minor faults | Process minor faults | Process system ms | Process user ms | Merge cpu ms | Task cpu ms | Walks | Map reads | Map reads cached | Take waits | Take wait µs | Device busy µs |"
    );
    println!("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for line in &each_run {
        println!("{line}");
    }
    pool.take().expect("a node").exit()?;
    Ok(())
}

/// Print one way's row of [`what_a_count_of_small_partitions_costs`]'s table, its walks and steps a run, and
/// since [O204](../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)
/// its slowest run, what its devices held it for and its tasks' and merges' cpu
///
/// # Arguments
///
/// * `state` - Whether the rows were resident or archived
/// * `way` - How they were read
/// * `figures` - Every run's figures, in the order it ran (O231)
/// * `rows` - The rows read
/// * `pages` - The pages its last run took
/// * `steps` - What its runs walked, held their shards' loops for and read, every run's together
fn print_tick_way(state: &str, way: &str, figures: &[RunFigures], rows: u64, pages: u64, steps: LoopSteps) {
    // every run's wall time, least first
    let mut runs_took: Vec<std::time::Duration> = figures.iter().map(|run| run.took).collect();
    runs_took.sort();
    // the median run's time, and the slowest's (O204)
    let took = runs_took[runs_took.len() / 2];
    let slowest = runs_took[runs_took.len() - 1];
    // every figure a run's, the runs' together divided among them
    let runs = runs_took.len() as u64;
    #[allow(clippy::cast_precision_loss)]
    let rate = rows as f64 / took.as_secs_f64();
    // the walks of a tablet a page took
    #[allow(clippy::cast_precision_loss)]
    let walks_a_page = steps.walks as f64 / runs as f64 / pages.max(1) as f64;
    // the captures' own cpu each, in microseconds
    #[allow(clippy::cast_precision_loss)]
    let capture_us = steps.capture_cpu_ns as f64 / steps.captures.max(1) as f64 / 1_000.0;
    // the tasks' and merges' cpu a run, in milliseconds
    #[allow(clippy::cast_precision_loss)]
    let (task_ms, merge_ms) = (
        steps.task_cpu_ns as f64 / runs as f64 / 1e6,
        steps.merge_cpu_ns as f64 / runs as f64 / 1e6,
    );
    println!(
        "| {state} | {way} | {:.3} | {rate:.0} | {pages} | {} | {walks_a_page:.2} | {} | {} | {} | {} | {} | {capture_us:.1} | {} | {} | {} | {} | {:.3} | {} | {} | {} | {} | {} | {task_ms:.2} | {merge_ms:.2} |",
        took.as_secs_f64(),
        steps.walks / runs,
        steps.ended_limit / runs,
        steps.ended_bytes / runs,
        steps.ended_range / runs,
        steps.ended_short / runs,
        steps.captures / runs,
        steps.captures_past / runs,
        steps.reads / runs,
        steps.map_reads / runs,
        steps.map_cached / runs,
        slowest.as_secs_f64(),
        steps.busy_us / runs,
        steps.take_waits.0 / runs,
        steps.take_waits.1 / runs,
        steps.read_waits.0 / runs,
        steps.read_waits.1 / runs
    );
}

/// An aggregate's page reads its spec once, at its admission, however many tablets and walks it folds and
/// whichever of its node's shards it lands on: a sum under a filter keeping one region in five over sales
/// spread across every tablet of a node of several shards
/// ([O176](../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
#[tokio::test]
async fn an_aggregates_page_reads_its_spec_once() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<TallyDb>(&temp_dir).await?;
    let sales: Vec<Sale> = (0..3000).map(sale).collect();
    insert_sales(&client, &sales).await?;
    // one region in five, its units summed
    let filter = SaleFilter {
        region: Some(vec![2]),
        ..Default::default()
    };
    let kept: Vec<Sale> = sales.iter().filter(|sale| sale.region == 2).cloned().collect();
    let before = walks(&pool);
    let total = total_of(&client, SaleScan::new().filters(filter), every_term()).await?;
    let after = walks(&pool);
    assert_totals(&total, &kept);
    // every page answered, each over many walks, and each read its spec once
    let pages = after.client.answered - before.client.answered;
    let walked = after.scan.pages - before.scan.pages;
    let specs = after.specs_read - before.specs_read;
    assert_eq!(after.client.refused, before.client.refused, "a page was refused");
    assert!(walked >= pages * 4, "{walked} walks in {pages} pages, too few for a spec read a walk to show");
    assert_eq!(specs, pages, "{pages} pages over {walked} walks read their spec {specs} times");
    pool.exit()?;
    drop(client);
    Ok(())
}
