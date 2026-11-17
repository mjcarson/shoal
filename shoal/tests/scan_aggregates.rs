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
use shoal::shared::protocol::scan::TokenError;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};

mod utils;

use utils::TestError;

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

/// A schema of an unsorted table and a sorted one, each with fields that aggregate
#[db]
pub struct TallyDb {
    /// The sales
    pub sales: PersistentUnsortedTable<Sale, FileSystem>,
    /// The readings
    pub readings: PersistentSortedTable<Reading, FileSystem>,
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
async fn timed<F, Fut>(runs: usize, mut read: F) -> Result<(std::time::Duration, u64, u64), TestError>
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
    Ok((took[runs / 2], last.0, last.1))
}

/// What an aggregate costs beside a scan of rows of the same table, resident and archived: the wall time of
/// a scan handing every row out, a count alone, two sums of every row and a count held to a filter, and
/// what each answered its client (F156). A measurement, not a check: run it on a quiet host in release,
/// its storage on a filesystem that reads directly
///
/// `SHOAL_AGGREGATE_DIR=/optane/f156 taskset -c 12-15 cargo test --release -p shoal --test scan_aggregates -- --ignored --nocapture what_an_aggregate_costs`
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
    let (client, pool) = utils::start_with_conf::<TallyDb>(conf.clone()).await?;
    // and archived after a restart that evicts what it archived
    conf.resources.memory = 1;
    let sales: Vec<Sale> = (0..200_000).map(sale).collect();
    insert_sales(&client, &sales).await?;
    println!("| State | Way | Median seconds | Rows a second | Pages | Answer bytes |");
    println!("| --- | --- | ---: | ---: | ---: | ---: |");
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
        let rows = sales.len() as u64;
        // every row handed out and decoded, as a caller reading the table reads it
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
        print_way(state, "rows", took, rows, pages, bytes);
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
            print_way(state, way, took, rows, pages, bytes);
        }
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
fn print_way(state: &str, way: &str, took: std::time::Duration, rows: u64, pages: u64, bytes: u64) {
    #[allow(clippy::cast_precision_loss)]
    let rate = rows as f64 / took.as_secs_f64();
    println!(
        "| {state} | {way} | {:.3} | {rate:.0} | {pages} | {bytes} |",
        took.as_secs_f64()
    );
}
