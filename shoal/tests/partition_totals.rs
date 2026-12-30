//! Integration tests for a partition's totals, folded on its shard (F195)
//!
//! A total is asked of the rows a get names, and is answered with how many there are and sums, leasts and greatests of
//! their fields, and none of the rows ([F195](../../docs/src/features/partition-totals.md)). These hold each total to
//! the tests' own arithmetic over the rows the same get answers with, from memory and from the archives.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::aggregates::{Aggregates, Number, Partial};
use shoal::client::{Errors, FromShoal, Shoal};
use shoal::shared::protocol::error::ErrorCode;
use shoal::server::replication::ReadVerb;
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::queries::SortRange;
use shoal::shared::responses::ResponseActionNames;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::traits::{QuerySupport, RkyvSupport};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::ops::Bound;

mod utils;

use utils::TestError;

/// A reading of a sensor, many to a partition
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "MeterDb")]
pub struct Reading {
    /// The sensor, which a partition is
    #[shoal(partition)]
    pub sensor: u64,
    /// When it was taken, which its partition is sorted by
    #[shoal(sort, aggregate)]
    pub at: u64,
    /// What kind of reading it is
    #[shoal(filter)]
    pub kind: u32,
    /// What it read, a multiple of a quarter so any order sums to the same
    #[shoal(aggregate)]
    pub value: f32,
    /// How far it was off, below zero as often as above, where that is known
    #[shoal(aggregate)]
    pub drift: Option<i64>,
}

/// A meter, one to a partition
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "MeterDb")]
pub struct Meter {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The region it is in
    #[shoal(filter)]
    pub region: u32,
    /// What it has counted
    #[shoal(aggregate)]
    pub count: u32,
    /// What it costs, where it has a price
    #[shoal(aggregate)]
    pub price: Option<f64>,
}

/// A schema of a table of each kind
#[db]
pub struct MeterDb {
    /// The readings
    pub readings: PersistentSortedTable<Reading, FileSystem>,
    /// The meters
    pub meters: PersistentUnsortedTable<Meter, FileSystem>,
}

/// The sensors with readings, enough of them to lie on every shard
const SENSORS: u64 = 12;

/// The readings of each sensor
const READINGS: u64 = 200;

/// The meters
const METERS: u64 = 60;

/// A reading, its fields a function of its key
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
        value: (at % 50) as f32 * 0.25 - 5.5,
        // every seventh has none
        drift: (at % 7 != 0).then(|| (at as i64 % 31) - 15 + sensor as i64),
    }
}

/// A meter, its fields a function of its key
///
/// # Arguments
///
/// * `id` - The meter
fn meter(id: u64) -> Meter {
    Meter {
        id,
        region: (id % 5) as u32,
        count: (id as u32 % 17) * 3,
        price: (id % 4 != 0).then(|| id as f64 * 0.25),
    }
}

/// Write rows through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The rows
async fn insert<R>(client: &Shoal<MeterDbClient>, rows: impl IntoIterator<Item = R>) -> Result<(), TestError>
where
    R: Into<<MeterDbClient as QuerySupport>::QueryKinds>,
{
    let mut rows = rows.into_iter().peekable();
    while rows.peek().is_some() {
        let mut bundle = client.query();
        for row in rows.by_ref().take(500) {
            bundle = bundle.add(row);
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    Ok(())
}

/// Every row a get answers with, read to the client
///
/// # Arguments
///
/// * `client` - The client
/// * `get` - The get
async fn selected<R>(
    client: &Shoal<MeterDbClient>,
    get: impl Into<<MeterDbClient as QuerySupport>::QueryKinds>,
) -> Result<Vec<R>, TestError>
where
    R: FromShoal<MeterDbClient> + RkyvSupport,
    R::Archived: Deserialize<R, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    let mut answers = client.send(client.query().add(get)).await?;
    let mut rows = Vec::new();
    while let Some(answer) = answers.next().await? {
        assert!(answer.error().is_none(), "the get failed");
        if let Some(found) = answer.access::<R>()? {
            for row in found.iter() {
                rows.push(R::deserialize(row).expect("a row that reads back"));
            }
        }
    }
    Ok(rows)
}

/// Everything there is to ask of a reading
fn of_readings() -> Aggregates<ReadingAggregate> {
    Aggregates::new()
        .sum(ReadingAggregate::At)
        .min(ReadingAggregate::At)
        .max(ReadingAggregate::At)
        .avg(ReadingAggregate::Value)
        .min(ReadingAggregate::Value)
        .avg(ReadingAggregate::Drift)
        .min(ReadingAggregate::Drift)
        .max(ReadingAggregate::Drift)
}

/// Hold a total of readings to the tests' own arithmetic over the readings themselves
///
/// # Arguments
///
/// * `total` - The total
/// * `rows` - The readings
/// * `case` - What was asked, for a failure's message
fn assert_readings(total: &Partial, rows: &[Reading], case: &str) {
    let int = |value: Option<i128>| value.map(Number::Int);
    let ats = || rows.iter().map(|row| i128::from(row.at));
    let values = || rows.iter().map(|row| f64::from(row.value));
    let drifts = || rows.iter().filter_map(|row| row.drift).map(i128::from);
    // a sum of no value is none, which an iterator's is not
    let summed = |values: Vec<i128>| (!values.is_empty()).then(|| values.iter().sum());
    assert_eq!(total.rows, rows.len() as u64, "{case}: the count");
    assert_eq!(total.sum(ReadingAggregate::At), int(summed(ats().collect())), "{case}: the times' sum");
    assert_eq!(total.min(ReadingAggregate::At), int(ats().min()), "{case}: the first time");
    assert_eq!(total.max(ReadingAggregate::At), int(ats().max()), "{case}: the last time");
    let value = (!rows.is_empty()).then(|| values().sum::<f64>());
    assert_eq!(total.sum(ReadingAggregate::Value), value.map(Number::Float), "{case}: the values' sum");
    assert_eq!(total.average(ReadingAggregate::Value), value.map(|sum| sum / rows.len() as f64), "{case}: their average");
    let least = values().reduce(f64::min);
    assert_eq!(total.min(ReadingAggregate::Value), least.map(Number::Float), "{case}: the least value");
    // a reading with no drift is counted, and is in no sum, least, greatest or average of them
    let drift = summed(drifts().collect());
    assert_eq!(total.sum(ReadingAggregate::Drift), int(drift), "{case}: the drifts' sum");
    assert_eq!(total.min(ReadingAggregate::Drift), int(drifts().min()), "{case}: the least drift");
    assert_eq!(total.max(ReadingAggregate::Drift), int(drifts().max()), "{case}: the greatest drift");
    let average = drift.map(|sum| sum as f64 / drifts().count() as f64);
    assert_eq!(total.average(ReadingAggregate::Drift), average, "{case}: their average");
}

/// Hold a total of meters to the tests' own arithmetic over the meters themselves
///
/// # Arguments
///
/// * `total` - The total
/// * `rows` - The meters
/// * `case` - What was asked, for a failure's message
fn assert_meters(total: &Partial, rows: &[Meter], case: &str) {
    let counts = || rows.iter().map(|row| i128::from(row.count));
    let prices: Vec<f64> = rows.iter().filter_map(|row| row.price).collect();
    assert_eq!(total.rows, rows.len() as u64, "{case}: the count");
    let sum = (!rows.is_empty()).then(|| Number::Int(counts().sum()));
    assert_eq!(total.sum(MeterAggregate::Count), sum, "{case}: the counts' sum");
    assert_eq!(total.max(MeterAggregate::Count), counts().max().map(Number::Int), "{case}: the greatest count");
    let price = (!prices.is_empty()).then(|| Number::Float(prices.iter().sum()));
    assert_eq!(total.sum(MeterAggregate::Price), price, "{case}: the prices' sum");
}

/// Wait until a scan of either table reads nothing from memory, which a node that evicts what it archived reaches soon after
/// its start
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
async fn wait_archived(client: &Shoal<MeterDbClient>, pool: &ShoalPool<MeterDb>) -> Result<(), TestError> {
    // the rows every shard's walks took from memory
    let resident = || {
        let shards = pool.read_verb(None, ReadVerb::Walks).expect("the shards answered").into_iter();
        let figures = shards.map(|shard| serde_json::from_value::<ScanFigures>(shard.expect("walk figures")).expect("they read back"));
        figures.map(|figures| figures.scan.resident).sum::<u64>()
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let before = resident();
        assert_eq!(client.aggregate(ReadingScan::new(), Aggregates::new()).start().await?.total().await?.rows, SENSORS * READINGS);
        let mut rows = client.scan(ReadingScan::new()).start().await?;
        while let Some(page) = rows.next_page().await {
            page?;
        }
        let mut rows = client.scan(MeterScan::new()).start().await?;
        while let Some(page) = rows.next_page().await {
            page?;
        }
        if resident() == before {
            return Ok(());
        }
        assert!(std::time::Instant::now() < deadline, "the rows never left memory");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Hold the totals of many gets to a fold of the rows each answers with, returning how many rows that was
///
/// # Arguments
///
/// * `client` - The client
/// * `state` - Where the rows are read from, for a failure's message
async fn totals_match(client: &Shoal<MeterDbClient>, state: &str) -> Result<usize, TestError> {
    let kinds = |kinds: &[u32]| ReadingFilter { kind: Some(kinds.to_vec()), ..Default::default() };
    let range = |start, end| SortRange { start, end };
    let gets = [
        ("a partition", ReadingGet::new(vec![3])),
        ("some of its rows by key, one of them of none", ReadingGet::new(vec![3]).sort_keys(vec![5, 9, 150, 9_999])),
        ("a range of it", ReadingGet::new(vec![4]).sort_range(range(Bound::Excluded(20), Bound::Included(77)))),
        ("all past a row", ReadingGet::new(vec![4]).sort_range(range(Bound::Included(140), Bound::Unbounded))),
        ("one kind of its rows", ReadingGet::new(vec![5]).filters(kinds(&[1]))),
        (
            "some kinds of a range of it",
            ReadingGet::new(vec![5]).sort_range(range(Bound::Included(10), Bound::Excluded(60))).filters(kinds(&[0, 2])),
        ),
        ("one row with no drift", ReadingGet::new(vec![6]).sort_keys(vec![14])),
        // over both shards, one of them with no partition
        ("several partitions", ReadingGet::new(vec![1, 2, 3, 700, 8, 11])),
        ("some rows of every partition", ReadingGet::new((0..SENSORS).collect()).filters(kinds(&[2]))),
        ("a partition of no row", ReadingGet::new(vec![900])),
        ("a range of no row", ReadingGet::new(vec![3]).sort_range(range(Bound::Included(5_000), Bound::Unbounded))),
        ("a filter that keeps none", ReadingGet::new(vec![3]).filters(kinds(&[77]))),
    ];
    let mut seen = 0;
    for (case, get) in gets {
        let case = format!("{case}, {state}");
        // asked first, so that where nothing is in memory the total itself is what waits for its partitions
        let total = client.total(get.clone(), of_readings()).await?;
        let rows: Vec<Reading> = selected(client, get).await?;
        assert_readings(&total, &rows, &case);
        seen += rows.len();
    }
    // the other kind of table, a row a partition
    let asked = || Aggregates::new().sum(MeterAggregate::Count).max(MeterAggregate::Count).avg(MeterAggregate::Price);
    let regions = MeterFilter { region: Some(vec![1, 4]), ..Default::default() };
    for (case, get) in [
        ("a meter", MeterGet::new(vec![7])),
        ("a meter with no price", MeterGet::new(vec![8])),
        ("every meter, and some that are not", MeterGet::new((0..METERS + 9).collect())),
        ("those of some regions", MeterGet::new((0..METERS).collect()).filters(regions)),
        ("no meter", MeterGet::new(vec![5_000])),
    ] {
        let case = format!("{case}, {state}");
        let total = client.total(get.clone(), asked()).await?;
        let rows: Vec<Meter> = selected(client, get).await?;
        assert_meters(&total, &rows, &case);
        seen += rows.len();
    }
    Ok(seen)
}

/// A total is what a fold of its get's rows comes to, whichever rows of however many partitions it names and whichever its
/// filters keep: from memory, from the archives, and from both at once
#[tokio::test]
async fn a_total_is_a_fold_of_the_rows_its_get_answers_with() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<MeterDb>(conf.clone()).await?;
    let readings = (0..SENSORS).flat_map(|sensor| (0..READINGS).map(move |at| reading(sensor, at)));
    insert(&client, readings).await?;
    insert(&client, (0..METERS).map(meter)).await?;
    let resident = totals_match(&client, "resident").await?;
    // the cases are of rows, and not of nothing twice
    assert!(resident > 2_000, "{resident}");
    pool.exit()?;
    drop(client);
    // a node that keeps nothing in memory reads every partition from its archive
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<MeterDb>(conf.clone()).await?;
    wait_archived(&client, &pool).await?;
    assert_eq!(totals_match(&client, "archived").await?, resident);
    pool.exit()?;
    drop(client);
    // and one that holds a partition's new rows folds them with the archived ones they are not yet merged with
    conf.resources.memory = 100 << 20;
    let (client, pool) = utils::start_with_conf::<MeterDb>(conf).await?;
    insert(&client, (0..SENSORS).map(|sensor| reading(sensor, READINGS + 4))).await?;
    // a row written over is counted once, by its new value
    insert(&client, [Reading { value: 100.25, ..reading(3, 9) }]).await?;
    assert!(totals_match(&client, "in both").await? > resident);
    pool.exit()?;
    Ok(())
}

/// A total's answer is a total and holds no row, so one of ten thousand rows is as many bytes as one of ten
#[tokio::test]
async fn a_totals_answer_carries_no_rows() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<MeterDb>(&temp_dir).await?;
    insert(&client, (0..10).map(|at| reading(1, at))).await?;
    insert(&client, (0..10_000).map(|at| reading(2, at))).await?;
    let mut sizes = Vec::new();
    for (sensor, rows) in [(1, 10), (2, 10_000)] {
        // the query a total sends, so the answer is seen as it came
        let query = MeterDbClient::into_total(ReadingGet::new(vec![sensor]).into(), of_readings().terms()).expect("a total");
        let answer = client.send_one(query).await?;
        assert_eq!(answer.kind(), ResponseActionNames::Total);
        assert!(answer.access::<Reading>().is_err(), "a total came with rows");
        assert_eq!(answer.get_total().expect("a total").partial()?.rows, rows);
        sizes.push(answer.wire_bytes());
    }
    assert_eq!(sizes[0], sizes[1]);
    pool.exit()?;
    Ok(())
}

/// Partitions with no row to fold count none, and have no sum, least, greatest or average: one never written, one whose rows
/// were all deleted, and one a filter keeps nothing of
#[tokio::test]
async fn a_partition_with_no_rows_counts_none() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<MeterDb>(&temp_dir).await?;
    insert(&client, (0..5).map(|at| reading(1, at))).await?;
    insert(&client, [meter(1)]).await?;
    assert_eq!(client.total(ReadingGet::new(vec![1]), Aggregates::new()).await?.rows, 5);
    // every row of one is deleted
    for at in 0..5 {
        client.send_one(ReadingDelete::new(1, at)).await?;
    }
    client.send_one(MeterDelete::new(1)).await?;
    for sensor in [1, 2] {
        let total = client.total(ReadingGet::new(vec![sensor]), of_readings()).await?;
        assert_readings(&total, &[], &format!("sensor {sensor}"));
        assert!(total.values.iter().all(|value| value.value.is_none() && value.counted == 0), "{total:?}");
    }
    for id in [1, 2] {
        let asked = Aggregates::new().sum(MeterAggregate::Count).max(MeterAggregate::Count).avg(MeterAggregate::Price);
        assert_meters(&client.total(MeterGet::new(vec![id]), asked).await?, &[], &format!("meter {id}"));
    }
    // and as a statement
    let none = client.total_text("SELECT COUNT(*), MAX(at) FROM Reading WHERE sensor = 2").await?;
    assert_eq!((none.rows, none.max(ReadingAggregate::At)), (0, None));
    pool.exit()?;
    Ok(())
}

/// A statement asks what the typed call does, its row read under its own headings, and what a total takes none of is refused
/// by name before anything is sent
#[tokio::test]
async fn a_statement_asks_for_a_total() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<MeterDb>(&temp_dir).await?;
    insert(&client, (0..3).flat_map(|sensor| (0..50).map(move |at| reading(sensor, at)))).await?;
    let query = "SELECT COUNT(*), SUM(at), MIN(drift), AVG(value) FROM Reading WHERE sensor IN (1, 2) AND at >= 10 AND kind = 1";
    let get = ReadingGet::new(vec![1, 2])
        .sort_range(SortRange { start: Bound::Included(10), end: Bound::Unbounded })
        .filters(ReadingFilter { kind: Some(vec![1]), ..Default::default() });
    let asked = Aggregates::new().sum(ReadingAggregate::At).min(ReadingAggregate::Drift).avg(ReadingAggregate::Value);
    let typed = client.total(get, asked).await?;
    assert!(typed.rows > 20);
    assert_eq!(client.total_text(query).await?, typed);
    // as a row, a column each
    let statement = MeterDbClient::parse_total(query).expect("it binds");
    assert_eq!(statement.aggregate.headings, ["COUNT(*)", "SUM(at)", "MIN(drift)", "AVG(value)"]);
    assert_eq!(statement.aggregate.row(&typed)[0], typed.rows.to_string());
    // text sent as any query is would be answered by a node too old to know a total by a closed connection
    let error = MeterDbClient::parse(query).err().expect("a total is no get");
    assert!(error.to_string().contains("total_shql"), "{error}");
    for (query, says) in [
        ("SELECT COUNT(*) FROM Reading WHERE sensor = 1 LIMIT 3", "LIMIT"),
        ("SELECT COUNT(*) FROM Reading WHERE sensor = 1 GROUP BY kind", "GROUP BY"),
        ("SELECT COUNT(drift) FROM Reading WHERE sensor = 1", "COUNT(drift)"),
        ("SELECT COUNT(DISTINCT kind) FROM Reading WHERE sensor = 1", "COUNT(DISTINCT kind)"),
        ("SELECT APPROX_COUNT_DISTINCT(kind) FROM Reading WHERE sensor = 1", "APPROX_COUNT_DISTINCT(kind)"),
        ("SELECT SUM(kind) FROM Reading WHERE sensor = 1", "kind"),
        ("SELECT COUNT(*) FROM Reading WHERE kind = 1", "Missing partition key"),
        ("SELECT * FROM Reading WHERE sensor = 1", "asks for rows"),
    ] {
        let error = client.total_text(query).await.expect_err(query);
        assert!(error.to_string().contains(says), "{query}: {error}");
    }
    let limited = client.total(ReadingGet::new(vec![1]).limit(2), Aggregates::new()).await;
    assert!(matches!(&limited, Err(Errors::Config(why)) if why.contains("no limit")), "{limited:?}");
    pool.exit()?;
    Ok(())
}

/// A partition that cannot be read fails the whole total by name, whichever of those it names that is, and once it can be read
/// the total is of every row
#[tokio::test]
async fn an_unreadable_partition_fails_the_total() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // a log that rotates every few writes, so every partition is archived rather than replayed into memory
    let (client, pool) = utils::start_with_conf::<MeterDb>(utils::build_pressured_config(&temp_dir)).await?;
    for at in 0..20 {
        insert(&client, (0..SENSORS).map(|sensor| reading(sensor, at))).await?;
    }
    // what is still in the last log is replayed by the next start, so other sensors' readings are what it holds
    for sensor in 1_000..1_400 {
        insert(&client, [reading(sensor, 1)]).await?;
    }
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start::<MeterDb>(&temp_dir).await?;
    // nothing is told apart as root, which reads a directory whatever its mode is
    let Some(hidden) = utils::UnreadableArchives::new(&temp_dir, "Reading") else {
        pool.exit()?;
        return Ok(());
    };
    // partitions of no row beside those that cannot be read, first and last, whose shares alone are a total of nothing
    let keys = |sensors: std::ops::Range<u64>| -> Vec<u64> { [700, 701].into_iter().chain(sensors).chain([800, 801]).collect() };
    for sensors in [0..1, 0..SENSORS] {
        let asked = client.total(ReadingGet::new(keys(sensors.clone())), of_readings());
        let answered = tokio::time::timeout(std::time::Duration::from_secs(20), asked).await.expect("it was never answered");
        // never a total of the partitions that could be read
        assert!(matches!(&answered, Err(Errors::Server { code: ErrorCode::StorageRead, .. })), "{sensors:?}: {answered:?}");
    }
    drop(hidden);
    assert_eq!(client.total(ReadingGet::new(keys(0..SENSORS)), of_readings()).await?.rows, SENSORS * 20);
    pool.exit()?;
    Ok(())
}

/// One partition that cannot be read fails a total of it and others that can be, whichever of their reads ends first
///
/// Each partition is parked for on its own, and the last one read is what answers, so a failure among the ones before it is
/// kept until then.
#[tokio::test]
async fn one_unreadable_partition_of_several_fails_the_total() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let archives = |dir: &tempfile::TempDir| -> std::collections::BTreeSet<std::path::PathBuf> {
        let entries = std::fs::read_dir(dir.path().join("Reading").join("archives")).expect("the archives");
        entries.map(|entry| entry.expect("an entry").path()).filter(|path| path.is_file()).collect()
    };
    // the first sensors' readings are archived by one start, and the others' by the next, on the one shard
    for sensors in [0..4u64, 4..40] {
        let (client, pool) = utils::start_with_conf::<MeterDb>(utils::build_single_shard_config(&temp_dir)).await?;
        insert(&client, sensors.map(|sensor| reading(sensor, 1))).await?;
        pool.exit()?;
    }
    // a start archives what the one before it logged, so the first sensors' are archived alone so far
    let before = archives(&temp_dir);
    let (client, pool) = utils::start_with_conf::<MeterDb>(utils::build_single_shard_config(&temp_dir)).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<MeterDb>(utils::build_single_shard_config(&temp_dir)).await?;
    let old: Vec<_> = archives(&temp_dir).intersection(&before).cloned().collect();
    assert_eq!(old.len(), 1, "the first sensors' archive was written over");
    let _hidden = utils::MissingArchives::one(&temp_dir, "Reading", &old[0]);
    // the one that is gone first, so its read ends before the others', and then last
    for keys in [vec![0, 20, 21, 22, 23], vec![25, 26, 27, 28, 1]] {
        let answered = client.total(ReadingGet::new(keys.clone()), of_readings()).await;
        let Err(Errors::Server { code: ErrorCode::ArchiveMissing, .. }) = &answered else {
            panic!("{keys:?} was answered {answered:?}");
        };
    }
    // and those that can be read have their total
    assert_eq!(client.total(ReadingGet::new((4..40).collect()), Aggregates::new()).await?.rows, 36);
    pool.exit()?;
    Ok(())
}
