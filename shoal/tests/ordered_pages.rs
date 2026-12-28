//! Ordered pages on one node ([F166](../../docs/src/features/ordered-pages.md)): a page of target kind 3
//! reads one tablet's range of a declared table's order index, its entries in order or its whole rows in
//! that order, each page past the position the last left
//!
//! A standalone node of a schema with a declared table and one that declares none. Pages are asked raw,
//! through the client's hook that sends one page as it is written, and each answer is read by the client's
//! own readers, held to its page.

use deepsize2::DeepSizeOf;
use rkyv::util::AlignedVec;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::{Errors, Shoal};
use shoal::shared::auth::Credentials;
use shoal::server::conf::{Auth, BulkLevel, Levels, Scans};
use shoal::shared::levels::LatencyLevel;
use shoal::shared::pools::Media;
use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest, WalkAnswer};
use shoal::shared::grants::Privileges;
use shoal::shared::identity::TableId;
use shoal::shared::ordered::{ordered_fingerprint, OrderedEntry, OrderedSpec};
use shoal::shared::placement::tablet_range;
use shoal::shared::protocol::auth::AuthMechanisms;
use shoal::shared::protocol::cancel::CLIENT_CAP_CANCEL;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::scan::{
    OrderedPage, PageExpect, PageKeys, RowsPage, ScanAnswer, ScanBody, ScanCursor, ScanEnded, ScanPage, ScanTarget,
    TabletSet, CLIENT_CAP_ORDERED_SCANS, CLIENT_CAP_SCANS, SCAN_MAX_ANSWER_BYTES,
};
use shoal::shared::protocol::stats::{OrderStats, ScanFigures};
use shoal::shared::protocol::stream::CLIENT_CAP_STREAMS;
use shoal::shared::protocol::{self, handshake};
use shoal::shared::traits::{PartitionKeySupport, QuerySupport, RkyvSupport, ShoalUnsortedTable};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

mod utils;

use utils::TestError;

/// One sensor's reading a day, in day order under its sensor, its value covered
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PageDb", spread = 1)]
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
    /// A note no entry covers
    #[shoal(update)]
    pub note: String,
}

/// A row of a table that declares no order
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PageDb")]
pub struct Plain {
    /// Its key
    #[shoal(partition)]
    pub id: u64,
    /// A value
    #[shoal(update)]
    pub value: i64,
}

/// The schema every row here belongs to
#[db]
pub struct PageDb {
    /// The readings, which declare an order
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
    /// Rows that declare none
    pub plain: PersistentUnsortedTable<Plain, FileSystem>,
}

/// A client of the schema
type Client = Shoal<PageDbClient>;

/// The rows the writes left, by sensor and day
type Model = BTreeMap<(u64, u32), Reading>;

/// A reading of a sensor and a day with a value
///
/// # Arguments
///
/// * `sensor` - The sensor
/// * `day` - The day
/// * `value` - The value
fn reading(sensor: u64, day: u32, value: i64) -> Reading {
    Reading {
        sensor,
        day,
        value,
        note: format!("note {value}"),
    }
}

/// Write six sensors' 200 days in a scattered order, delete every seventh of sensor 2's from day 3, and
/// update every fifth of sensor 2's value
///
/// # Arguments
///
/// * `client` - The client
async fn write(client: &Client) -> Result<Model, TestError> {
    let mut model = Model::new();
    for sensor in 0..6u64 {
        for step in 0..200u32 {
            // a day in a scattered order, every one once
            let day = (step * 73) % 200;
            let row = reading(sensor, day, i64::from(day) * 10 + sensor as i64);
            client.send_one(row.clone()).await?;
            model.insert((sensor, day), row);
        }
    }
    for day in (3..200u32).step_by(7) {
        client.send_one(ReadingDelete::new(2, day)).await?;
        model.remove(&(2, day));
    }
    for day in (0..200u32).step_by(5) {
        if let Some(row) = model.get_mut(&(2, day)) {
            client
                .send_one(ReadingUpdate {
                    partition_key: (2, day),
                    value: Some(-i64::from(day)),
                    note: None,
                })
                .await?;
            row.value = -i64::from(day);
        }
    }
    Ok(model)
}

/// The entries the index should hold of a sensor's days in a range, in order
///
/// # Arguments
///
/// * `model` - The rows the writes left
/// * `sensor` - The sensor
/// * `days` - The days, from inclusive to exclusive
fn expected(model: &Model, sensor: u64, days: std::ops::Range<u32>) -> Vec<OrderedEntry> {
    let mut entries: Vec<OrderedEntry> = model
        .range((sensor, days.start)..(sensor, days.end))
        .map(|(_, row)| {
            let id = row.get_partition_key();
            let (mut encoding, mut cover) = (Vec::new(), Vec::new());
            assert!(row.order_entry(id, &mut encoding, &mut cover).expect("an entry"));
            OrderedEntry { encoding, id, cover }
        })
        .collect();
    entries.sort_by(|left, right| left.encoding.cmp(&right.encoding));
    entries
}

thread_local! {
    /// The latency level this thread's ordered pages name, none for their kind's, Standard: a test of how
    /// a device paces an ordered page's reads names Bulk, the one level that gives way at a device
    /// ([F175](../../docs/src/features/latency-levels-at-a-device.md))
    static LEVEL: std::cell::Cell<Option<LatencyLevel>> = const { std::cell::Cell::new(None) };
}

/// Have this thread's ordered pages name Bulk, so their reads give way at their device as every
/// scan's did before F175, until the guard drops
#[must_use]
fn at_bulk() -> impl Drop {
    /// Puts the thread's level back as it drops
    struct Reset;
    impl Drop for Reset {
        /// Each page after it at its kind's level again
        fn drop(&mut self) {
            LEVEL.with(|level| level.set(None));
        }
    }
    LEVEL.with(|level| level.set(Some(LatencyLevel::Bulk)));
    Reset
}

/// An ordered page of a sensor's days, at a position or its lower bound
///
/// # Arguments
///
/// * `spec` - The page's bounds
/// * `table` - The table it names
/// * `position` - Where the page before it left the range, empty for none
/// * `rows` - The most entries it hands out
fn ordered_page(spec: &OrderedSpec, table: TableId, position: &[u8], rows: u32) -> ScanPage {
    let tablet = spec.tablet().expect("its bounds are in a tablet");
    let fingerprint = PageDbClient::table_fingerprint_of(table).map(ordered_fingerprint).unwrap_or(0);
    ScanPage {
        page: Uuid::now_v7(),
        scan: Uuid::now_v7(),
        target: table.0,
        fingerprint,
        layout: 0,
        kind: ScanTarget::Ordered,
        level: None,
        // its kind's, Standard, unless the test names Bulk (F175)
        latency: LEVEL.with(std::cell::Cell::get),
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

/// What an answer says of its body, for a client's reader
///
/// # Arguments
///
/// * `answer` - The answer's head
fn expect_of(answer: &ScanAnswer) -> PageExpect<'static> {
    PageExpect {
        layout: answer.layout,
        body_len: answer.body_len,
        chunks: answer.chunks,
        partitions: answer.partitions_out,
        rows: answer.rows_out,
        reached: answer.reached,
        max_body: u64::from(SCAN_MAX_ANSWER_BYTES) * 2,
        cut: false,
        keys: PageKeys::ANY,
    }
}

/// The bounds of a sensor's days, from inclusive to exclusive, in its tablet
///
/// # Arguments
///
/// * `sensor` - The sensor
/// * `days` - The days, or every day
/// * `rows` - For whole rows, the scan's row spec
fn bounds(sensor: u64, days: Option<std::ops::Range<u32>>, rows: bool) -> OrderedSpec {
    let mut scan = ReadingScan::under(ReadingPlacement { sensor });
    if let Some(days) = days {
        scan = scan.from(ReadingOrder { day: days.start }).to(ReadingOrder { day: days.end });
    }
    let tablet = scan.tablets()[0];
    let (lower, upper) = scan.bounds(tablet);
    OrderedSpec {
        lower,
        upper,
        rows: rows.then(|| RkyvSupport::serialize(&ReadingScan::new().spec()).expect("a spec archives").to_vec()),
    }
}

/// Read a range through ordered pages of some entries each, each held to its page before the next asks
/// past it, and say what each page answered
///
/// # Arguments
///
/// * `client` - The client
/// * `spec` - The range
/// * `rows` - The most entries a page hands out
async fn entries_of(
    client: &Client,
    spec: &OrderedSpec,
    rows: u32,
) -> Result<(Vec<OrderedEntry>, Vec<ScanAnswer>), TestError> {
    let tablet = spec.tablet().expect("a tablet");
    let (mut entries, mut answers) = (Vec::new(), Vec::new());
    let mut position = Vec::new();
    loop {
        let page = ordered_page(spec, TableId::of("Reading"), &position, rows);
        let (answer, body) = client.ask_scan_page(&page).await?;
        answer.check_against(&page, page.body_bound()).expect("the answer is its page's");
        let read = OrderedPage::read(body, &expect_of(&answer), &spec.from(&position), &spec.upper)
            .expect("an ordered page a client reads");
        entries.extend(read.into_entries().expect("its entries"));
        let cursor = answer.cursor();
        let finished = answer.finished(&page).contains(tablet);
        answers.push(answer);
        match cursor {
            Some(cursor) => {
                assert!(cursor.position > position, "a page moved its range back or nowhere");
                position = cursor.position;
            }
            None => {
                assert!(finished, "a page left no cursor and did not finish its tablet");
                break;
            }
        }
    }
    Ok((entries, answers))
}

/// Read a range's whole rows through ordered pages of some rows each, as the index orders them
///
/// # Arguments
///
/// * `client` - The client
/// * `spec` - The range, with its row spec
/// * `rows` - The most rows a page hands out
async fn rows_of(client: &Client, spec: &OrderedSpec, rows: u32) -> Result<(Vec<Reading>, Vec<ScanAnswer>), TestError> {
    let (mut got, mut answers) = (Vec::new(), Vec::new());
    let mut position = Vec::new();
    loop {
        let page = ordered_page(spec, TableId::of("Reading"), &position, rows);
        let (answer, body) = client.ask_scan_page(&page).await?;
        answer.check_against(&page, page.body_bound()).expect("the answer is its page's");
        let read = RowsPage::<Reading>::read_ordered(body, &expect_of(&answer)).expect("rows a client reads");
        got.extend(read.into_rows().expect("its rows"));
        let cursor = answer.cursor();
        answers.push(answer);
        match cursor {
            Some(cursor) => position = cursor.position,
            None => break,
        }
    }
    Ok((got, answers))
}

/// A node's scan figures, its shards' summed
///
/// # Arguments
///
/// * `pool` - The node
fn figures(pool: &ShoalPool<PageDb>) -> ScanFigures {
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

/// A placement value's entries are handed out in order between its bounds, a page at a time, each page
/// reading on past the position the last left, with every covered field as the row holds it
#[tokio::test]
async fn an_ordered_page_hands_out_a_placement_values_entries_in_order() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_config(&temp_dir)).await?;
    let model = write(&client).await?;
    // sensor 2's days 20 to 150, seventeen entries a page, its deleted days left out and its updates kept
    let (entries, answers) = entries_of(&client, &bounds(2, Some(20..150), false), 17).await?;
    assert_eq!(entries, expected(&model, 2, 20..150));
    assert!(answers.len() >= 6, "{} pages", answers.len());
    for answer in &answers[..answers.len() - 1] {
        assert_eq!((answer.ended, answer.rows_out), (ScanEnded::Rows, 17));
    }
    assert_eq!(answers.last().map(|answer| answer.ended), Some(ScanEnded::Tablets));
    // and every day of each sensor, in one page or several
    for sensor in 0..6u64 {
        let (entries, _) = entries_of(&client, &bounds(sensor, None, false), 64).await?;
        assert_eq!(entries, expected(&model, sensor, 0..200), "sensor {sensor}");
    }
    // a range holding nothing is finished at once
    let (entries, answers) = entries_of(&client, &bounds(2, Some(3..4), false), 17).await?;
    assert!(entries.is_empty() && answers.len() == 1, "{entries:?}");
    // the node counts its ordered pages and what they handed out
    let figures = figures(&pool);
    assert!(figures.client.ordered_pages >= 8, "{:?}", figures.client);
    assert!(figures.client.entries_ordered >= entries.len() as u64 + 130, "{:?}", figures.client);
    pool.exit()?;
    Ok(())
}

/// A page of entries reads no partition, resident or archived: every answer says it read none and
/// handed out nothing from memory, before a restart and after one
#[tokio::test]
async fn a_covering_page_reads_no_partition() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = || utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf()).await?;
    let model = write(&client).await?;
    let (entries, answers) = entries_of(&client, &bounds(4, None, false), 50).await?;
    assert_eq!(entries, expected(&model, 4, 0..200));
    for answer in &answers {
        assert_eq!((answer.partitions_read, answer.from_memory), (0, 0), "{answer:?}");
    }
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // its rows archived by the next start's merge, its index read from its runs
    let (client, pool) = utils::start_with_conf::<PageDb>(conf()).await?;
    let (entries, answers) = entries_of(&client, &bounds(4, None, false), 50).await?;
    assert_eq!(entries, expected(&model, 4, 0..200));
    for answer in &answers {
        assert_eq!((answer.partitions_read, answer.from_memory), (0, 0), "{answer:?}");
    }
    pool.exit()?;
    Ok(())
}

/// A range of nothing but removals is held to its page's work: a page passing over a sensor's deleted days ends
/// at its work with where it got to, and the pages after it read on to the live days, every one once
/// ([Resolved #438](../../docs/src/appendix/resolved/ordered-page-steps-held-to-their-work.md))
#[tokio::test]
async fn a_page_passing_over_removals_is_held_to_its_work() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_config(&temp_dir)).await?;
    // sensor 9's 3,000 days, every one deleted but the last ten
    let mut model = Model::new();
    for day in 0..3_000u32 {
        let row = reading(9, day, i64::from(day));
        client.send_one(row.clone()).await?;
        model.insert((9, day), row);
    }
    for day in 0..2_990u32 {
        client.send_one(ReadingDelete::new(9, day)).await?;
        model.remove(&(9, day));
    }
    // a page of a few KiB of work passes over the removals a step at a time and ends at its work
    let spec = bounds(9, None, false);
    let tablet = spec.tablet().expect("a tablet");
    let (mut entries, mut position, mut pages, mut ended_at_work) = (Vec::new(), Vec::new(), 0, 0);
    loop {
        let mut page = ordered_page(&spec, TableId::of("Reading"), &position, 64);
        page.work = 4 << 10;
        let (answer, body) = client.ask_scan_page(&page).await?;
        answer.check_against(&page, page.body_bound()).expect("the answer is its page's");
        let read = OrderedPage::read(body, &expect_of(&answer), &spec.from(&position), &spec.upper)
            .expect("an ordered page a client reads");
        entries.extend(read.into_entries().expect("its entries"));
        pages += 1;
        if answer.ended == ScanEnded::Work {
            ended_at_work += 1;
        }
        match answer.cursor() {
            Some(cursor) => {
                assert!(cursor.position > position, "a page moved its range back or nowhere");
                position = cursor.position;
            }
            None => {
                assert!(answer.finished(&page).contains(tablet), "a page left no cursor and did not finish");
                break;
            }
        }
        assert!(pages < 1_000, "the pages never finished the range");
    }
    assert_eq!(entries, expected(&model, 9, 0..3_000));
    assert!(ended_at_work >= 2, "{pages} pages, {ended_at_work} ended at their work");
    pool.exit()?;
    Ok(())
}

/// A page of whole rows hands its range's rows out in the index's order, each read where it lies, before
/// a restart and after one
#[tokio::test]
async fn an_ordered_page_of_whole_rows_reads_them_in_order() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = || utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf()).await?;
    let model = write(&client).await?;
    let want = |sensor: u64, days: std::ops::Range<u32>| -> Vec<Reading> {
        model.range((sensor, days.start)..(sensor, days.end)).map(|(_, row)| row.clone()).collect()
    };
    let (rows, answers) = rows_of(&client, &bounds(2, Some(10..120), true), 13).await?;
    assert_eq!(rows, want(2, 10..120));
    assert!(answers.len() >= 6, "{} pages", answers.len());
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<PageDb>(conf()).await?;
    let (rows, _) = rows_of(&client, &bounds(5, None, true), 40).await?;
    assert_eq!(rows, want(5, 0..200));
    pool.exit()?;
    Ok(())
}

/// How many of a tablet's partitions are resident, by a driver's walk of it, which nothing paces
///
/// # Arguments
///
/// * `client` - The client
/// * `tablet` - The tablet
async fn resident_in(client: &Client, tablet: u16) -> u32 {
    let (mut resident, mut after) = (0, None);
    loop {
        let request = AdminRequest {
            op: Uuid::new_v4(),
            expected_version: 0,
            kind: AdminKind::Walk {
                table: "Reading".to_string(),
                tablet,
                low: None,
                high: None,
                after,
                limit: None,
                bytes: None,
                at_least: None,
                class: None,
                fields: None,
            },
        };
        let answer: WalkAnswer = match client.admin(&request).await.expect("an answer").outcome {
            Ok(AdminOutcome::Read(json)) => serde_json::from_value(json).expect("a walk's answer"),
            other => panic!("a walk of tablet {tablet} was refused: {other:?}"),
        };
        resident += answer.resident;
        // the cursor is the last key a page handed out
        match answer.next {
            Some(next) => after = Some(next),
            None => return resident,
        }
    }
}

/// An ordered page's reads of its index are paced by the device the index lies on, beside its table's maps,
/// never by the device its archives are on: a covering page over a node whose archives are on another device
/// takes its index's bytes from its maps' device's pace, and none from its archives'
/// ([Resolved #443](../../docs/src/appendix/resolved/ordered-index-paced-by-its-own-device.md))
#[tokio::test]
async fn an_ordered_pages_index_reads_are_paced_by_the_device_it_lies_on() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // the archives on a device of their own, the maps and the index on the test's
    let Some(archives) = utils::second_device_dir(&temp_dir) else {
        eprintln!("skipped: no directory on a second device beside {} (SHOAL_SECOND_DEVICE_DIR)", temp_dir.path().display());
        return Ok(());
    };
    let conf = || {
        let mut conf = utils::build_config(&temp_dir);
        conf.storage.default.filesystem.throughput_sensitive.path = archives.path().into();
        conf
    };
    let (client, pool) = utils::start_with_conf::<PageDb>(conf()).await?;
    let model = write(&client).await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // the rows archived by the next start's merge, the index read from its runs
    let (client, pool) = utils::start_with_conf::<PageDb>(conf()).await?;
    // the pages at Bulk, whose reads alone take their device's pace (F175)
    let _bulk = at_bulk();
    // each root's pace by the drive under it, as the node keys them (Resolved #549)
    let device = |path: &std::path::Path| utils::drive_of(path).expect("a root");
    let pace_of = |device: u64| pool.scan_paces().into_iter().find(|pace| pace.device() == device);
    let archived = pace_of(device(archives.path())).expect("the archives' device's pace");
    // what a device's pace gave Bulk reads, through its gate open or held to its floor shut (F175)
    let taken = |pace: &shoal::server::scans::TablePace| pace.idle_bytes() + pace.trickled_bytes();
    let before = taken(&archived);
    let (entries, answers) = entries_of(&client, &bounds(4, None, false), 50).await?;
    assert_eq!(entries, expected(&model, 4, 0..200));
    for answer in &answers {
        assert_eq!(answer.partitions_read, 0, "{answer:?}");
    }
    // nothing of the archives' device was taken for pages that read only the index
    assert_eq!(taken(&archived), before, "the archives' device paced the index's reads");
    // and the index's own device paced them, open or shut as the start's merges left its gate
    let maps = pace_of(device(temp_dir.path())).expect("a pace of the device the index lies on");
    assert!(taken(&maps) > 0, "the index's reads took nothing of its device");
    pool.exit()?;
    Ok(())
}

/// Write one sensor's days in bundles of a thousand, each day's value the day
///
/// # Arguments
///
/// * `client` - The client
/// * `sensor` - The sensor
/// * `days` - How many days, from day zero
async fn write_days(client: &Client, sensor: u64, days: u32) -> Result<(), TestError> {
    // a bundle at a time, every write answered
    let all: Vec<u32> = (0..days).collect();
    for chunk in all.chunks(1_000) {
        let mut bundle = client.query();
        for day in chunk {
            bundle = bundle.add(reading(sensor, *day, i64::from(*day)));
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write was refused");
        }
    }
    Ok(())
}

/// Wait until every shard's order index of the readings has committed its delta, which a start's replay fills
/// and its compactor commits on a task of its own after the node is ready
///
/// # Arguments
///
/// * `pool` - The node
async fn wait_index_committed(pool: &ShoalPool<PageDb>) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // each shard's index's figures, its delta's bytes among them
        let delta: u64 = pool
            .replication_verb(shoal::server::replication::ReplicationVerb::OrderStats { table: TableId::of("Reading") })
            .expect("the shards answered")
            .into_iter()
            .filter_map(|answer| answer.ok().and_then(|json| serde_json::from_value::<OrderStats>(json).ok()))
            .map(|stats| stats.delta_bytes)
            .sum();
        if delta == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "the index never committed its delta: {delta} bytes");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// An ordered page's reads of its index take a place among its device's scan reads and teach the device what a
/// byte costs, as every scan read does, so a read of entries alone on a device nothing else scans is held to its
/// share: a covering read of some 360 index pages, cold after a restart, counts its device busy, learns its cost and
/// then waits for its share ([item 449](../../docs/src/appendix/resolved/scan-cost-taught-by-device-bytes.md)).
/// It reads once the start's replay is committed to the index's runs: read before, its first pages came from the
/// delta in memory, fewer than a mebibyte of them reached the device, and no window was learned from (2026-11-23)
#[tokio::test]
async fn an_ordered_pages_index_reads_take_a_place_and_teach_their_device() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // sensor 9's 36,000 days, its index committed by the next start
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_config(&temp_dir)).await?;
    write_days(&client, 9, 36_000).await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // started again with a share of 10 ms of its device a second on a device its roots name a disk, which
    // holds a Bulk page to its share whatever else uses it, the index's pages read cold at Bulk (F175)
    let conf = utils::build_config(&temp_dir).levels(Levels::default().bulk(BulkLevel::default().device_time(Duration::from_millis(10))));
    let conf = utils::with_media(conf, Media::Rotational);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    let _bulk = at_bulk();
    // the index's pace by the drive under its root, as the node keys it (Resolved #549)
    let device = utils::drive_of(temp_dir.path()).expect("a root");
    let index_device = pool.scan_paces().into_iter().find(|pace| pace.device() == device).expect("the index's device's pace");
    assert_eq!((index_device.cost(), index_device.busy_time()), (0, Duration::ZERO), "something scanned the device first");
    // every entry in the index's runs on its device, none in its delta
    wait_index_committed(&pool).await;
    let (entries, answers) = entries_of(&client, &bounds(9, None, false), 256).await?;
    assert_eq!(entries.len(), 36_000);
    assert!(answers.iter().all(|answer| answer.partitions_read == 0), "a covering page read a partition");
    // its reads were counted on its device, taught it what a byte costs, and were then held to its share
    assert!(index_device.busy_time() > Duration::ZERO, "the index's reads counted no busy time on its device");
    assert!(index_device.cost() > 0, "the index's reads taught its device no cost");
    assert!(index_device.take_waits().0 > 0, "the index's reads were never held to their device's share");
    pool.exit()?;
    Ok(())
}

/// A read teaches its device the bytes the device read, never only its record's: ordered pages of 400 whole rows
/// of about a hundred bytes each, each partition a read of its own from archives on a device nothing else reads,
/// teach that device a cost, their reads' blocks a mebibyte and more where their records came to some 40 KB
/// ([item 449](../../docs/src/appendix/resolved/scan-cost-taught-by-device-bytes.md)). Each page hands out one row,
/// so each is a lone read: since O197 a page of several rows reads a step's records in one wave, its neighbours on
/// disk joined into runs, and these 400 came to a few dozen reads, far short of the mebibyte a cost is learned from
#[tokio::test]
async fn a_lone_small_records_read_teaches_its_device_the_block_it_read() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // the archives on a device of their own, which only the rows' reads read
    let Some(archives) = utils::second_device_dir(&temp_dir) else {
        eprintln!("skipped: no directory on a second device beside {} (SHOAL_SECOND_DEVICE_DIR)", temp_dir.path().display());
        return Ok(());
    };
    let conf = |evicting: bool| {
        let mut conf = utils::build_config(&temp_dir);
        conf.storage.default.filesystem.throughput_sensitive.path = archives.path().into();
        if evicting {
            conf.resources.memory = 1;
        }
        conf
    };
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(false)).await?;
    write_days(&client, 5, 400).await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // started again with every shard loop evicting what has been compacted, so every row is read from its archive
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(true)).await?;
    // at Bulk, whose reads alone teach their device a cost (F175)
    let _bulk = at_bulk();
    let spec = bounds(5, None, true);
    let tablet = spec.tablet().expect("a tablet");
    let deadline = Instant::now() + Duration::from_secs(30);
    while resident_in(&client, tablet).await > 0 {
        assert!(Instant::now() < deadline, "the rows never left memory");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // the archives' pace by the drive under their root, as the node keys it (Resolved #549)
    let device = utils::drive_of(archives.path()).expect("a root");
    let archived = pool.scan_paces().into_iter().find(|pace| pace.device() == device).expect("the archives' device's pace");
    assert_eq!(archived.cost(), 0, "something scanned the archives' device first");
    // a page a row, its one partition a lone read of its archive
    let (rows, answers) = rows_of(&client, &spec, 1).await?;
    assert_eq!(rows.len(), 400);
    let read: u64 = answers.iter().map(|answer| u64::from(answer.partitions_read)).sum();
    assert_eq!(read, 400, "every row was not read from its archive");
    // each read taught the block it read, so 400 of them filled a window of a mebibyte
    assert!(archived.cost() > 0, "400 reads of small records taught their device no cost");
    pool.exit()?;
    Ok(())
}

/// An ordered page of whole rows its device holds back ends short once it has waited a second for it, at the
/// last row it handed out, as every scan's page does, and the pages after it read on from there: its walks of
/// each partition, and its index's reads, wait for it together
/// ([Resolved #444](../../docs/src/appendix/resolved/ordered-page-ends-short-when-paced.md))
#[tokio::test]
async fn an_ordered_page_its_device_holds_back_ends_short() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // sensor 7's twenty-four days, each row some 8 KiB, written at the node's own pace
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_config(&temp_dir)).await?;
    let mut want = Vec::new();
    for day in 0..24u32 {
        let row = Reading {
            sensor: 7,
            day,
            value: i64::from(day),
            note: format!("{day:08x}").repeat(1_024),
        };
        client.send_one(row.clone()).await?;
        want.push(row);
    }
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // started again with a ceiling a Bulk page waits for, on a device its roots name a disk, which keeps its
    // ceiling whatever else uses it (F175), every shard loop evicting what has been compacted
    let bulk = BulkLevel::default().disk_ceiling(32 << 10).disk_trickle(32 << 10);
    let conf = utils::build_config(&temp_dir).levels(Levels::default().bulk(bulk));
    let mut conf = utils::with_media(conf, Media::Rotational);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    let _bulk = at_bulk();
    let spec = bounds(7, None, true);
    let tablet = spec.tablet().expect("a tablet");
    let deadline = Instant::now() + Duration::from_secs(30);
    while resident_in(&client, tablet).await > 0 {
        assert!(Instant::now() < deadline, "the rows never left memory");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // a page that may take every row and twenty seconds ends once it has waited a second, with some rows
    let mut page = ordered_page(&spec, TableId::of("Reading"), &[], 24);
    page.deadline_ms = 20_000;
    let started = Instant::now();
    let (answer, body) = client.ask_scan_page(&page).await?;
    let took = started.elapsed();
    answer.check_against(&page, page.body_bound()).expect("the answer is its page's");
    let rows = RowsPage::<Reading>::read_ordered(body, &expect_of(&answer)).expect("rows a client reads");
    let mut got = rows.into_rows().expect("its rows");
    assert!(!got.is_empty() && got.len() < want.len(), "{} rows in {took:?}: {answer:?}", got.len());
    assert_eq!(answer.ended, ScanEnded::Deadline, "{answer:?}");
    assert!(took < Duration::from_secs(4), "the page took {took:?} for {} rows", got.len());
    // and the pages after it read on from its position, every row once and in order
    let mut position = answer.cursor().expect("a cursor").position;
    loop {
        let page = ordered_page(&spec, TableId::of("Reading"), &position, 24);
        let (answer, body) = client.ask_scan_page(&page).await?;
        answer.check_against(&page, page.body_bound()).expect("the answer is its page's");
        got.extend(RowsPage::<Reading>::read_ordered(body, &expect_of(&answer)).expect("rows").into_rows().expect("its rows"));
        match answer.cursor() {
            Some(cursor) => position = cursor.position,
            None => break,
        }
    }
    assert_eq!(got, want);
    pool.exit()?;
    Ok(())
}

/// What a read of some pages' whole rows asked of the node's walks: the walks it made, and the resident keys
/// their captures looked at
///
/// # Arguments
///
/// * `before` - The node's scan figures before the read
/// * `after` - Its scan figures after it
fn walks_between(before: &ScanFigures, after: &ScanFigures) -> (u64, u64) {
    // a scan's walk is counted a page of its class when it is answered, and its capture a step of it
    let walks = after.scan.pages - before.scan.pages;
    let keys = after.scan.captures.all.keys - before.scan.captures.all.keys;
    (walks, keys)
}

/// Wait until none of a tablet's partitions is resident, which a node that evicts what it archived reaches soon
/// after its start
///
/// # Arguments
///
/// * `client` - The client
/// * `tablet` - The tablet
async fn wait_evicted(client: &Client, tablet: u16) {
    // a driver's walk of the tablet counts what is resident, until nothing is
    let deadline = Instant::now() + Duration::from_secs(30);
    while resident_in(client, tablet).await > 0 {
        assert!(Instant::now() < deadline, "the rows never left memory");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A page of whole rows walks a step of its index's partitions at once, never one an entry: a sensor's 200 days
/// in pages of 64 rows take a walk a step, and a walk more a page at most, each capture looking at its step's
/// keys alone, never at every resident key of the tablet, and hand their rows out in the index's order,
/// resident and after a restart that reads every row from its archive
/// ([O197](../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
#[tokio::test]
async fn an_ordered_page_of_whole_rows_walks_a_step_at_once() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = |evicting: bool| {
        let mut conf = utils::build_config(&temp_dir);
        if evicting {
            conf.resources.memory = 1;
        }
        conf
    };
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(false)).await?;
    let model = write(&client).await?;
    let want: Vec<Reading> = model.range((5, 0)..(5, 200)).map(|(_, row)| row.clone()).collect();
    let spec = bounds(5, None, true);
    // a step is 32 of the index's entries, and a page's rows may end one inside a step
    let most = |pages: usize| 200u64.div_ceil(32) + pages as u64;
    // resident: every row from memory
    let before = figures(&pool);
    let (rows, answers) = rows_of(&client, &spec, 64).await?;
    let (walks, keys) = walks_between(&before, &figures(&pool));
    assert_eq!(rows, want);
    assert!(walks <= most(answers.len()), "{walks} walks for 200 rows in {} pages", answers.len());
    assert!(keys <= 200, "the walks' captures looked at {keys} resident keys for 200 rows");
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // archived: started again with every shard loop evicting what has been compacted
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(true)).await?;
    wait_evicted(&client, spec.tablet().expect("a tablet")).await;
    let before = figures(&pool);
    let (rows, answers) = rows_of(&client, &spec, 64).await?;
    let (walks, keys) = walks_between(&before, &figures(&pool));
    assert_eq!(rows, want);
    let read: u64 = answers.iter().map(|answer| u64::from(answer.partitions_read)).sum();
    assert_eq!(read, 200, "every row was not read from its archive");
    assert!(walks <= most(answers.len()), "{walks} walks for 200 archived rows in {} pages", answers.len());
    assert!(keys <= 200, "the walks' captures looked at {keys} resident keys for 200 rows");
    pool.exit()?;
    Ok(())
}

/// Read a range's whole rows through ordered pages of some answer bytes each, every page holding at least one row
///
/// # Arguments
///
/// * `client` - The client
/// * `spec` - The range, with its row spec
/// * `answer_bytes` - The most bytes a page's answer holds
async fn rows_by_bytes(client: &Client, spec: &OrderedSpec, answer_bytes: u32) -> Result<Vec<Reading>, TestError> {
    let mut got = Vec::new();
    let mut position = Vec::new();
    loop {
        let mut page = ordered_page(spec, TableId::of("Reading"), &position, 1_000);
        page.answer_bytes = answer_bytes;
        let (answer, body) = client.ask_scan_page(&page).await?;
        answer.check_against(&page, page.body_bound()).expect("the answer is its page's");
        let rows = RowsPage::<Reading>::read_ordered(body, &expect_of(&answer)).expect("rows a client reads");
        let rows = rows.into_rows().expect("its rows");
        // a page always moves its range on by a row, one ending inside a step handing out what it covered; only
        // the page after one that ended at the range's last row finds nothing left and finishes the tablet
        assert!(
            !rows.is_empty() || answer.cursor().is_none(),
            "a page of {answer_bytes} bytes handed out no row: {answer:?}"
        );
        got.extend(rows);
        match answer.cursor() {
            Some(cursor) => {
                assert!(cursor.position > position, "a page moved its range back or nowhere");
                position = cursor.position;
            }
            None => return Ok(got),
        }
    }
}

/// A page of whole rows that ends inside a step of its index, its answer full before the step's partitions are
/// all handed out, ends at the last row it handed out, and the pages after it hand out every row once and in the
/// index's order, resident and archived (O197)
#[tokio::test]
async fn an_ordered_page_ending_inside_a_step_hands_out_each_row_once() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = |evicting: bool| {
        let mut conf = utils::build_config(&temp_dir);
        if evicting {
            conf.resources.memory = 1;
        }
        conf
    };
    // sensor 8's forty days, each row some 8 KiB, so a page of 20 KiB holds two
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(false)).await?;
    let mut want = Vec::new();
    for step in 0..40u32 {
        let day = (step * 17) % 40;
        let row = Reading {
            sensor: 8,
            day,
            value: i64::from(day),
            note: format!("{day:08x}").repeat(1_024),
        };
        client.send_one(row.clone()).await?;
        want.push(row);
    }
    want.sort_by_key(|row| row.day);
    let spec = bounds(8, None, true);
    assert_eq!(rows_by_bytes(&client, &spec, 20 << 10).await?, want);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // and archived, every row read from its archive
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(true)).await?;
    wait_evicted(&client, spec.tablet().expect("a tablet")).await;
    assert_eq!(rows_by_bytes(&client, &spec, 20 << 10).await?, want);
    assert_eq!(rows_by_bytes(&client, &spec, 60 << 10).await?, want);
    pool.exit()?;
    Ok(())
}

/// An ordered page is refused by name for its fingerprint, a table that declares no order or that this
/// schema does not have, two tablets, and bounds outside its tablet
#[tokio::test]
async fn an_ordered_page_that_cannot_be_served_is_refused_by_name() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_config(&temp_dir)).await?;
    write(&client).await?;
    let refusal = |result: Result<(ScanAnswer, AlignedVec), Errors>| match result {
        Err(Errors::Server { code, .. }) => code,
        other => panic!("an ordered page was answered: {:?}", other.map(|(answer, _)| answer)),
    };
    let spec = bounds(1, None, false);
    // the table's own fingerprint, which is not an ordered page's
    let mut page = ordered_page(&spec, TableId::of("Reading"), &[], 10);
    page.fingerprint = PageDbClient::table_fingerprint_of(TableId::of("Reading")).expect("a fingerprint");
    assert_eq!(refusal(client.ask_scan_page(&page).await), ErrorCode::WrongFingerprint);
    // a table that declares no order, and one the schema does not have
    let page = ordered_page(&spec, TableId::of("Plain"), &[], 10);
    assert_eq!(refusal(client.ask_scan_page(&page).await), ErrorCode::InvalidRequest);
    let page = ordered_page(&spec, TableId(0x5eed), &[], 10);
    assert_eq!(refusal(client.ask_scan_page(&page).await), ErrorCode::UnknownOperation);
    // two tablets, or bounds in a tablet the page does not read
    let mut page = ordered_page(&spec, TableId::of("Reading"), &[], 10);
    let tablet = spec.tablet().expect("a tablet");
    page.tablets = [tablet, (tablet + 1) % 4096].into_iter().collect::<TabletSet>();
    assert_eq!(refusal(client.ask_scan_page(&page).await), ErrorCode::InvalidRequest);
    let mut page = ordered_page(&spec, TableId::of("Reading"), &[], 10);
    page.tablets = [(tablet + 1) % 4096].into_iter().collect::<TabletSet>();
    assert_eq!(refusal(client.ask_scan_page(&page).await), ErrorCode::InvalidRequest);
    pool.exit()?;
    Ok(())
}

/// An ordered page needs the table's `scan` grant, which `read` never implies
#[tokio::test]
async fn an_ordered_page_needs_the_tables_scan_grant() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("reader", password)
        .user("scanner", password)
        .grant("reader", "Reading", Privileges::READ.union(Privileges::WRITE))
        .grant("scanner", "Reading", Privileges::SCAN);
    let mut pool = ShoalPool::<PageDb>::start(utils::build_config(&temp_dir).auth(auth))?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let reader = Shoal::<PageDbClient>::with_credentials(&addr, Credentials::scram("reader", password)).await?;
    let model = write(&reader).await?;
    let spec = bounds(3, None, false);
    match reader.ask_scan_page(&ordered_page(&spec, TableId::of("Reading"), &[], 500)).await {
        Err(Errors::Server { code, msg, .. }) => assert_eq!(code, ErrorCode::Unauthorized, "{msg}"),
        other => panic!("a reader's ordered page was answered: {:?}", other.map(|(answer, _)| answer)),
    }
    let scanner = Shoal::<PageDbClient>::with_credentials(&addr, Credentials::scram("scanner", password)).await?;
    let (entries, _) = entries_of(&scanner, &spec, 500).await?;
    assert_eq!(entries, expected(&model, 3, 0..200));
    drop(pool);
    Ok(())
}

/// Open a raw connection and shake hands, asking for some capabilities
///
/// # Arguments
///
/// * `addr` - The node
/// * `caps` - The capabilities to ask for
async fn raw(addr: &str, caps: u8) -> Result<(TcpStream, handshake::HelloAck), TestError> {
    let mut sock = TcpStream::connect(addr).await?;
    sock.set_nodelay(true)?;
    let hello = handshake::Hello {
        schema_fingerprint: PageDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: protocol::DEFAULT_MAX_FRAME_BYTES,
        mechanisms: AuthMechanisms::NONE,
        caps,
        max_body_log2: 30,
    };
    sock.write_all(&hello.frame(protocol::DEFAULT_MAX_FRAME_BYTES).expect("a hello frames"))
        .await?;
    let mut frame = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut frame).await?;
    let mut body = [0u8; handshake::HANDSHAKE_BODY_LEN];
    body.copy_from_slice(&frame[protocol::HEADER_LEN..]);
    let ack = handshake::HelloAck::decode(&body);
    assert!(ack.reason.is_accepted());
    Ok((sock, ack))
}

/// A node grants ordered pages beside scans to a client that asks, and ends a connection that sends one
/// it was not granted, as a node built before them ends a connection naming target kind 3
#[tokio::test]
async fn an_ordered_page_on_a_connection_not_granted_one_ends_it() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut pool = ShoalPool::<PageDb>::start(utils::build_config(&temp_dir))?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let client = Shoal::<PageDbClient>::new(&addr).await?;
    write(&client).await?;
    let scans = CLIENT_CAP_STREAMS | CLIENT_CAP_CANCEL | CLIENT_CAP_SCANS;
    // asked, it is granted beside scans; not asked, it is not
    let (_, ack) = raw(&addr, scans | CLIENT_CAP_ORDERED_SCANS).await?;
    assert_ne!(ack.caps & CLIENT_CAP_ORDERED_SCANS, 0, "ordered pages not granted beside scans");
    let (_, ack) = raw(&addr, CLIENT_CAP_STREAMS | CLIENT_CAP_ORDERED_SCANS).await?;
    assert_eq!(ack.caps & CLIENT_CAP_ORDERED_SCANS, 0, "ordered pages granted without scans");
    let (mut sock, ack) = raw(&addr, scans).await?;
    assert_eq!(ack.caps & CLIENT_CAP_ORDERED_SCANS, 0);
    let page = ordered_page(&bounds(1, None, false), TableId::of("Reading"), &[], 10);
    sock.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    let mut sink = vec![0u8; 4096];
    match tokio::time::timeout(Duration::from_secs(10), sock.read(&mut sink)).await {
        Ok(Ok(0) | Err(_)) => {}
        Ok(Ok(read)) => panic!("the connection answered {read} bytes"),
        Err(_) => panic!("the connection was never ended"),
    }
    assert_eq!(figures(&pool).client.ordered_pages, 0);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// An undeclared table's row is no declared one's: the schema's two tables say so
#[test]
fn only_the_readings_declare_an_order() {
    assert!(<Reading as ShoalUnsortedTable>::DECLARED_ORDER);
    assert!(!<Plain as ShoalUnsortedTable>::DECLARED_ORDER);
}

/// Ordered scans of whole rows at once over archives on a second device, each scan's outcome and time and the node's
/// scan figures (a diagnostic of M27's exit's mixed layout); `SENSORS`, `DAYS`, `SCANS` and `CEILING` move it
#[tokio::test]
#[ignore]
async fn ordered_scans_of_whole_rows_at_once() -> Result<(), TestError> {
    let knob = |name: &str, default: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default);
    let (sensors, days, scans) = (knob("SENSORS", 64), knob("DAYS", 100) as u32, knob("SCANS", 16));
    let ceiling = std::env::var("CEILING").ok().and_then(|v| v.parse::<u64>().ok());
    let temp_dir = utils::test_dir();
    let Some(archives) = utils::second_device_dir(&temp_dir) else {
        eprintln!("skipped: no second device");
        return Ok(());
    };
    let conf = |reading: bool| {
        let mut conf = utils::build_config(&temp_dir);
        conf.storage.default.filesystem.throughput_sensitive.path = archives.path().into();
        if reading {
            // a ceiling is a disk's alone since F175, so a run that names one names its roots a disk
            if let Some(ceiling) = ceiling {
                let bulk = BulkLevel::default().disk_ceiling(ceiling).disk_trickle(ceiling);
                conf = utils::with_media(conf.levels(Levels::default().bulk(bulk)), Media::Rotational);
            }
            conf.resources.memory = 1;
        }
        // on cores nothing else pins (item 472)
        utils::place_timing(&mut conf);
        conf
    };
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(false)).await?;
    utils::report_placement(pool.shard_cpus());
    // every sensor's days, day-major as the exit's layout loads them, a bundle of 1,024 at a time
    let started = Instant::now();
    let rows: Vec<(u64, u32)> = (0..days).flat_map(|day| (0..sensors).map(move |sensor| (sensor, day))).collect();
    for chunk in rows.chunks(1_024) {
        let mut bundle = client.query();
        for (sensor, day) in chunk {
            bundle = bundle.add(reading(*sensor, *day, i64::from(*day)));
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write was refused");
        }
    }
    eprintln!("loaded {} rows in {:?}", rows.len(), started.elapsed());
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(true)).await?;
    let client = std::sync::Arc::new(client);
    tokio::time::sleep(Duration::from_secs(5)).await;
    // some sensors read whole one at a time first, as the exit's check does, so the device's cost is learned
    let warmed = Instant::now();
    for at in 0..knob("WARM", 0) {
        let sensor = (at * 7_919 + 13) % sensors;
        let scan = ReadingScan::under(ReadingPlacement { sensor }).limit(u64::from(days));
        let mut stream = client.ordered_rows(scan.rows())?.start().await?;
        while let Some(row) = stream.next().await {
            row?;
        }
    }
    eprintln!("warmed in {:?}", warmed.elapsed());
    let before = figures(&pool);
    let started = Instant::now();
    let mut tasks = Vec::new();
    for at in 0..scans {
        let client = client.clone();
        let sensor = (at * 7_919 + 3) % sensors;
        tasks.push(tokio::spawn(async move {
            let began = Instant::now();
            let scan = ReadingScan::under(ReadingPlacement { sensor }).limit(u64::from(days));
            let mut stream = match client.ordered_rows(scan.rows()) {
                Ok(scan) => match scan.start().await {
                    Ok(stream) => stream,
                    Err(error) => return (sensor, 0, began.elapsed(), Some(format!("{error:?}"))),
                },
                Err(error) => return (sensor, 0, began.elapsed(), Some(format!("{error:?}"))),
            };
            let mut rows = 0;
            while let Some(row) = stream.next().await {
                if let Err(error) = row {
                    return (sensor, rows, began.elapsed(), Some(format!("{error:?}")));
                }
                rows += 1;
            }
            (sensor, rows, began.elapsed(), None)
        }));
    }
    for task in tasks {
        let (sensor, rows, took, error) = task.await.expect("a scan's task");
        eprintln!("sensor {sensor}: {rows} rows in {took:?} {}", error.unwrap_or_default());
    }
    let (after, scan) = (figures(&pool), |f: &ScanFigures| f.scan.clone());
    let (a, b) = (scan(&after), scan(&before));
    eprintln!(
        "all in {:?}; pages {} shed_full {} refused {} abandoned {} ended limit {} bytes {} short {} range {}; archived {} reads {} map reads {} cached {}",
        started.elapsed(), a.pages - b.pages, a.shed_full - b.shed_full, a.refused - b.refused, a.abandoned - b.abandoned,
        a.ended_limit - b.ended_limit, a.ended_bytes - b.ended_bytes, a.ended_short - b.ended_short,
        a.ended_range - b.ended_range, a.archived - b.archived, a.reads - b.reads, a.map_reads - b.map_reads,
        a.map_cached - b.map_cached,
    );
    pool.exit()?;
    Ok(())
}

/// One principal's scans more than its shard's places are each served in turn: six scans of whole rows at once
/// over a shard place each, their device held to a ceiling so every page ends short after a second's wait, all
/// read every row with a patience of eight seconds, none starved by the scans that keep their places by asking
/// again at once, since each scan gives a free place way to another of its principal's that waited longer
/// ([Resolved #446](../../docs/src/appendix/resolved/scans-served-in-turn.md))
#[tokio::test]
async fn scans_past_a_shards_places_are_served_in_turn() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // six sensors' forty days, each row some 8 KiB, written at the node's own pace
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_config(&temp_dir)).await?;
    let mut want: BTreeMap<u64, Vec<Reading>> = BTreeMap::new();
    for sensor in 20..26u64 {
        for day in 0..40u32 {
            let row = Reading {
                sensor,
                day,
                value: i64::from(day),
                note: format!("{sensor:04x}{day:04x}").repeat(1_024),
            };
            client.send_one(row.clone()).await?;
            want.entry(sensor).or_default().push(row);
        }
    }
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // started again with one scan place a shard and a ceiling every Bulk page waits for, on a device its
    // roots name a disk, which keeps its ceiling whatever else uses it (F175)
    let bulk = BulkLevel::default().disk_ceiling(64 << 10).disk_trickle(64 << 10);
    let conf = utils::build_config(&temp_dir).scans(Scans::default().pages_in_flight(1)).levels(Levels::default().bulk(bulk));
    let mut conf = utils::with_media(conf, Media::Rotational);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    for sensor in want.keys() {
        let tablet = bounds(*sensor, None, true).tablet().expect("a tablet");
        let deadline = Instant::now() + Duration::from_secs(30);
        while resident_in(&client, tablet).await > 0 {
            assert!(Instant::now() < deadline, "the rows never left memory");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let client = std::sync::Arc::new(client);
    let mut tasks = Vec::new();
    // the scans' own time, apart from writing the rows and waiting for them to leave memory (O198)
    let scans_began = Instant::now();
    for sensor in want.keys().copied() {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let began = Instant::now();
            let scan = ReadingScan::under(ReadingPlacement { sensor }).rows();
            let mut stream = client
                .ordered_rows(scan)?
                .latency(LatencyLevel::Bulk)
                .patience(Duration::from_secs(8))
                .start()
                .await?;
            let mut rows = Vec::new();
            while let Some(row) = stream.next().await {
                rows.push(row?);
            }
            Ok::<_, Errors>((sensor, rows, began.elapsed()))
        }));
    }
    for task in tasks {
        match task.await.expect("a scan's task") {
            Ok((sensor, rows, took)) => {
                assert_eq!(rows, want[&sensor], "sensor {sensor}'s rows, in {took:?}");
                eprintln!("sensor {sensor}: its scan in {took:?}");
            }
            Err(error) => panic!("a scan past its shard's places was starved: {error:?}"),
        }
    }
    eprintln!("every scan past its shard's places read in {:?}", scans_began.elapsed());
    pool.exit()?;
    Ok(())
}

/// The value at a share of a sorted list of times, the last for a share of one
///
/// # Arguments
///
/// * `sorted` - The times in microseconds, ascending
/// * `share` - The share, from 0 to 1
fn percentile(sorted: &[u64], share: f64) -> u64 {
    // nothing timed reads as zero
    if sorted.is_empty() {
        return 0;
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
    let at = ((sorted.len() - 1) as f64 * share).round() as usize;
    sorted[at.min(sorted.len() - 1)]
}

/// One arm of `what_scans_past_a_shards_places_read`: fresh ordered scans of one sensor each, some at once,
/// the sensors taken in turn, for some seconds; the pages answered, each page's time in microseconds, and
/// the pages that failed
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - Whether a scan reads whole rows rather than its index's entries
/// * `in_flight` - The scans at once
/// * `sensors` - The sensors, each a scan's whole range
/// * `days` - The days each sensor holds, which every scan reads
/// * `secs` - The arm's seconds
async fn places_arm(
    client: &Client,
    rows: bool,
    in_flight: usize,
    sensors: &[u64],
    days: u32,
    secs: u64,
) -> Result<(u64, Vec<u64>, u64, f64), TestError> {
    use futures::StreamExt;
    let started = Instant::now();
    let deadline = started + Duration::from_secs(secs);
    // the sensors in turn, round and round, no new scan asked past the arm's seconds
    let results = futures::stream::iter(sensors.iter().copied().cycle())
        .take_while(|_| futures::future::ready(Instant::now() <= deadline))
        .map(|sensor| async move {
            let asked = Instant::now();
            let scan = ReadingScan::under(ReadingPlacement { sensor });
            // one scan of the sensor's whole range, its entries or its whole rows, every one read
            let read = async {
                let mut read = 0u32;
                if rows {
                    let mut stream = client.ordered_rows(scan.rows())?.start().await?;
                    while let Some(row) = stream.next().await {
                        row?;
                        read += 1;
                    }
                } else {
                    let mut stream = client.ordered(scan).start().await?;
                    while let Some(entry) = stream.next().await {
                        entry?;
                        read += 1;
                    }
                }
                Ok::<u32, Errors>(read)
            };
            let outcome = read.await;
            (outcome, u64::try_from(asked.elapsed().as_micros()).unwrap_or(u64::MAX))
        })
        .buffer_unordered(in_flight)
        .collect::<Vec<_>>()
        .await;
    let elapsed = started.elapsed().as_secs_f64();
    // every page read whole, a failed one counted and the arm going on
    let (mut pages, mut times, mut failed) = (0u64, Vec::with_capacity(results.len()), 0u64);
    for (outcome, took) in results {
        match outcome {
            Ok(read) => {
                assert_eq!(read, days, "a scan read part of its sensor");
                pages += 1;
                times.push(took);
            }
            Err(error) => {
                eprintln!("a scan failed: {error:?}");
                failed += 1;
            }
        }
    }
    times.sort_unstable();
    Ok((pages, times, failed, elapsed))
}

/// What scans past a shard's scan places read: `SENSORS` sensors' `DAYS` days (64 and 100 unless set) on a node
/// of one shard at its default two places, each sensor's days read whole as a fresh ordered scan of one page,
/// `IN_FLIGHT` of them at once (`1,2,4,8,16` unless set) for `SECS` seconds an arm (10 unless set), their
/// index's entries and their whole rows, resident and after a restart that evicts every row, `ROUNDS` times (4
/// unless set), the arms' order turned by the round. Each arm's pages a second, its page p50 and p99 and the
/// shard's sheds, printed rather than judged, for O198's before and after: a scan past the places is shed, and
/// a place freed while one waits is held for it until it asks again
/// ([O198](../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)).
/// Since O220 it prints the place queue's figures too, the pages queued, those displaced at its door and their
/// microseconds waiting, for O220's before and after: a page past the queue waits out its client's shed wait
/// ([O220](../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)).
/// Its storage is under `SHOAL_ORDERED_DIR`, and its shard is placed by the physical cores
/// `SHOAL_ORDERED_EXCLUDE_CORES` keeps it off, which a taskset does not do:
/// `SHOAL_ORDERED_DIR=/optane/o198 SHOAL_ORDERED_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p
/// shoal --test ordered_pages -- --ignored --nocapture what_scans_past_a_shards_places_read`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what scans past a shard's places read, printed rather than judged"]
async fn what_scans_past_a_shards_places_read() -> Result<(), TestError> {
    let knob = |name: &str, default: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default);
    let (sensors, days) = (knob("SENSORS", 64), u32::try_from(knob("DAYS", 100)).unwrap_or(100));
    let (secs, rounds) = (knob("SECS", 10), knob("ROUNDS", 4));
    let in_flight: Vec<usize> = std::env::var("IN_FLIGHT")
        .ok()
        .map(|list| list.split(',').filter_map(|n| n.trim().parse().ok()).collect())
        .unwrap_or_else(|| vec![1, 2, 4, 8, 16]);
    // under the directory named, or cargo's own
    let temp_dir = match std::env::var("SHOAL_ORDERED_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // one shard, at its default two scan places, placed off the cores named; resident: room for every row;
    // archived: started again evicting what it archived
    let exclude: Vec<usize> = std::env::var("SHOAL_ORDERED_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    let conf = |evicting: bool| {
        let mut conf = utils::build_config(&temp_dir);
        conf.resources.cores = Some(1);
        conf.resources.exclude_cores.clone_from(&exclude);
        conf.resources.memory = if evicting { 1 } else { 2 << 30 };
        // the cores named, or else cores nothing else pins (item 472)
        utils::place_timing(&mut conf);
        conf
    };
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(false)).await?;
    utils::report_placement(pool.shard_cpus());
    // every sensor's days, a bundle of 1,024 rows at a time
    let named: Vec<u64> = (100..100 + sensors).collect();
    let rows: Vec<(u64, u32)> = named.iter().flat_map(|sensor| (0..days).map(move |day| (*sensor, day))).collect();
    for chunk in rows.chunks(1_024) {
        let mut bundle = client.query();
        for (sensor, day) in chunk {
            bundle = bundle.add(reading(*sensor, *day, i64::from(*day)));
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write was refused");
        }
    }
    println!(
        "| State | Way | In flight | Round | Seconds | Pages | Pages a second | Page p50 µs | Page p99 µs | Failed | Shed | Shed full | Shed turn | Shed share | Queued | Displaced | Queue µs |"
    );
    println!("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    let (mut client, mut pool) = (client, pool);
    for state in ["resident", "archived"] {
        if state == "archived" {
            pool.exit()?;
            drop(client);
            tokio::time::sleep(Duration::from_secs(1)).await;
            (client, pool) = utils::start_with_conf::<PageDb>(conf(true)).await?;
            for sensor in &named {
                wait_evicted(&client, bounds(*sensor, None, true).tablet().expect("a tablet")).await;
            }
        }
        for round in 0..rounds {
            for (way, whole) in [("covering", false), ("rows", true)] {
                // each arm's place turned by the round, so none always runs first
                for at in 0..in_flight.len() {
                    let width = in_flight[(at + usize::try_from(round).unwrap_or(0)) % in_flight.len()];
                    let before = figures(&pool);
                    let (pages, times, failed, elapsed) = places_arm(&client, whole, width, &named, days, secs).await?;
                    let after = figures(&pool);
                    #[allow(clippy::cast_precision_loss)]
                    let rate = pages as f64 / elapsed;
                    println!(
                        "| {state} | {way} | {width} | {round} | {elapsed:.3} | {pages} | {rate:.1} | {} | {} | {failed} | {} | {} | {} | {} | {} | {} | {} |",
                        percentile(&times, 0.5),
                        percentile(&times, 0.99),
                        after.client.shed - before.client.shed,
                        after.scan.shed_full - before.scan.shed_full,
                        after.client.shed_turn - before.client.shed_turn,
                        after.client.shed_share - before.client.shed_share,
                        // the place queue's: pages queued, displaced at its door, and their time waiting (O220)
                        after.client.queued - before.client.queued,
                        after.client.queue_displaced - before.client.queue_displaced,
                        after.client.queued_us - before.client.queued_us,
                    );
                    // a rest, so one arm's sheds never run into the next
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }
    pool.exit()?;
    Ok(())
}

/// What an ordered page of whole rows costs, resident and after a restart: one sensor's `DAYS` days (20,000
/// unless set) of rows of about a hundred bytes read whole through the client's ordered scan, `ROUNDS` times
/// each (4 unless set), each read's rows a second and the walks and archive reads it made a row, its storage
/// under `SHOAL_ORDERED_DIR` or cargo's own; printed rather than judged, for O197's before and after.
/// `SENSORS` (1 unless set) writes that many sensors' days day-major, so each archive a compaction job writes
/// holds a stretch of every sensor's, and `NOTE` pads each row by that many bytes: sixty-four sensors of 4 KiB
/// rows scatter the read sensor's records over archives past a disk's own cache, as M27's exit's layouts did
/// ([O197](../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)).
/// Its shards are placed by `utils::place_timing`, off every core another process pins and off the taskset's,
/// which places only the client ([item 472](../../docs/src/appendix/resolved/timings-placed-off-pinned-cores.md)):
/// `SHOAL_ORDERED_DIR=/optane/o197 taskset -c 12-14 cargo test --release -p shoal --test ordered_pages -- --ignored
/// --nocapture what_an_ordered_page_of_whole_rows_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a page of whole rows costs, printed rather than judged"]
async fn what_an_ordered_page_of_whole_rows_costs() -> Result<(), TestError> {
    let knob = |name: &str, default: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default);
    let (days, rounds) = (u32::try_from(knob("DAYS", 20_000)).unwrap_or(20_000), knob("ROUNDS", 4));
    let (sensors, note) = (knob("SENSORS", 1), usize::try_from(knob("NOTE", 0)).unwrap_or(0));
    // under the directory named, or cargo's own
    let temp_dir = match std::env::var("SHOAL_ORDERED_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // resident: room for every row; archived: started again evicting what it archived
    let conf = |evicting: bool| {
        let mut conf = utils::build_config(&temp_dir);
        conf.resources.memory = if evicting { 1 } else { 2 << 30 };
        // on cores nothing else pins (item 472)
        utils::place_timing(&mut conf);
        conf
    };
    let (client, pool) = utils::start_with_conf::<PageDb>(conf(false)).await?;
    utils::report_placement(pool.shard_cpus());
    // every sensor's days day-major, sensor 11 among them, a bundle of 1,024 rows at a time, each padded
    let rows: Vec<(u64, u32)> = (0..days).flat_map(|day| (0..sensors).map(move |at| (11 + at, day))).collect();
    for chunk in rows.chunks(1_024) {
        let mut bundle = client.query();
        for (sensor, day) in chunk {
            let mut row = reading(*sensor, *day, i64::from(*day));
            row.note.push_str(&"-".repeat(note));
            bundle = bundle.add(row);
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write was refused");
        }
    }
    let tablet = bounds(11, None, true).tablet().expect("a tablet");
    println!("| State | Round | Seconds | Rows a second | Walks a row | Archive reads a row | Pages |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: |");
    let (mut client, mut pool) = (client, pool);
    for state in ["resident", "archived"] {
        if state == "archived" {
            pool.exit()?;
            drop(client);
            tokio::time::sleep(Duration::from_secs(1)).await;
            (client, pool) = utils::start_with_conf::<PageDb>(conf(true)).await?;
            wait_evicted(&client, tablet).await;
        }
        for round in 0..rounds {
            // every row handed out and decoded, as a caller reading the sensor in order reads it
            let before = figures(&pool);
            let started = Instant::now();
            let scan = ReadingScan::under(ReadingPlacement { sensor: 11 });
            let mut stream = client.ordered_rows(scan.rows())?.start().await?;
            let mut rows = 0u64;
            while let Some(row) = stream.next().await {
                row?;
                rows += 1;
            }
            let took = started.elapsed();
            assert_eq!(rows, u64::from(days));
            let after = figures(&pool);
            let (walks, _) = walks_between(&before, &after);
            let reads = after.scan.reads - before.scan.reads;
            let pages = after.client.ordered_pages - before.client.ordered_pages;
            #[allow(clippy::cast_precision_loss)]
            let per_row = |count: u64| count as f64 / rows as f64;
            #[allow(clippy::cast_precision_loss)]
            let rate = rows as f64 / took.as_secs_f64();
            println!(
                "| {state} | {round} | {:.3} | {rate:.0} | {:.3} | {:.3} | {pages} |",
                took.as_secs_f64(),
                per_row(walks),
                per_row(reads)
            );
        }
    }
    pool.exit()?;
    Ok(())
}

/// An ordered page of whole rows reads its row spec once, at its admission, however many walks its index's
/// steps take: a sensor's 200 days in pages of 200 rows walk a step of 32 of its index's entries at a time
/// ([O176](../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
#[tokio::test]
async fn an_ordered_page_of_whole_rows_reads_its_row_spec_once() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_config(&temp_dir)).await?;
    let model = write(&client).await?;
    let want: Vec<Reading> = model.range((5, 0)..(5, 200)).map(|(_, row)| row.clone()).collect();
    let spec = bounds(5, None, true);
    let before = figures(&pool);
    let (rows, answers) = rows_of(&client, &spec, 200).await?;
    let after = figures(&pool);
    let (walks, _) = walks_between(&before, &after);
    assert_eq!(rows, want);
    // every page over many walks, and each read its row spec once
    let pages = answers.len() as u64;
    let specs = after.specs_read - before.specs_read;
    assert!(walks > pages, "{walks} walks in {pages} pages, too few for a spec read a walk to show");
    assert_eq!(specs, pages, "{pages} pages of whole rows over {walks} walks read their row spec {specs} times");
    pool.exit()?;
    Ok(())
}
