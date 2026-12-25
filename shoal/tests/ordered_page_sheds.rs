//! An ordered page of whole rows whose chunk the scan budget sheds inside a step of its index
//! ([O197](../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
//!
//! Its own binary, since the shed it arms (`faults::shed_row_chunk`) is process wide and every ordered page of
//! whole rows draws its chunks through it.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::faults;
use shoal::shared::identity::TableId;
use shoal::shared::ordered::{ordered_fingerprint, OrderedSpec};
use shoal::shared::placement::tablet_range;
use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest, WalkAnswer};
use shoal::shared::protocol::scan::{
    PageExpect, PageKeys, RowsPage, ScanAnswer, ScanBody, ScanCursor, ScanEnded, ScanPage, ScanTarget, SCAN_MAX_ANSWER_BYTES,
};
use shoal::shared::traits::{QuerySupport, RkyvSupport};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalUnsortedTable};
use std::time::{Duration, Instant};
use uuid::Uuid;

mod utils;

use utils::TestError;

/// One sensor's reading a day, in day order under its sensor
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ShedDb", spread = 1)]
pub struct Reading {
    /// The sensor, which places its partition
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions
    #[shoal(partition, order)]
    pub day: u32,
    /// A note no entry covers, which makes a row large
    #[shoal(update)]
    pub note: String,
}

/// The schema every row here belongs to
#[db]
pub struct ShedDb {
    /// The readings, which declare an order
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
}

/// A client of the schema
type Client = Shoal<ShedDbClient>;

/// Stops a test's shed of a chunk of rows however the test ends
struct Unshed;

impl Drop for Unshed {
    /// Stop shedding
    fn drop(&mut self) {
        faults::shed_row_chunk(None);
    }
}

/// The bounds of a sensor's every day, with the scan's row spec for whole rows
///
/// # Arguments
///
/// * `sensor` - The sensor
fn bounds(sensor: u64) -> OrderedSpec {
    // the sensor's one tablet, and its range of the index
    let scan = ReadingScan::under(ReadingPlacement { sensor });
    let tablet = scan.tablets()[0];
    let (lower, upper) = scan.bounds(tablet);
    OrderedSpec {
        lower,
        upper,
        rows: Some(RkyvSupport::serialize(&ReadingScan::new().spec()).expect("a spec archives").to_vec()),
    }
}

/// An ordered page of whole rows, at a position or its lower bound
///
/// # Arguments
///
/// * `spec` - The page's bounds
/// * `position` - Where the page before it left the range, empty for none
/// * `rows` - The most rows it hands out
fn ordered_page(spec: &OrderedSpec, position: &[u8], rows: u32) -> ScanPage {
    // the one tablet its bounds are in, and the ordered page's own fingerprint
    let tablet = spec.tablet().expect("its bounds are in a tablet");
    let table = TableId::of("Reading");
    let fingerprint = ShedDbClient::table_fingerprint_of(table).map(ordered_fingerprint).unwrap_or(0);
    ScanPage {
        page: Uuid::now_v7(),
        scan: Uuid::now_v7(),
        target: table.0,
        fingerprint,
        layout: 0,
        kind: ScanTarget::Ordered,
        level: None,
        latency: None,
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

/// Ask one ordered page and read its rows, held to its page
///
/// # Arguments
///
/// * `client` - The client
/// * `spec` - The range, with its row spec
/// * `position` - Where the page before it left the range
async fn page_of(client: &Client, spec: &OrderedSpec, position: &[u8]) -> Result<(Vec<Reading>, ScanAnswer), TestError> {
    // a page of up to a step's rows, each some 8 KiB, so its rows are several chunks
    let page = ordered_page(spec, position, 32);
    let (answer, body) = client.ask_scan_page(&page).await?;
    answer.check_against(&page, page.body_bound()).expect("the answer is its page's");
    let rows = RowsPage::<Reading>::read_ordered(body, &expect_of(&answer)).expect("rows a client reads");
    Ok((rows.into_rows().expect("its rows"), answer))
}

/// How many of a tablet's partitions are resident, by a driver's walk of it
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

/// Read a sensor's rows with the second chunk of the first page's rows shed, then the rest unshed, and say
/// what the shed page handed out and every row read
///
/// # Arguments
///
/// * `client` - The client
/// * `spec` - The sensor's range, with its row spec
async fn read_shed(client: &Client, spec: &OrderedSpec) -> Result<(usize, ScanEnded, Vec<Reading>), TestError> {
    // the first page's second chunk is shed, as a budget with no room within its wait would shed it
    let unshed = Unshed;
    faults::shed_row_chunk(Some(1));
    let (mut got, answer) = page_of(client, spec, &[]).await?;
    drop(unshed);
    let (shed, ended) = (got.len(), answer.ended);
    // and the pages after it read on from where it ended
    let mut position = answer.cursor().expect("the shed page left a cursor").position;
    loop {
        let (rows, answer) = page_of(client, spec, &position).await?;
        got.extend(rows);
        match answer.cursor() {
            Some(cursor) => {
                assert!(cursor.position > position, "a page moved its range back or nowhere");
                position = cursor.position;
            }
            None => return Ok((shed, ended, got)),
        }
    }
}

/// A page of whole rows whose chunk the scan budget sheds inside a step ends at the last partition its body holds
/// whole, by its budget, its position that partition's entry: the pages after it hand out every row once and in
/// the index's order, none of the rows the shed page handed out again, resident and archived (O197)
#[tokio::test]
async fn an_ordered_page_shed_inside_a_step_ends_at_its_last_whole_row() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = |evicting: bool| {
        let mut conf = utils::build_config(&temp_dir);
        if evicting {
            conf.resources.memory = 1;
        }
        conf
    };
    // sensor 3's sixty days, each row some 8 KiB, so a step's rows are several chunks of 64 KiB
    let (client, pool) = utils::start_with_conf::<ShedDb>(conf(false)).await?;
    let mut want = Vec::new();
    for step in 0..60u32 {
        let day = (step * 7) % 60;
        let row = Reading {
            sensor: 3,
            day,
            note: format!("{day:08x}").repeat(1_024),
        };
        client.send_one(row.clone()).await?;
        want.push(row);
    }
    want.sort_by_key(|row| row.day);
    let spec = bounds(3);
    let (shed, ended, got) = read_shed(&client, &spec).await?;
    assert!(shed > 0 && shed < 32, "the shed page handed out {shed} rows");
    assert_eq!(ended, ScanEnded::Budget);
    assert_eq!(got, want);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // and archived, every row read from its archive
    let (client, pool) = utils::start_with_conf::<ShedDb>(conf(true)).await?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while resident_in(&client, spec.tablet().expect("a tablet")).await > 0 {
        assert!(Instant::now() < deadline, "the rows never left memory");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (shed, ended, got) = read_shed(&client, &spec).await?;
    assert!(shed > 0 && shed < 32, "the shed page handed out {shed} rows");
    assert_eq!(ended, ScanEnded::Budget);
    assert_eq!(got, want);
    pool.exit()?;
    Ok(())
}
