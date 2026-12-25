//! Integration tests for scans that ask whether a field has a value (F180)
//!
//! A scan asks it of any optional field, in rows, in an aggregate and by group, and each row is held to it on its
//! shard ([F180](../../docs/src/features/null-tests.md)). These drive a standalone node through the client, typed and
//! in SHQL, over resident rows and over archived ones, and hold every answer to the test's own arithmetic over the
//! rows it wrote.

use std::collections::BTreeMap;

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::aggregates::{Aggregates, Number};
use shoal::client::{Errors, Shoal};
use shoal::groups::{GroupKey, Grouped};
use shoal::shared::protocol::scan::TokenError;
use shoal::shared::traits::QuerySupport;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal_derive::{db, ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};

mod utils;

use utils::TestError;

/// A country, which is optional though its name does not say so
pub type Country = Option<String>;

/// A visit, with an optional field of no role, one that is a filter and one an aggregate names
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "NullDb")]
pub struct Visit {
    /// The partition key, one a row
    #[shoal(partition)]
    pub id: u64,
    /// Where it came from, when that is known
    pub country: Country,
    /// Which release it met
    #[shoal(filter)]
    pub release: i32,
    /// What sent it, if anything did
    #[shoal(filter)]
    pub referrer: Option<String>,
    /// How long it took, when it ended
    #[shoal(aggregate)]
    pub took: Option<f64>,
}

/// A visit's id alone, which has none of the fields a scan of it tests
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Visit")]
pub struct VisitId {
    /// The visit
    #[shoal(partition)]
    pub id: u64,
}

/// An event of a host, many to a partition, some with a note
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "NullDb")]
pub struct Event {
    /// The host, which a partition is
    #[shoal(partition)]
    pub host: u64,
    /// When it was, which its partition is sorted by
    #[shoal(sort)]
    pub at: u64,
    /// What was said of it, if anything
    pub note: Option<String>,
}

/// A schema of an unsorted table and a sorted one
#[db]
pub struct NullDb {
    /// The visits
    #[shoal(projections(VisitId))]
    pub visits: PersistentUnsortedTable<Visit, FileSystem>,
    /// The events
    pub events: PersistentSortedTable<Event, FileSystem>,
}

/// How many visits the tests write
const VISITS: u64 = 2000;

/// A visit, its fields a function of its id, each optional one empty in a pattern of its own
///
/// # Arguments
///
/// * `id` - The visit
fn visit(id: u64) -> Visit {
    Visit {
        id,
        country: (id % 3 != 0).then(|| ["is", "no", "fo"][id as usize % 7 % 3].to_owned()),
        release: (id % 5) as i32,
        referrer: (id % 4 != 0).then(|| format!("site {}", id % 6)),
        // whole numbers, whose sums a float holds exactly in any order
        took: (id % 5 != 1).then(|| (id % 100) as f64),
    }
}

/// An event of a host, every third with a note
///
/// # Arguments
///
/// * `host` - The host
/// * `at` - When it was
fn event(host: u64, at: u64) -> Event {
    Event { host, at, note: (at % 3 == 0).then(|| format!("event {at} of host {host}")) }
}

/// Write rows through the client, a bundle at a time
///
/// # Arguments
///
/// * `$client` - The client
/// * `$rows` - The rows
macro_rules! insert {
    ($client:expr, $rows:expr) => {
        for chunk in $rows.chunks(500) {
            let mut bundle = $client.query();
            for row in chunk {
                bundle = bundle.add(row.clone());
            }
            let mut answers = $client.send(bundle).await?;
            while let Some(answer) = answers.next().await? {
                assert!(answer.error().is_none(), "a write failed");
            }
        }
    };
}

/// A scan as it is asked in SHQL, typed, and as the test says which rows it keeps
type Case = (&'static str, fn(VisitScan) -> VisitScan, fn(&Visit) -> bool);

/// Every kind of null test: of a field of each role, both ways, together, and beside a filter of values
const CASES: [Case; 7] = [
    ("country IS NULL", |scan| scan.is_null(VisitGroup::Country), |visit| visit.country.is_none()),
    ("country IS NOT NULL", |scan| scan.is_not_null(VisitGroup::Country), |visit| visit.country.is_some()),
    ("referrer IS NULL", |scan| scan.is_null(VisitGroup::Referrer), |visit| visit.referrer.is_none()),
    ("took IS NOT NULL", |scan| scan.is_not_null(VisitGroup::Took), |visit| visit.took.is_some()),
    (
        "country IS NOT NULL AND took IS NOT NULL",
        |scan| scan.is_not_null(VisitGroup::Country).is_not_null(VisitGroup::Took),
        |visit| visit.country.is_some() && visit.took.is_some(),
    ),
    (
        "country IS NULL AND took IS NULL",
        |scan| scan.is_null(VisitGroup::Country).is_null(VisitGroup::Took),
        |visit| visit.country.is_none() && visit.took.is_none(),
    ),
    (
        "release IN (0, 3) AND country IS NOT NULL AND referrer IS NULL",
        |scan| {
            scan.filters(VisitFilter { release: Some(vec![0, 3]), ..Default::default() })
                .is_not_null(VisitGroup::Country)
                .is_null(VisitGroup::Referrer)
        },
        |visit| [0, 3].contains(&visit.release) && visit.country.is_some() && visit.referrer.is_none(),
    ),
];

/// Hold every case's rows, projection, count, sum and groups, typed and in SHQL, to the test's own over the same visits
///
/// # Arguments
///
/// * `client` - The client
/// * `visits` - Every visit written
async fn assert_cases(client: &Shoal<NullDbClient>, visits: &[Visit]) -> Result<(), TestError> {
    for (said, asks, keeps) in CASES {
        let kept: Vec<Visit> = visits.iter().filter(|visit| keeps(visit)).cloned().collect();
        // a test that keeps all or nothing would show nothing
        assert!(!kept.is_empty() && kept.len() < visits.len(), "{said}");
        // each row once, whole
        let mut rows: Vec<Visit> = Vec::new();
        let mut scan = client.scan(asks(VisitScan::new())).start().await?;
        while let Some(row) = scan.next().await {
            rows.push(row?);
        }
        rows.sort_by_key(|row| row.id);
        assert_eq!(rows, kept, "{said}");
        // and as a projection that has none of the fields it was held to
        let mut ids: Vec<u64> = Vec::new();
        let mut scan = client.scan(asks(VisitScan::new()).projection::<VisitId>()).start().await?;
        while let Some(row) = scan.next().await {
            ids.push(row?.id);
        }
        ids.sort_unstable();
        assert_eq!(ids, kept.iter().map(|visit| visit.id).collect::<Vec<_>>(), "{said}");
        // counted alone, which a scan of every row answers with no row read, and with a sum
        let count = client.aggregate(asks(VisitScan::new()), Aggregates::new()).start().await?.total().await?;
        assert_eq!(count.rows, kept.len() as u64, "{said}");
        let terms = Aggregates::new().sum(VisitAggregate::Took);
        let total = client.aggregate(asks(VisitScan::new()), terms).start().await?.total().await?;
        let took: Vec<f64> = kept.iter().filter_map(|visit| visit.took).collect();
        assert_eq!(total.rows, kept.len() as u64, "{said}");
        let sum = (!took.is_empty()).then(|| Number::Float(took.iter().sum()));
        assert_eq!(total.sum(VisitAggregate::Took), sum, "{said}");
        // by group, one of a row's own values the key
        let by_release = Grouped::<VisitAggregate, VisitGroup>::new().by(VisitGroup::Release);
        let groups = client.aggregate_groups(asks(VisitScan::new()), by_release).start().await?.total().await?;
        let mut expected: BTreeMap<GroupKey, u64> = BTreeMap::new();
        for visit in &kept {
            *expected.entry(GroupKey::Int(visit.release.into())).or_default() += 1;
        }
        let found: BTreeMap<GroupKey, u64> = groups.iter().map(|(key, group)| (key.clone(), group.rows)).collect();
        assert_eq!(found, expected, "{said}");
        // and the statement asks the same scan
        let parsed = |query: &str| NullDbClient::parse_scan(query).map_err(Errors::from);
        assert_eq!(Ok(parsed(&format!("SCAN Visit WHERE {said}"))?.spec), asks(VisitScan::new()).spec_bytes(), "{said}");
        let count = parsed(&format!("SCAN COUNT(*) FROM Visit WHERE {said}"))?;
        assert_eq!(client.aggregate_shql(count).start().await?.total().await?.rows, kept.len() as u64, "{said}");
        let mut scan = client.scan_shql(parsed(&format!("SCAN Visit WHERE {said}"))?).start().await?;
        let mut drawn = 0;
        while let Some(row) = scan.next().await {
            row?;
            drawn += 1;
        }
        assert_eq!(drawn, kept.len(), "{said}");
    }
    Ok(())
}

/// A scan under `IS NOT NULL` keeps exactly the rows with a value and one under `IS NULL` those without, in rows, as a
/// projection, counted, summed and by group, of resident rows and of archived ones after a restart
#[tokio::test]
async fn a_null_test_keeps_exactly_its_rows() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<NullDb>(conf.clone()).await?;
    let visits: Vec<Visit> = (0..VISITS).map(visit).collect();
    insert!(client, visits);
    assert_cases(&client, &visits).await?;
    pool.exit()?;
    drop(client);
    // archived, after a restart that compacted every log and holds no row it does not read
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<NullDb>(conf).await?;
    assert_cases(&client, &visits).await?;
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sorted table's rows are held to a null test each by itself, however many are in their partition, resident and
/// archived
#[tokio::test]
async fn a_sorted_partitions_rows_are_each_tested() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<NullDb>(conf.clone()).await?;
    let events: Vec<Event> = (0..20).flat_map(|host| (0..50).map(move |at| event(host, at))).collect();
    insert!(client, events);
    pool.exit()?;
    drop(client);
    // read back once from its log and once from its archives
    for memory in [conf.resources.memory, 1] {
        conf.resources.memory = memory;
        let (client, pool) = utils::start_with_conf::<NullDb>(conf.clone()).await?;
        for (noted, scan) in [
            (true, EventScan::new().is_not_null(EventGroup::Note)),
            (false, EventScan::new().is_null(EventGroup::Note)),
        ] {
            let kept: Vec<Event> = events.iter().filter(|event| event.note.is_some() == noted).cloned().collect();
            let count = client.aggregate(scan.clone(), Aggregates::new()).start().await?.total().await?;
            assert_eq!(count.rows, kept.len() as u64);
            let mut rows: Vec<Event> = Vec::new();
            let mut scan = client.scan(scan).start().await?;
            while let Some(row) = scan.next().await {
                rows.push(row?);
            }
            rows.sort_by_key(|row| (row.host, row.at));
            assert_eq!(rows, kept);
        }
        pool.exit()?;
        drop(client);
    }
    Ok(())
}

/// A scan with a null test goes on from its token to the rows it had left, and its token is of no scan with another
/// test or none
#[tokio::test]
async fn a_null_test_is_part_of_its_scans_token() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<NullDb>(&temp_dir).await?;
    let visits: Vec<Visit> = (0..VISITS).map(visit).collect();
    insert!(client, visits);
    let terms = || Aggregates::new().sum(VisitAggregate::Took);
    let asked = || VisitScan::new().is_not_null(VisitGroup::Country);
    let mut scan = client.aggregate(asked(), terms()).page(0, 0, 32 << 10).start().await?;
    let mut rows = scan.next().await.expect("a page")?.rows;
    let kept = visits.iter().filter(|visit| visit.country.is_some()).count() as u64;
    assert!(rows < kept, "the first page read the whole table");
    let token = scan.checkpoint();
    drop(scan);
    // the same test goes on
    rows += client.resume_aggregate(&token, asked(), terms())?.start().await?.total().await?.rows;
    assert_eq!(rows, kept);
    // and no other does
    for other in [VisitScan::new(), VisitScan::new().is_null(VisitGroup::Country), asked().is_null(VisitGroup::Took)] {
        let refused = client.resume_aggregate(&token, other, terms());
        assert!(matches!(refused, Err(Errors::ScanToken(TokenError::WrongSpec))), "{:?}", refused.err());
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// What a null test cannot be asked of is refused by name where it is asked: a field that always has a value, one there
/// is none of, a `SELECT` of rows or of totals, and a scan answered in partitions
#[tokio::test]
async fn what_cannot_be_tested_is_refused_by_name() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<NullDb>(&temp_dir).await?;
    // typed, at the scan's start
    let scan = || VisitScan::new().is_not_null(VisitGroup::Release);
    let says = |refused: Option<Errors>| {
        assert!(matches!(&refused, Some(Errors::Config(why)) if why.contains("'release' always has a value")), "{refused:?}");
    };
    says(client.scan(scan()).start().await.err());
    says(client.aggregate(scan(), Aggregates::new()).start().await.err());
    says(client.aggregate_groups(scan(), Grouped::new().by(VisitGroup::Country)).start().await.err());
    // in the table's partitions as they lie, whose rows are held to nothing
    let refused = client.scan(VisitScan::new().is_null(VisitGroup::Country).partitions()).start().await.err();
    assert!(refused.is_some(), "a scan with a null test was answered in partitions");
    // in a statement
    for (query, says) in [
        ("SCAN Visit WHERE id IS NOT NULL", "'id' always has a value"),
        ("SCAN COUNT(*) FROM Visit WHERE release IS NULL", "'release' always has a value"),
        ("SCAN Visit WHERE nothing IS NULL", "no field 'nothing'"),
        // a value is still compared of a filter field alone
        ("SCAN Visit WHERE country = 'is'", "'country'"),
    ] {
        let refused = NullDbClient::parse_scan(query).err().expect("it is refused").to_string();
        assert!(refused.contains(says), "{query} said {refused}");
    }
    let only = "'country' is tested for a value, which only a SCAN's WHERE does";
    let refused = NullDbClient::parse("SELECT * FROM Visit WHERE id = 1 AND country IS NULL").err().expect("it is refused");
    assert_eq!((refused.message.as_str(), refused.fix), (only, None));
    let query = "SELECT COUNT(*) FROM Visit WHERE country IS NULL";
    let refused = NullDbClient::parse_total(query).err().expect("it is refused");
    assert_eq!(refused.message, only);
    // one that names no key may be meant as the scan it would be
    let fixed = refused.fix.and_then(|fix| fix.apply(query));
    assert_eq!(fixed.as_deref(), Some("SCAN COUNT(*) FROM Visit WHERE country IS NULL"));
    // and a sort key's is refused as any field's is
    let refused = NullDbClient::parse("SELECT * FROM Event WHERE host = 1 AND at IS NOT NULL").err().expect("it is refused");
    assert!(refused.message.contains("only a SCAN's WHERE does"), "{}", refused.message);
    pool.exit()?;
    drop(client);
    Ok(())
}
