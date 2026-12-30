//! Integration tests for counts by group, distinct counts and a field's count (F191)
//!
//! A client asks an aggregate by group: each page folds its rows by a field's value on its shard and answers the
//! groups it met, which the client folds by value
//! ([F191](../../docs/src/features/grouped-aggregates.md)). These drive a standalone node through the client, typed
//! and in SHQL, and hold every group to the test's own arithmetic over the rows it wrote.

use std::collections::{BTreeMap, HashMap, HashSet};

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::{Errors, Shoal};
use shoal::groups::{GroupKey, GroupKeyRef, Grouped, Groups, SKETCH_ERROR};
use shoal::shared::protocol::scan::TokenError;
use shoal::shared::time::{NaiveDate, NaiveDateParts};
use shoal::shared::traits::QuerySupport;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use uuid::Uuid;

mod utils;

use utils::TestError;

/// A country, which is a key though its name is not a string's
pub type Country = Option<String>;

/// A visit, with a field of every kind a scan groups by and one it cannot
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "GroupDb")]
pub struct Visit {
    /// The partition key, one a row
    #[shoal(partition)]
    pub id: u64,
    /// Where it came from, when that is known
    pub country: Country,
    /// Which release it met, which a scan can filter on
    #[shoal(filter)]
    pub release: i32,
    /// How long it took, when it ended
    #[shoal(aggregate)]
    pub took: Option<f64>,
    /// Whether it was signed in
    pub signed: bool,
    /// Its session
    pub session: Uuid,
    /// The day it was made on
    pub day: NaiveDate,
    /// What it was tagged as, which is no key
    pub tags: Vec<String>,
}

impl DeepSizeOf for Visit {
    /// What the row holds past itself, its session's bytes its own, since a UUID says nothing of its size
    ///
    /// # Arguments
    ///
    /// * `context` - What has been counted
    fn deep_size_of_children(&self, context: &mut deepsize2::Context) -> usize {
        self.country.deep_size_of_children(context) + self.tags.deep_size_of_children(context)
    }
}

/// An event of a host, many to a partition
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "GroupDb")]
pub struct Event {
    /// The host, which a partition is
    #[shoal(partition)]
    pub host: u64,
    /// When it was, which its partition is sorted by
    #[shoal(sort)]
    pub at: u64,
    /// What it is, a value of its own a row, longer than is held inline
    pub name: String,
    /// Its kind, one of a few
    pub kind: String,
}

/// A schema of an unsorted table and a sorted one
#[db]
pub struct GroupDb {
    /// The visits
    pub visits: PersistentUnsortedTable<Visit, FileSystem>,
    /// The events
    pub events: PersistentSortedTable<Event, FileSystem>,
}

/// A visit, its fields a function of its id
///
/// # Arguments
///
/// * `id` - The visit
fn visit(id: u64) -> Visit {
    Visit {
        id,
        // four countries of sizes that differ, and every ninth visit from none
        country: (id % 9 != 0).then(|| ["is", "is", "is", "no", "no", "se", "fo"][id as usize % 7].to_owned()),
        release: (id % 5) as i32 - 2,
        // whole numbers, whose sums a float holds exactly in any order, and every fourth with none
        took: (id % 4 != 0).then(|| (id % 100) as f64 - 50.0),
        signed: id % 3 == 0,
        session: Uuid::from_u128(u128::from(id / 2)),
        day: NaiveDate::from_parts(NaiveDateParts { days: 740_000 + (id % 11) as i32 }).expect("a day"),
        tags: vec!["t".repeat(100)],
    }
}

/// An event of a host
///
/// # Arguments
///
/// * `host` - The host
/// * `at` - When it was
fn event(host: u64, at: u64) -> Event {
    Event {
        host,
        at,
        name: format!("event {at:010} of host {host}"),
        kind: format!("kind {}", at % 4),
    }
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

/// A country as a group's key
///
/// # Arguments
///
/// * `country` - The country, if it is known
fn country_key(country: Option<&str>) -> GroupKey {
    country.map_or(GroupKey::Null, |country| GroupKey::Text(country.to_owned()))
}

/// How many of some rows have each value of a field
///
/// # Arguments
///
/// * `keys` - Each row's value
fn counted(keys: impl Iterator<Item = GroupKey>) -> BTreeMap<GroupKey, u64> {
    let mut counts = BTreeMap::new();
    for key in keys {
        *counts.entry(key).or_default() += 1;
    }
    counts
}

/// Each group's rows
///
/// # Arguments
///
/// * `groups` - The groups
fn rows_by_key(groups: &Groups) -> BTreeMap<GroupKey, u64> {
    groups.iter().map(|(key, group)| (key.clone(), group.rows)).collect()
}

/// Everything asked of each country: a sum, a least and an average, and each kind of count
fn asked() -> Grouped<VisitAggregate, VisitGroup> {
    Grouped::new()
        .by(VisitGroup::Country)
        .sum(VisitAggregate::Took)
        .min(VisitAggregate::Took)
        .count_of(VisitGroup::Took)
        .count_of(VisitGroup::Tags)
        .distinct(VisitGroup::Session)
        .distinct(VisitGroup::Took)
}

/// Hold everything asked of each country to the test's own arithmetic over the same visits
///
/// # Arguments
///
/// * `groups` - The total
/// * `visits` - The visits its scan kept
fn assert_countries(groups: &Groups, visits: &[Visit]) {
    let expected = counted(visits.iter().map(|visit| country_key(visit.country.as_deref())));
    assert_eq!(rows_by_key(groups), expected);
    assert_eq!(groups.rows(), visits.len() as u64);
    for (key, group) in groups.iter() {
        let of: Vec<&Visit> = visits.iter().filter(|visit| country_key(visit.country.as_deref()) == *key).collect();
        let took: Vec<f64> = of.iter().filter_map(|visit| visit.took).collect();
        let sum: f64 = took.iter().sum();
        assert_eq!(group.values[0].value.map(|sum| sum.as_f64()), Some(sum), "{key}'s sum");
        let least = took.iter().copied().fold(f64::INFINITY, f64::min);
        assert_eq!(group.values[1].value.map(|least| least.as_f64()), Some(least), "{key}'s least");
        assert_eq!(group.average(0), Some(sum / took.len() as f64), "{key}'s average");
        // the rows with a value, and a field that is no option is never without one
        assert_eq!(group.columns[0].count(), took.len() as u64, "{key}'s count of a field");
        assert_eq!(group.columns[1].count(), of.len() as u64, "{key}'s count of a field every row has");
        let sessions: HashSet<Uuid> = of.iter().map(|visit| visit.session).collect();
        assert_eq!(group.columns[2].count(), sessions.len() as u64, "{key}'s sessions");
        let distinct: HashSet<u64> = took.iter().map(|took| took.to_bits()).collect();
        assert_eq!(group.columns[3].count(), distinct.len() as u64, "{key}'s distinct times, none skipped");
    }
}

/// A count by group answers each group's rows, its terms and its counts, with the rows of no value a group of
/// their own: of resident rows, of archived ones after a restart, and of those a filter keeps
#[tokio::test]
async fn a_count_by_group_is_each_groups_rows() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<GroupDb>(conf.clone()).await?;
    // nothing written yet: no group at all
    let none = client.aggregate_groups(VisitScan::new(), asked()).start().await?.total().await?;
    assert!(none.is_empty());
    let visits: Vec<Visit> = (0..3000).map(visit).collect();
    insert!(client, visits);
    assert_countries(&client.aggregate_groups(VisitScan::new(), asked()).start().await?.total().await?, &visits);
    // archived, after a restart that compacted every log and evicted what it archived
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<GroupDb>(conf.clone()).await?;
    assert_countries(&client.aggregate_groups(VisitScan::new(), asked()).start().await?.total().await?, &visits);
    // and held to a filter on the shard
    let filter = VisitFilter {
        release: Some(vec![-1, 2]),
        ..Default::default()
    };
    let kept: Vec<Visit> = visits.iter().filter(|visit| [-1, 2].contains(&visit.release)).cloned().collect();
    let scan = VisitScan::new().filters(filter);
    assert_countries(&client.aggregate_groups(scan, asked()).start().await?.total().await?, &kept);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A visit's country and how long it took as one key, either of which it may have no value for
///
/// # Arguments
///
/// * `visit` - The visit
fn country_and_took(visit: &Visit) -> GroupKey {
    let took = visit.took.map_or(GroupKey::Null, |took| GroupKeyRef::float(took).to_key());
    GroupKey::Several(vec![country_key(visit.country.as_deref()), took])
}

/// A count by two fields answers the rows of each pair of values met and no other, a missing value of either a value
/// of its own: of resident rows, of archived ones after a restart, and of those a filter keeps, with a sum beside it
/// ([F194](../../docs/src/features/group-by-several-fields.md))
#[tokio::test]
async fn a_count_by_two_fields_is_each_pairs_rows() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<GroupDb>(conf.clone()).await?;
    let visits: Vec<Visit> = (0..3000).map(visit).collect();
    insert!(client, visits);
    let by_both = || Grouped::new().by(VisitGroup::Country).by(VisitGroup::Took).distinct(VisitGroup::Session);
    let expected = counted(visits.iter().map(country_and_took));
    // the visits have a pair of each kind: both values, either alone, and neither
    let nulls = |country: bool, took: bool| {
        let is = |key: &GroupKey| key.fields()[0].is_null() == country && key.fields()[1].is_null() == took;
        expected.keys().filter(|key| is(key)).count()
    };
    assert!([(true, true), (true, false), (false, true), (false, false)].iter().all(|of| nulls(of.0, of.1) > 0));
    let resident = client.aggregate_groups(VisitScan::new(), by_both()).start().await?.total().await?;
    assert_eq!(rows_by_key(&resident), expected);
    assert_eq!(resident.rows(), 3000);
    // each pair's own distinct sessions
    let mut sessions: HashMap<GroupKey, HashSet<Uuid>> = HashMap::new();
    for visit in &visits {
        sessions.entry(country_and_took(visit)).or_default().insert(visit.session);
    }
    for (key, group) in resident.iter() {
        assert_eq!(group.columns[0].count(), sessions[key].len() as u64, "{key}'s sessions");
    }
    // archived, after a restart that compacted every log and evicted what it archived
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<GroupDb>(conf.clone()).await?;
    let archived = client.aggregate_groups(VisitScan::new(), by_both()).start().await?.total().await?;
    assert_eq!(rows_by_key(&archived), expected);
    // held to a filter on the shard, and by as many fields as a page groups by
    let filter = VisitFilter { release: Some(vec![-1, 2]), ..Default::default() };
    let kept = visits.iter().filter(|visit| [-1, 2].contains(&visit.release));
    let scan = VisitScan::new().filters(filter);
    let six = [VisitGroup::Release, VisitGroup::Signed, VisitGroup::Session, VisitGroup::Day, VisitGroup::Country, VisitGroup::Took];
    let asked = six.into_iter().fold(Grouped::new(), Grouped::by);
    let groups = client.aggregate_groups(scan, asked).start().await?.total().await?;
    let of_six = |visit: &Visit| {
        let mut parts = vec![GroupKey::Int(visit.release.into()), GroupKey::Bool(visit.signed)];
        parts.push(GroupKey::Uuid(visit.session.into_bytes()));
        parts.push(GroupKey::Time(shoal::groups::TimeKind::Date, visit.day.parts().days.into(), 0));
        parts.extend(country_and_took(visit).fields().iter().cloned());
        GroupKey::Several(parts)
    };
    assert_eq!(rows_by_key(&groups), counted(kept.map(of_six)));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Every kind of key groups its rows: integers below zero, booleans, UUIDs, times, and floats, whose two zeros are
/// one group and whose every NaN is one
#[tokio::test]
async fn every_kind_of_key_groups_its_rows() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<GroupDb>(&temp_dir).await?;
    let mut visits: Vec<Visit> = (0..400).map(visit).collect();
    visits[1].took = Some(-0.0);
    visits[2].took = Some(0.0);
    visits[3].took = Some(f64::NAN);
    visits[5].took = Some(-f64::NAN);
    insert!(client, visits);
    let key_of: [(VisitGroup, fn(&Visit) -> GroupKey); 5] = [
        (VisitGroup::Release, |visit| GroupKey::Int(visit.release.into())),
        (VisitGroup::Signed, |visit| GroupKey::Bool(visit.signed)),
        (VisitGroup::Session, |visit| GroupKey::Uuid(visit.session.into_bytes())),
        (VisitGroup::Day, |visit| {
            GroupKey::Time(shoal::groups::TimeKind::Date, visit.day.parts().days.into(), 0)
        }),
        (VisitGroup::Took, |visit| visit.took.map_or(GroupKey::Null, |took| GroupKeyRef::float(took).to_key())),
    ];
    for (field, key) in key_of {
        let groups = client.aggregate_groups(VisitScan::new(), Grouped::new().by(field)).start().await?.total().await?;
        assert_eq!(rows_by_key(&groups), counted(visits.iter().map(key)), "{field:?}");
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page past the groups it may carry ends early and is gone on from, inside a sorted partition too, so every group
/// of a field with a value a row is met exactly once and none is dropped
#[tokio::test]
async fn a_page_past_its_groups_is_continued() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<GroupDb>(&temp_dir).await?;
    // one partition of 6,000 rows and a hundred small ones
    let mut events: Vec<Event> = (0..6000).map(|at| event(7, at)).collect();
    events.extend((100..200).flat_map(|host| (0..5).map(move |at| event(host, at))));
    insert!(client, events);
    let expected = counted(events.iter().map(|event| GroupKey::Text(event.name.clone())));
    assert_eq!(expected.len(), events.len());
    let mut pages = Vec::new();
    // pages of the default bound, of one a page of whose groups is far past, and of the least there is
    for bytes in [0, 64 << 10, 1] {
        let mut scan = client
            .aggregate_groups(EventScan::new(), Grouped::new().by(EventGroup::Name))
            .page(0, bytes, 0)
            .start()
            .await?;
        let mut total = scan.no_groups()?;
        let mut most = 0;
        while let Some(page) = scan.next_page().await {
            for groups in page? {
                most = most.max(groups.len());
                total.fold(groups).expect("the page folds");
            }
        }
        assert_eq!(rows_by_key(&total), expected, "pages of {bytes} bytes");
        pages.push((scan.stats().pages, scan.stats().cut, most));
    }
    // the smaller the bound the more pages, some of them cut inside the one large partition
    assert!(pages[0].0 < pages[1].0 && pages[1].0 < pages[2].0, "{pages:?}");
    assert!(pages[1].1 > 5 && pages[2].1 > 5, "no page was gone on from inside a partition: {pages:?}");
    // and a page's groups are held near its bound, each counted as more than a hundred bytes
    assert!(pages[1].2 < 1500, "{pages:?}");
    // a group met on many pages is one, its rows summed
    let kinds = client
        .aggregate_groups(EventScan::new(), Grouped::new().by(EventGroup::Kind))
        .page(0, 1, 0)
        .start()
        .await?
        .total()
        .await?;
    assert_eq!(rows_by_key(&kinds), counted(events.iter().map(|event| GroupKey::Text(event.kind.clone()))));
    // and so are those of two fields, whether a page meets all of them or is far past its bound
    for (by, key) in [
        (EventGroup::Name, (|event| GroupKey::Text(event.name.clone())) as fn(&Event) -> GroupKey),
        (EventGroup::Host, |event| GroupKey::Int(event.host.into())),
    ] {
        let mut scan = client
            .aggregate_groups(EventScan::new(), Grouped::new().by(EventGroup::Kind).by(by))
            .page(0, 64 << 10, 0)
            .start()
            .await?;
        let total = scan.total().await?;
        let pair = |event: &Event| GroupKey::Several(vec![GroupKey::Text(event.kind.clone()), key(event)]);
        assert_eq!(rows_by_key(&total), counted(events.iter().map(pair)), "by kind and {by:?}");
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A distinct count is exact whatever its pages, alone and within a group, and an estimate is within four of its
/// standard errors, of values met on many pages
#[tokio::test]
async fn distinct_counts_are_exact_and_estimates_near() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<GroupDb>(&temp_dir).await?;
    // two visits a session, whose partitions lie anywhere
    let visits: Vec<Visit> = (0..12_000).map(visit).collect();
    insert!(client, visits);
    let grouped = || Grouped::new().distinct(VisitGroup::Session).approx_distinct(VisitGroup::Session);
    let near = |estimate: u64, exact: u64| {
        let off = (estimate as f64 - exact as f64).abs();
        assert!(off <= (exact as f64 * SKETCH_ERROR * 4.0).max(1.0), "{exact} estimated as {estimate}");
    };
    for bytes in [0, 32 << 10] {
        let total = client.aggregate_groups(VisitScan::new(), grouped()).page(0, bytes, 0).start().await?.total().await?;
        let one = total.get(&GroupKey::Null).expect("the one group of a count of no field");
        assert_eq!((one.rows, one.columns[0].count()), (12_000, 6_000));
        near(one.columns[1].count(), 6_000);
    }
    let by = client.aggregate_groups(VisitScan::new(), grouped().by(VisitGroup::Release)).start().await?.total().await?;
    let mut sessions: HashMap<GroupKey, HashSet<Uuid>> = HashMap::new();
    for visit in &visits {
        sessions.entry(GroupKey::Int(visit.release.into())).or_default().insert(visit.session);
    }
    assert_eq!(by.len(), sessions.len());
    for (key, group) in by.iter() {
        let exact = sessions[key].len() as u64;
        assert_eq!(group.columns[0].count(), exact, "release {key}");
        near(group.columns[1].count(), exact);
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A statement's groups are drawn a row each, largest first, under its headings; a count of several fields counts
/// each by itself beside the rows with none; and an estimate says it is one
#[tokio::test]
async fn a_statement_draws_its_groups() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<GroupDb>(&temp_dir).await?;
    // counts of no row at all are still a row
    let ask = async |query: &str| -> Result<(Vec<String>, Vec<Vec<String>>), TestError> {
        let scan = GroupDbClient::parse_scan(query).map_err(Errors::from)?;
        let aggregate = scan.aggregate.clone().expect("an aggregate");
        let total = client.groups_shql(scan).start().await?.total().await?;
        Ok((aggregate.headings.clone(), aggregate.rows(&total, None)))
    };
    let (_, rows) = ask("SCAN COUNT(took), COUNT(DISTINCT session), APPROX_COUNT_DISTINCT(session) FROM Visit").await?;
    assert_eq!(rows, [["0", "0", "0", "~0"]]);
    let visits: Vec<Visit> = (0..700).map(visit).collect();
    insert!(client, visits);
    // two fields, each counted by itself: no column counts the rows that have both
    let (headings, rows) = ask("SCAN COUNT(took, country) FROM Visit").await?;
    assert_eq!(headings, ["COUNT(took)", "took NULL", "COUNT(country)", "country NULL"]);
    let took = visits.iter().filter(|visit| visit.took.is_some()).count();
    let country = visits.iter().filter(|visit| visit.country.is_some()).count();
    assert_eq!(rows, [[took, 700 - took, country, 700 - country].map(|count| count.to_string())]);
    // by group, the group's value first
    let (headings, rows) = ask("SCAN COUNT(*), AVG(took) FROM Visit WHERE release IN (0, 1) GROUP BY country;").await?;
    assert_eq!(headings, ["country", "COUNT(*)", "AVG(took)"]);
    let kept = visits.iter().filter(|visit| [0, 1].contains(&visit.release));
    let mut expected: Vec<(GroupKey, u64)> =
        counted(kept.map(|visit| country_key(visit.country.as_deref()))).into_iter().collect();
    expected.sort_by(|one, two| two.1.cmp(&one.1).then_with(|| one.0.cmp(&two.0)));
    let drawn: Vec<(String, String)> = rows.iter().map(|row| (row[0].clone(), row[1].clone())).collect();
    let expected: Vec<(String, String)> =
        expected.iter().map(|(key, rows)| (key.to_string(), rows.to_string())).collect();
    assert_eq!(drawn, expected);
    // by two fields a column each, in the order the statement names them
    let (headings, rows) = ask("SCAN COUNT(*), SUM(took) FROM Visit GROUP BY signed, country").await?;
    assert_eq!(headings, ["signed", "country", "COUNT(*)", "SUM(took)"]);
    let pair = |visit: &Visit| GroupKey::Several(vec![GroupKey::Bool(visit.signed), country_key(visit.country.as_deref())]);
    let mut expected: Vec<(GroupKey, u64)> = counted(visits.iter().map(pair)).into_iter().collect();
    expected.sort_by(|one, two| two.1.cmp(&one.1).then_with(|| one.0.cmp(&two.0)));
    let drawn: Vec<[String; 3]> = rows.iter().map(|row| [0, 1, 2].map(|at| row[at].clone())).collect();
    let cells = |(key, rows): &(GroupKey, u64)| [key.fields()[0].to_string(), key.fields()[1].to_string(), rows.to_string()];
    assert_eq!(drawn, expected.iter().map(cells).collect::<Vec<_>>());
    // a time is drawn as its field is
    let (_, rows) = ask("SCAN COUNT(*) FROM Visit GROUP BY day").await?;
    assert!(rows.iter().any(|row| row[0] == visits[0].day.to_string()), "{rows:?}");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Groups taken a page at a time, checkpointed part way and resumed on another client, fold to the whole; so do
/// those of a scan split in parts; and a token of another ask is refused by name
#[tokio::test]
async fn groups_resumed_or_split_fold_to_the_whole() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<GroupDb>(&temp_dir).await?;
    let visits: Vec<Visit> = (0..3000).map(visit).collect();
    insert!(client, visits);
    let mut scan = client.aggregate_groups(VisitScan::new(), asked()).page(0, 0, 64 << 10).start().await?;
    let mut kept = scan.no_groups()?;
    for _ in 0..3 {
        kept.fold(scan.next().await.expect("a page")?).expect("groups fold");
    }
    assert!(kept.rows() < 3000);
    let token = scan.checkpoint();
    drop(scan);
    let other = Shoal::<GroupDbClient>::new(&pool.bound_addr().to_string()).await?;
    let rest = other.resume_groups(&token, VisitScan::new(), asked())?.start().await?.total().await?;
    kept.fold(rest).expect("groups fold");
    assert_countries(&kept, &visits);
    // the field grouped by and the columns are the token's, as the terms are
    for ask in [asked().by(VisitGroup::Release), asked().count_of(VisitGroup::Country)] {
        let refused = other.resume_groups(&token, VisitScan::new(), ask);
        assert!(matches!(refused, Err(Errors::ScanToken(TokenError::WrongSpec))), "{:?}", refused.err());
    }
    // nor is one by two fields the same scan's by the two the other way round
    let pair = |one, two| Grouped::new().by(one).by(two);
    let mut scan = client
        .aggregate_groups(VisitScan::new(), pair(VisitGroup::Country, VisitGroup::Signed))
        .page(0, 0, 64 << 10)
        .start()
        .await?;
    let mut kept = scan.next().await.expect("a page")?;
    let token = scan.checkpoint();
    drop(scan);
    let turned = other.resume_groups(&token, VisitScan::new(), pair(VisitGroup::Signed, VisitGroup::Country));
    assert!(matches!(turned, Err(Errors::ScanToken(TokenError::WrongSpec))), "{:?}", turned.err());
    let same = other.resume_groups(&token, VisitScan::new(), pair(VisitGroup::Country, VisitGroup::Signed))?;
    kept.fold(same.start().await?.total().await?).expect("groups fold");
    let key = |visit: &Visit| GroupKey::Several(vec![country_key(visit.country.as_deref()), GroupKey::Bool(visit.signed)]);
    assert_eq!(rows_by_key(&kept), counted(visits.iter().map(key)));
    // split in four parts, their groups folded
    let mut parts = scan_parts(&client).await?.into_iter();
    let mut whole = parts.next().expect("a part");
    parts.for_each(|part| whole.fold(part).expect("groups fold"));
    assert_countries(&whole, &visits);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// The groups of each of four parts of a scan of the visits
///
/// # Arguments
///
/// * `client` - The client
async fn scan_parts(client: &Shoal<GroupDbClient>) -> Result<Vec<Groups>, TestError> {
    let mut parts = Vec::new();
    for part in client.aggregate_groups(VisitScan::new(), asked()).split(4) {
        parts.push(part.start().await?.total().await?);
    }
    Ok(parts)
}

/// What cannot be grouped or counted is refused by name where it is asked, and each way of asking a scan refuses the
/// others' statements
#[tokio::test]
async fn what_cannot_be_grouped_is_refused_by_name() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<GroupDb>(&temp_dir).await?;
    // typed: a field whose type is no key, at the scan's start
    for ask in [
        Grouped::new().by(VisitGroup::Tags),
        Grouped::new().by(VisitGroup::Day).by(VisitGroup::Tags),
        Grouped::new().distinct(VisitGroup::Tags),
    ] {
        let refused = client.aggregate_groups(VisitScan::new(), ask).start().await.err();
        assert!(matches!(&refused, Some(Errors::Config(why)) if why.contains("'tags'")), "{refused:?}");
    }
    // a statement, pointing at the field
    for (query, says) in [
        ("SCAN COUNT(*) FROM Visit GROUP BY tags", "'tags' cannot be grouped by"),
        ("SCAN COUNT(*) FROM Visit GROUP BY nothing", "'nothing' is no field"),
        ("SCAN COUNT(*) FROM Visit GROUP BY day, tags", "'tags' cannot be grouped by"),
        ("SCAN COUNT(*) FROM Visit GROUP BY day, country, day", "GROUP BY names 'day' twice"),
        ("SCAN COUNT(DISTINCT tags) FROM Visit", "'tags' cannot be counted by its distinct values"),
        ("SCAN COUNT(nothing) FROM Visit", "'nothing' is no field"),
        ("SCAN SUM(release) FROM Visit GROUP BY day", "shoal(aggregate)"),
    ] {
        let refused = GroupDbClient::parse_scan(query).err().expect("it is refused").to_string();
        assert!(refused.contains(says), "{query} said {refused}");
    }
    // a field that is no key can still be counted
    assert!(GroupDbClient::parse_scan("SCAN COUNT(tags) FROM Visit").is_ok());
    let grouped = || GroupDbClient::parse_scan("SCAN COUNT(*) FROM Visit GROUP BY day").expect("the scan binds");
    assert!(matches!(client.aggregate_shql(grouped()).start().await, Err(Errors::Config(why)) if why.contains("groups_shql")));
    assert!(matches!(client.scan_shql(grouped()).start().await, Err(Errors::Config(_))));
    let plain = client.groups_text("SCAN COUNT(*) FROM Visit")?.start().await.err();
    assert!(matches!(plain, Some(Errors::Config(why)) if why.contains("aggregate_shql")));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// How many runs each way of [`what_a_count_by_group_costs`] takes, its median the one printed
const GROUP_RUNS: usize = 3;

/// What every shard of a node's scan pages did since it started, read through each shard
///
/// # Arguments
///
/// * `pool` - The node
fn group_walks(pool: &shoal::ShoalPool<GroupDb>) -> shoal::shared::protocol::stats::ScanFigures {
    // each shard's figures, summed as the control thread sums them
    let mut figures = shoal::shared::protocol::stats::ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: shoal::shared::protocol::stats::ScanFigures =
            serde_json::from_value(answer.expect("a shard's walk figures")).expect("walk figures read back");
        figures.absorb(&shard);
    }
    figures
}

/// Wait until a sum over both tables' rows takes none of them from memory, which a node that evicts what it
/// archived reaches soon after its start
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
async fn wait_groups_archived(
    client: &Shoal<GroupDbClient>,
    pool: &shoal::ShoalPool<GroupDb>,
) -> Result<(), TestError> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    loop {
        // a page by group reads every row it folds, and counts what it took from memory
        let before = group_walks(pool);
        client
            .aggregate_groups(VisitScan::new(), Grouped::new().by(VisitGroup::Release))
            .start()
            .await?
            .total()
            .await?;
        client
            .aggregate_groups(EventScan::new(), Grouped::new().by(EventGroup::Kind))
            .start()
            .await?
            .total()
            .await?;
        if group_walks(pool).scan.resident == before.scan.resident {
            return Ok(());
        }
        assert!(std::time::Instant::now() < deadline, "the rows never left memory");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Time one way of totalling a table, each run's total held to what it should be, and print its row
///
/// # Arguments
///
/// * `$node` - The node, whose reads are counted over every run
/// * `$state` - Whether the rows were resident or archived
/// * `$way` - How they were totalled
/// * `$scan` - The scan, built anew for each run
/// * `$check` - What its total must be, outside the time
macro_rules! time_way {
    ($node:expr, $state:expr, $way:expr, $scan:expr, $check:expr) => {{
        let before = group_walks($node);
        let mut took = Vec::with_capacity(GROUP_RUNS);
        let mut last = (0, 0);
        for _ in 0..GROUP_RUNS {
            // from the scan's start to its whole total, folded by the client
            let started = std::time::Instant::now();
            let mut scan = $scan.start().await?;
            let total = scan.total().await?;
            took.push(started.elapsed());
            $check(&total);
            last = (scan.stats().pages, scan.stats().bytes);
        }
        took.sort();
        let reads = group_walks($node).scan.reads - before.scan.reads;
        println!(
            "| {} | {} | {:.4} | {:.4} | {} | {} | {} |",
            $state,
            $way,
            took[GROUP_RUNS / 2].as_secs_f64(),
            took[GROUP_RUNS - 1].as_secs_f64(),
            last.0,
            last.1,
            reads / GROUP_RUNS as u64
        );
    }};
}

/// What a count by group costs beside a plain count and a sum of the same rows, resident and archived: by a field of
/// few integers, of few strings and of a value to every two rows, a sorted table's by a field of few strings, and a
/// distinct count, exact and estimated ([F191](../../docs/src/features/grouped-aggregates.md)). With
/// `SHOAL_GROUPS_SEVERAL` set, by two fields too ([F194](../../docs/src/features/group-by-several-fields.md)), which a
/// build before F194 would answer by the second alone. A measurement, not a check
///
/// `SHOAL_AGGREGATE_DIR=/opt/shoal/groups SHOAL_AGGREGATE_EXCLUDE_CORES=0,3 taskset -c 6,7 cargo test --release -p shoal --test scan_groups -- --ignored --nocapture --exact what_a_count_by_group_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a count by group costs, printed rather than judged"]
async fn what_a_count_by_group_costs() -> Result<(), TestError> {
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
    utils::place_timing(&mut conf);
    let (client, pool) = utils::start_with_conf::<GroupDb>(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    // and archived after a restart that evicts what it archived
    conf.resources.memory = 1;
    // the visits, two a session, and half as many events, ten a host
    let rows: u64 = std::env::var("SHOAL_GROUPS_ROWS").map_or(200_000, |rows| rows.parse().expect("a count of rows"));
    let several = std::env::var_os("SHOAL_GROUPS_SEVERAL").is_some();
    let visits: Vec<Visit> = (0..rows).map(visit).collect();
    insert!(client, visits);
    let events: Vec<Event> = (0..rows / 20).flat_map(|host| (0..10).map(move |at| event(host, at))).collect();
    insert!(client, events);
    // what each total must come to
    let summed: f64 = visits.iter().filter_map(|visit| visit.took).sum();
    let releases = counted(visits.iter().map(|visit| GroupKey::Int(visit.release.into())));
    let countries = counted(visits.iter().map(|visit| country_key(visit.country.as_deref())));
    let sessions = visits.iter().map(|visit| visit.session).collect::<HashSet<_>>().len();
    let kinds = counted(events.iter().map(|event| GroupKey::Text(event.kind.clone())));
    let pairs = visits.iter().map(|visit| (visit.release, visit.country.clone())).collect::<HashSet<_>>().len();
    println!("| State | Way | Median seconds | Slowest seconds | Pages | Answer bytes | Archive reads a run |");
    println!("| --- | --- | ---: | ---: | ---: | ---: | ---: |");
    let mut pool = Some(pool);
    let mut client = Some(client);
    for state in ["resident", "archived"] {
        // archived: after a restart, which compacted every log, and once eviction has let every row go
        if state == "archived" {
            pool.take().expect("a node").exit()?;
            client.take();
            let (restarted, started) = utils::start_with_conf::<GroupDb>(conf.clone()).await?;
            wait_groups_archived(&restarted, &started).await?;
            client = Some(restarted);
            pool = Some(started);
        }
        let client = client.as_ref().expect("a client");
        let node = pool.as_ref().expect("a node");
        // the plain totals a group is read beside
        let count = || client.aggregate(VisitScan::new(), shoal::aggregates::Aggregates::new());
        time_way!(node, state, "count", count(), |total: &shoal::aggregates::Partial| {
            assert_eq!(total.rows, rows);
        });
        let sum = || client.aggregate(VisitScan::new(), shoal::aggregates::Aggregates::new().sum(VisitAggregate::Took));
        time_way!(node, state, "sum", sum(), |total: &shoal::aggregates::Partial| {
            assert_eq!(total.values[0].value.map(|sum| sum.as_f64()), Some(summed));
        });
        // by one field: few integers, few strings, and a value to every two rows
        let by = |field: VisitGroup| client.aggregate_groups(VisitScan::new(), Grouped::new().by(field));
        time_way!(node, state, "by few integers", by(VisitGroup::Release), |groups: &Groups| {
            assert_eq!(rows_by_key(groups), releases);
        });
        time_way!(node, state, "by few strings", by(VisitGroup::Country), |groups: &Groups| {
            assert_eq!(rows_by_key(groups), countries);
        });
        time_way!(node, state, "by many uuids", by(VisitGroup::Session), |groups: &Groups| {
            assert_eq!((groups.len(), groups.rows()), (sessions, rows));
        });
        // the distinct values of the last, held whole and estimated
        let distinct = || client.aggregate_groups(VisitScan::new(), Grouped::new().distinct(VisitGroup::Session));
        time_way!(node, state, "distinct uuids", distinct(), |groups: &Groups| {
            let one = groups.get(&GroupKey::Null).expect("the one group of a count of no field");
            assert_eq!(one.columns[0].count(), sessions as u64);
        });
        let approx = || client.aggregate_groups(VisitScan::new(), Grouped::new().approx_distinct(VisitGroup::Session));
        time_way!(node, state, "distinct uuids, estimated", approx(), |groups: &Groups| {
            let one = groups.get(&GroupKey::Null).expect("the one group of a count of no field");
            let off = (one.columns[0].count() as f64 - sessions as f64).abs();
            assert!(off <= sessions as f64 * SKETCH_ERROR * 4.0, "estimated off by {off}");
        });
        // the sorted table, ten rows a partition
        let sorted = || client.aggregate(EventScan::new(), shoal::aggregates::Aggregates::new());
        time_way!(node, state, "sorted count", sorted(), |total: &shoal::aggregates::Partial| {
            assert_eq!(total.rows, events.len() as u64);
        });
        let by_kind = || client.aggregate_groups(EventScan::new(), Grouped::new().by(EventGroup::Kind));
        time_way!(node, state, "sorted by few strings", by_kind(), |groups: &Groups| {
            assert_eq!(rows_by_key(groups), kinds);
        });
        // last, so what comes before it is the same on a build that cannot answer it
        if several {
            let both = || {
                let asked = Grouped::new().by(VisitGroup::Release).by(VisitGroup::Country);
                client.aggregate_groups(VisitScan::new(), asked)
            };
            time_way!(node, state, "by integers and strings", both(), |groups: &Groups| {
                assert_eq!((groups.len(), groups.rows()), (pairs, rows));
            });
        }
    }
    pool.take().expect("a node").exit()?;
    Ok(())
}
