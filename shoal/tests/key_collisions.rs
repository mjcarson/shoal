//! Two keys of one 64-bit identity, on tables that declare no order
//! ([item 453](../../docs/src/appendix/resolved/key-named-for-every-table.md))
//!
//! A table that declares no order identifies a partition by its whole key's hash, so two keys of one hash
//! share a partition. These rows drive a real colliding pair of strings, found once by a search of about
//! 2^32 hashes and frozen in [`COLLIDING`], through an unsorted table, a sorted table and the client's key
//! steps on a standalone node: the second key's insert is refused `KeyCollision`, and every other query of
//! it reaches none of the first key's rows, resident, archived and after a restart.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::{Errors, Shoal};
use shoal::shared::queries::{ConditionRefusal, ConditionalWrite};
use shoal::shared::traits::{PartitionKeySupport, QuerySupport, RkyvSupport};
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::time::Duration;

mod utils;

use utils::TestError;

/// A label of one name, a table of one row a partition
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CollideDb")]
pub struct Label {
    /// The name, the whole key
    #[shoal(partition)]
    pub name: String,
    /// A note a write can filter on and change
    #[shoal(filter, update)]
    pub note: String,
}

/// A mark of one name at a time, a table of many rows a partition
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CollideDb")]
pub struct Mark {
    /// The name, the whole key
    #[shoal(partition)]
    pub name: String,
    /// When, which orders a name's marks
    #[shoal(sort)]
    pub at: u64,
    /// A note a write can filter on and change
    #[shoal(filter, update)]
    pub note: String,
}

/// A tally of a composite key of three kinds, an `Option` among them, so a name's every field is written
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CollideDb")]
pub struct Tally {
    /// Whose tally
    #[shoal(partition)]
    pub owner: u64,
    /// What it counts
    #[shoal(partition)]
    pub label: String,
    /// Which slot, if any
    #[shoal(partition)]
    pub slot: Option<u32>,
    /// The count
    #[shoal(update)]
    pub count: u64,
}

/// A day's entries, keyed by a time, a sorted table of a `shoal::time` key
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CollideDb")]
pub struct Dated {
    /// The day, the whole key
    #[shoal(partition)]
    pub day: shoal::time::NaiveDate,
    /// When in the day
    #[shoal(sort)]
    pub at: u32,
    /// What happened
    pub what: String,
}

/// The schema every row here belongs to
#[db]
pub struct CollideDb {
    /// The labels
    pub labels: PersistentUnsortedTable<Label, FileSystem>,
    /// The marks
    pub marks: PersistentSortedTable<Mark, FileSystem>,
    /// The tallies
    pub tallies: PersistentUnsortedTable<Tally, FileSystem>,
    /// The dated entries
    pub dated: PersistentSortedTable<Dated, FileSystem>,
}

/// A client of the schema
type Client = Shoal<CollideDbClient>;

/// Two names whose whole keys' hashes are equal, found once by [`a_search_for_two_colliding_names`] and
/// frozen here
const COLLIDING: (&str, &str) = ("collide/bd843ea20b2fed14", "collide/5af34fbc2ce85aaa");

/// The colliding pair, held to colliding before a test relies on it: a change to gxhash or to how a key is
/// hashed fails here by name
fn colliding() -> (String, String) {
    let (first, second) = (COLLIDING.0.to_owned(), COLLIDING.1.to_owned());
    assert_ne!(first, second, "the colliding pair is two names");
    assert_eq!(
        Label::get_partition_key_from_values(&first),
        Label::get_partition_key_from_values(&second),
        "the frozen pair no longer collides as labels"
    );
    assert_eq!(
        Mark::get_partition_key_from_values(&first),
        Mark::get_partition_key_from_values(&second),
        "the frozen pair no longer collides as marks"
    );
    (first, second)
}

/// A label of a name with a note
///
/// # Arguments
///
/// * `name` - The name
/// * `note` - The note
fn label(name: &str, note: &str) -> Label {
    Label {
        name: name.to_owned(),
        note: note.to_owned(),
    }
}

/// A mark of a name at a time with a note
///
/// # Arguments
///
/// * `name` - The name
/// * `at` - The time
/// * `note` - The note
fn mark(name: &str, at: u64, note: &str) -> Mark {
    Mark {
        name: name.to_owned(),
        at,
        note: note.to_owned(),
    }
}

/// What one write did, as a person reads it
///
/// # Arguments
///
/// * `client` - The client
/// * `query` - The write
async fn outcome_of<Q: Into<CollideDbQueryKinds>>(client: &Client, query: Q) -> Result<String, TestError> {
    // an applied write, one that found no row, or a refusal by name
    match client.send_one(query).await {
        Ok(_) => Ok("applied".to_owned()),
        Err(Errors::QueryDidNotSucceed { .. }) => Ok("found no row".to_owned()),
        Err(Errors::Refused { reason, .. }) => Ok(format!("refused {reason:?}")),
        Err(error) => Err(error.into()),
    }
}

/// Every label a get of some names answers
///
/// # Arguments
///
/// * `client` - The client
/// * `names` - The names the get names, in its order
async fn labels(client: &Client, names: &[&str]) -> Result<Vec<Label>, TestError> {
    let names = names.iter().map(|name| (*name).to_owned()).collect();
    match client.send_one(LabelGet::new(names)).await {
        Ok(response) => Ok(response
            .access::<Label>()?
            .map(|rows| rows.iter().map(|row| <Label as RkyvSupport>::deserialize(row).expect("a label")).collect())
            .unwrap_or_default()),
        Err(Errors::QueryDidNotSucceed { .. }) => Ok(Vec::new()),
        Err(error) => Err(error.into()),
    }
}

/// Every mark a get of some names answers
///
/// # Arguments
///
/// * `client` - The client
/// * `names` - The names the get names, in its order
async fn marks(client: &Client, names: &[&str]) -> Result<Vec<Mark>, TestError> {
    let names = names.iter().map(|name| (*name).to_owned()).collect();
    match client.send_one(MarkGet::new(names)).await {
        Ok(response) => Ok(response
            .access::<Mark>()?
            .map(|rows| rows.iter().map(|row| <Mark as RkyvSupport>::deserialize(row).expect("a mark")).collect())
            .unwrap_or_default()),
        Err(Errors::QueryDidNotSucceed { .. }) => Ok(Vec::new()),
        Err(error) => Err(error.into()),
    }
}

/// Write enough other rows that a pressured node evicts and archives the colliding pair's
///
/// # Arguments
///
/// * `client` - The client
async fn crowd_out(client: &Client) -> Result<(), TestError> {
    for at in 0..300u64 {
        client.send_one(label(&format!("other/{at}"), "o")).await?;
        client.send_one(mark(&format!("other/{at}"), at, "o")).await?;
    }
    // eviction runs on a tick, so give it one
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(())
}

/// Send every query a client can name the second label of the colliding pair by, and say what reached the
/// first label's row: each finding a line, none when every query was held to its own key
///
/// # Arguments
///
/// * `client` - The client
/// * `stored` - The first name's label as it is stored
async fn labels_reached(client: &Client, stored: &Label) -> Result<Vec<String>, TestError> {
    let (first, second) = colliding();
    let mut found = Vec::new();
    // the second name's insert is refused by name
    let insert = outcome_of(client, label(&second, "second")).await?;
    if insert != format!("refused {:?}", ConditionRefusal::KeyCollision) {
        found.push(format!("the second name's insert was {insert}"));
    }
    // a get of the second name answers nothing
    let rows = labels(client, &[&second]).await?;
    if !rows.is_empty() {
        found.push(format!("a get of the second name answered {rows:?}"));
    }
    // a get naming both answers the stored row alone, whichever it names first
    for names in [[&*second, &*first], [&*first, &*second]] {
        let rows = labels(client, &names).await?;
        if rows != vec![stored.clone()] {
            found.push(format!("a get of {names:?} answered {rows:?}"));
        }
    }
    // an exists of the second name answers false
    if client.exists(LabelExists::new(second.clone())).await? {
        found.push("an exists of the second name answered true".to_owned());
    }
    // an update, a delete, and each made conditional on a row existing, refused by name
    let update = LabelUpdate {
        partition_key: second.clone(),
        note: Some("updated".to_owned()),
    };
    let refused = format!("refused {:?}", ConditionRefusal::KeyCollision);
    let outcomes = [
        ("an update", outcome_of(client, update.clone()).await?),
        ("a delete", outcome_of(client, LabelDelete::new(second.clone())).await?),
        ("a conditional update", outcome_of(client, update.if_matches(LabelFilter::default())).await?),
        (
            "a conditional delete",
            outcome_of(client, LabelDelete::new(second.clone()).if_matches(LabelFilter::default())).await?,
        ),
    ];
    for (kind, outcome) in outcomes {
        if outcome != refused {
            found.push(format!("{kind} of the second name was {outcome}"));
        }
    }
    // and the stored row is as it was
    let now = labels(client, &[&first]).await?;
    if now != vec![stored.clone()] {
        found.push(format!("the first name reads back as {now:?}"));
    }
    Ok(found)
}

/// A colliding key of an unsorted table that declares no order is refused, and held to its own key by every
/// other query: a get answers nothing, an exists false, and an update, a delete and each made conditional are
/// refused `KeyCollision`, the other key's row left as it was, resident, archived and after a restart
#[tokio::test]
async fn an_undeclared_colliding_key_reaches_no_other_keys_row() -> Result<(), TestError> {
    let (first, _) = colliding();
    let temp_dir = utils::test_dir();
    let conf = || utils::build_pressured_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<CollideDb>(conf()).await?;
    // the first name's label stored, then every query of the second while the first is resident
    let stored = label(&first, "first");
    assert_eq!(outcome_of(&client, stored.clone()).await?, "applied");
    let mut found = labels_reached(&client, &stored).await?;
    // again once the first is evicted and archived, read back from disk to be judged
    crowd_out(&client).await?;
    let archived = labels_reached(&client, &stored).await?;
    found.extend(archived.into_iter().map(|line| format!("archived: {line}")));
    // and after a restart, nothing of the second name's writes reached the archives
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<CollideDb>(conf()).await?;
    let restarted = labels_reached(&client, &stored).await?;
    found.extend(restarted.into_iter().map(|line| format!("restarted: {line}")));
    pool.exit()?;
    assert!(found.is_empty(), "the second name reached the first name's label:\n{}", found.join("\n"));
    Ok(())
}

/// Send every query a client can name the second mark of the colliding pair by, and say what reached the
/// first name's marks: each finding a line, none when every query was held to its own key
///
/// # Arguments
///
/// * `client` - The client
/// * `stored` - The first name's marks as they are stored, in time order
async fn marks_reached(client: &Client, stored: &[Mark]) -> Result<Vec<String>, TestError> {
    let (first, second) = colliding();
    let mut found = Vec::new();
    let refused = format!("refused {:?}", ConditionRefusal::KeyCollision);
    // the second name's insert is refused by name, at a time of its own and at one the first name holds
    for at in [3, 1] {
        let insert = outcome_of(client, mark(&second, at, "second")).await?;
        if insert != refused {
            found.push(format!("the second name's insert at {at} was {insert}"));
        }
    }
    // a get of the second name answers nothing
    let rows = marks(client, &[&second]).await?;
    if !rows.is_empty() {
        found.push(format!("a get of the second name answered {rows:?}"));
    }
    // and of some of its times, nothing either
    let some = match client.send_one(MarkGet::new(vec![second.clone()]).sort_keys(vec![1, 2])).await {
        Ok(response) => response.access::<Mark>()?.map_or(0, |rows| rows.len()),
        Err(Errors::QueryDidNotSucceed { .. }) => 0,
        Err(error) => return Err(error.into()),
    };
    if some != 0 {
        found.push(format!("a get of the second name's times 1 and 2 answered {some} rows"));
    }
    // an exists of the second name answers false
    if client.exists(MarkExists::new(vec![second.clone()])).await? {
        found.push("an exists of the second name answered true".to_owned());
    }
    // an update, a delete, and each made conditional on a row existing, refused by name, at a time the
    // first name holds and at one it does not
    for at in [1, 9] {
        let update = MarkUpdate {
            partition_key: second.clone(),
            sort_key: at,
            note: Some("updated".to_owned()),
        };
        let outcomes = [
            ("an update", outcome_of(client, update.clone()).await?),
            ("a delete", outcome_of(client, MarkDelete::new(second.clone(), at)).await?),
            ("a conditional update", outcome_of(client, update.if_matches(MarkFilter::default())).await?),
            (
                "a conditional delete",
                outcome_of(client, MarkDelete::new(second.clone(), at).if_matches(MarkFilter::default())).await?,
            ),
        ];
        for (kind, outcome) in outcomes {
            if outcome != refused {
                found.push(format!("{kind} of the second name at {at} was {outcome}"));
            }
        }
    }
    // and the first name's marks are as they were
    let now = marks(client, &[&first]).await?;
    if now != stored {
        found.push(format!("the first name reads back as {now:?}"));
    }
    Ok(found)
}

/// A sorted partition is its first key's: another key of its identity is refused its insert, read before
/// where the partition is evicted, reads nothing of it, and is refused every write of it by name, resident,
/// archived and after a restart; once the first key's rows are gone the identity is the other key's
#[tokio::test]
async fn a_sorted_partition_is_its_first_keys() -> Result<(), TestError> {
    let (first, second) = colliding();
    let temp_dir = utils::test_dir();
    let conf = || utils::build_pressured_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<CollideDb>(conf()).await?;
    // the first name's two marks stored, then every query of the second while they are resident
    let stored = vec![mark(&first, 1, "one"), mark(&first, 2, "two")];
    for row in &stored {
        assert_eq!(outcome_of(&client, row.clone()).await?, "applied");
    }
    let mut found = marks_reached(&client, &stored).await?;
    // again once they are evicted and archived, the insert read back from disk to be judged
    crowd_out(&client).await?;
    let archived = marks_reached(&client, &stored).await?;
    found.extend(archived.into_iter().map(|line| format!("archived: {line}")));
    // and after a restart, nothing of the second name's writes reached the archives
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<CollideDb>(conf()).await?;
    let restarted = marks_reached(&client, &stored).await?;
    found.extend(restarted.into_iter().map(|line| format!("restarted: {line}")));
    assert!(found.is_empty(), "the second name reached the first name's marks:\n{}", found.join("\n"));
    // the first name's marks deleted, its identity is the second name's
    for row in &stored {
        assert_eq!(outcome_of(&client, MarkDelete::new(first.clone(), row.at)).await?, "applied");
    }
    assert_eq!(outcome_of(&client, mark(&second, 5, "five")).await?, "applied");
    assert_eq!(marks(&client, &[&second]).await?, vec![mark(&second, 5, "five")]);
    assert_eq!(marks(&client, &[&first]).await?, Vec::<Mark>::new());
    pool.exit()?;
    Ok(())
}

/// The client's key steps hand a key that collides with another in its step only its own rows: the
/// colliding key is asked in a step of its own rather than handed the other key's
#[tokio::test]
async fn step_keys_hands_a_colliding_key_only_its_own_rows() -> Result<(), TestError> {
    let (first, second) = colliding();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<CollideDb>(utils::build_config(&temp_dir)).await?;
    // only the first name is stored, as a label and as a mark
    client.send_one(label(&first, "first")).await?;
    client.send_one(mark(&first, 1, "first")).await?;
    // the first, the second and the first again, in one step
    let names = vec![first.clone(), second.clone(), first.clone()];
    let mut handed = Vec::new();
    let mut steps = client.step_keys::<Label>(names.clone(), |names| LabelGet::new(names).into());
    while let Some(found) = steps.next().await {
        let found = found?;
        let rows: Vec<String> = found.rows().iter().map(|row| row.name.as_str().to_owned()).collect();
        handed.push((found.key().clone(), rows));
    }
    let mut steps = client.step_keys::<Mark>(names.clone(), |names| MarkGet::new(names).into());
    while let Some(found) = steps.next().await {
        let found = found?;
        let rows: Vec<String> = found.rows().iter().map(|row| row.name.as_str().to_owned()).collect();
        handed.push((found.key().clone(), rows));
    }
    pool.exit()?;
    // each key handed back in order, with its own rows alone, for both tables
    let want: Vec<(String, Vec<String>)> = [&first, &second, &first, &first, &second, &first]
        .iter()
        .map(|name| {
            let rows = if **name == first { vec![first.clone()] } else { Vec::new() };
            ((*name).clone(), rows)
        })
        .collect();
    assert_eq!(handed, want, "a key was handed another key's rows");
    Ok(())
}

/// A row's key named three ways, from its values, from its row and from its row where it lies archived, each
/// held to the others, and returned
macro_rules! named_alike {
    ($row:expr, $values:expr, $table:ty) => {{
        use shoal::shared::key_names::KeyNaming;
        let row: &$table = $row;
        let values = $values;
        let id = row.get_partition_key();
        assert_eq!(id, <$table>::get_partition_key_from_values(&values), "a row and its key hash alike");
        let (mut from_values, mut from_row, mut from_archive) = (Vec::new(), Vec::new(), Vec::new());
        <$table>::encode_key(&values, id, &mut from_values);
        row.key_name(id, &mut from_row);
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(row).expect("a row archives");
        let archived = <$table as RkyvSupport>::access(&bytes).expect("a row reads back");
        <$table>::key_name_archived(archived, id, &mut from_archive);
        assert_eq!(from_values, from_row, "a key's values and its row name it alike");
        assert_eq!(from_row, from_archive, "a row and its archive name its key alike");
        assert!(!from_values.is_empty(), "a key is named by something");
        (id, from_values)
    }};
}

/// Every table's key is named alike from its values, its row and its archived row, for a string, a composite of an
/// integer, a string and an `Option`, and a time; two keys of one identity are named apart; and every builder names
/// its keys, a typed query's, a conditional write's and a SHQL get's alike (item 453)
#[test]
fn undeclared_keys_are_named_as_their_rows_encode_them() {
    use shoal::shared::queries::{SortedQuery, SortedWrite, UnsortedQuery, UnsortedWrite};
    let (first, second) = colliding();
    // a string, both names of the colliding pair, named apart under one identity
    let (id, first_name) = named_alike!(&label(&first, "a"), first.clone(), Label);
    let (other, second_name) = named_alike!(&label(&second, "b"), second.clone(), Label);
    assert_eq!(id, other);
    assert_ne!(first_name, second_name, "two keys of one identity are named apart");
    named_alike!(&mark(&first, 1, "a"), first.clone(), Mark);
    // a composite key, its option both ways
    for slot in [None, Some(3)] {
        let tally = Tally { owner: 7, label: "goals".to_owned(), slot, count: 1 };
        named_alike!(&tally, (7u64, "goals".to_owned(), slot), Tally);
    }
    // and a time
    let day = shoal::time::NaiveDate::from(shoal::time::chrono::NaiveDate::from_ymd_opt(2026, 12, 8).expect("a day"));
    named_alike!(&Dated { day, at: 9, what: "named".to_owned() }, day, Dated);
    // every query a client builds of the first name names its key beside its identity
    let label_update = LabelUpdate { partition_key: first.clone(), note: Some("n".to_owned()) };
    let unsorted = [
        CollideDbQueryKinds::from(LabelGet::new(vec![first.clone(), second.clone()])),
        CollideDbQueryKinds::from(LabelExists::new(first.clone())),
        CollideDbQueryKinds::from(label_update.clone()),
        CollideDbQueryKinds::from(LabelDelete::new(first.clone())),
        CollideDbQueryKinds::from(label_update.if_matches(LabelFilter::default())),
        CollideDbQueryKinds::from(LabelDelete::new(first.clone()).if_matches(LabelFilter::default())),
        CollideDbClient::parse(&format!("SELECT * FROM Label WHERE name = '{first}'")).expect("a SHQL get"),
    ];
    for query in unsorted {
        let CollideDbQueryKinds::Label(query) = query else {
            panic!("a label's query");
        };
        assert_eq!(query.names_error(), None, "{query:?}");
        let names = match &query {
            UnsortedQuery::Get(get) => &get.names,
            UnsortedQuery::Exists(exists) => &exists.names,
            UnsortedQuery::Update(update) => &update.names,
            UnsortedQuery::Delete { names, .. } => names,
            UnsortedQuery::Conditional(conditional) => match &conditional.write {
                UnsortedWrite::Update(update) => &update.names,
                UnsortedWrite::Delete { names, .. } => names,
                UnsortedWrite::Insert { .. } => panic!("not a write built here"),
            },
            other => panic!("not a query built here: {other:?}"),
        };
        assert!(names.names(id, &first_name), "{query:?} does not name the first name");
    }
    let mark_update = MarkUpdate { partition_key: first.clone(), sort_key: 1, note: Some("n".to_owned()) };
    let sorted = [
        CollideDbQueryKinds::from(MarkGet::new(vec![first.clone()])),
        CollideDbQueryKinds::from(MarkExists::new(vec![first.clone()])),
        CollideDbQueryKinds::from(mark_update.clone()),
        CollideDbQueryKinds::from(MarkDelete::new(first.clone(), 1)),
        CollideDbQueryKinds::from(mark_update.if_matches(MarkFilter::default())),
        CollideDbQueryKinds::from(MarkDelete::new(first.clone(), 1).if_matches(MarkFilter::default())),
        CollideDbClient::parse(&format!("SELECT * FROM Mark WHERE name = '{first}'")).expect("a SHQL get"),
    ];
    for query in sorted {
        let CollideDbQueryKinds::Mark(query) = query else {
            panic!("a mark's query");
        };
        assert_eq!(query.names_error(), None, "{query:?}");
        let names = match &query {
            SortedQuery::Get(get) => &get.names,
            SortedQuery::Exists(exists) => &exists.names,
            SortedQuery::Update(update) => &update.names,
            SortedQuery::Delete { names, .. } => names,
            SortedQuery::Conditional(conditional) => match &conditional.write {
                SortedWrite::Update(update) => &update.names,
                SortedWrite::Delete { names, .. } => names,
                SortedWrite::Insert { .. } => panic!("not a write built here"),
            },
            other => panic!("not a query built here: {other:?}"),
        };
        assert!(names.names(id, &first_name), "{query:?} does not name the first name");
        assert!(!names.names(id, &second_name), "{query:?} names the second name too");
    }
}

/// The path of a point of the collision search: a prefix and the point in sixteen hex digits
///
/// # Arguments
///
/// * `point` - The point
fn colliding_name(point: u64) -> String {
    format!("collide/{point:016x}")
}

/// The next point of a search's walk: the identity of the point's name as a label's key
///
/// # Arguments
///
/// * `point` - The point
fn next_point(point: u64) -> u64 {
    Label::get_partition_key_from_values(&colliding_name(point))
}

/// Two points whose names share an identity, from two walks that met at one distinguished point, if they
/// are two
///
/// # Arguments
///
/// * `first` - One walk's start and its length to the point
/// * `second` - The other's
fn where_walks_met(first: (u64, u64), second: (u64, u64)) -> Option<(u64, u64)> {
    // the longer walk stepped on until both are as far from the point
    let (mut long, mut short) = if first.1 >= second.1 { (first, second) } else { (second, first) };
    for _ in 0..long.1 - short.1 {
        long.0 = next_point(long.0);
    }
    // one walk's start on the other walk is no collision
    if long.0 == short.0 {
        return None;
    }
    // step both until their next points are one: the two before it are the pair
    loop {
        let (next_long, next_short) = (next_point(long.0), next_point(short.0));
        if next_long == next_short {
            return Some((long.0, short.0));
        }
        long.0 = next_long;
        short.0 = next_short;
    }
}

/// Find two names whose identities collide, to freeze in [`COLLIDING`], and print them
///
/// A 64-bit hash collides after about 2^32 names, found here by Pollard's rho with distinguished points, one
/// walk a thread, as `shoal-proto`'s `find_two_colliding_paths` finds two paths: each steps from a start
/// through its points' names' identities until a point whose low 22 bits are zero, and two walks that end
/// at one such point merged somewhere before it. Run it in release, off reef's core:
/// `taskset -c 0-14,16-30 cargo test -p shoal --release --test key_collisions a_search_for_two_colliding_names -- --ignored --nocapture`.
#[test]
#[ignore = "a search of about 2^32 hashes, run by hand to find a pair again"]
fn a_search_for_two_colliding_names() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;
    // a point is distinguished when its low bits are zero, and a walk four times as long as one is
    // expected to be has looped and is dropped
    const DISTINGUISHED: u64 = (1 << 22) - 1;
    const LONGEST: u64 = 4 << 22;
    let points: Mutex<HashMap<u64, (u64, u64)>> = Mutex::new(HashMap::new());
    let found: Mutex<Option<(u64, u64)>> = Mutex::new(None);
    let done = AtomicBool::new(false);
    let starts = AtomicU64::new(1);
    let threads = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    // a fresh start, spread over the space by splitmix64's finalizer
                    let mut start = starts.fetch_add(1, Ordering::Relaxed).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                    start = (start ^ (start >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                    start = (start ^ (start >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                    start ^= start >> 31;
                    // walk to a distinguished point, or give the walk up
                    let (mut point, mut len) = (start, 0u64);
                    while point & DISTINGUISHED != 0 && len < LONGEST {
                        point = next_point(point);
                        len += 1;
                    }
                    if point & DISTINGUISHED != 0 {
                        continue;
                    }
                    // a point another walk ended at too is where the two merged, at or before it
                    let other = points.lock().unwrap().insert(point, (start, len));
                    if let Some(other) = other {
                        if let Some(pair) = where_walks_met((start, len), other) {
                            *found.lock().unwrap() = Some(pair);
                            done.store(true, Ordering::Relaxed);
                        }
                    }
                }
            });
        }
    });
    // the pair, checked as every row here checks it
    let (first, second) = found.into_inner().unwrap().expect("a pair was found");
    let (first, second) = (colliding_name(first), colliding_name(second));
    assert_ne!(first, second);
    assert_eq!(Label::get_partition_key_from_values(&first), Label::get_partition_key_from_values(&second));
    println!("COLLIDING = (\"{first}\", \"{second}\")");
}
