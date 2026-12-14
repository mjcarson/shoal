//! Integration tests for a filter of many values looked up rather than searched in a line
//! ([O207](../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
//!
//! A filter field of a type the derive knows by name holds its values for lookup once they are more
//! than its type's cut-over: a scan builds the lookup once a page, and a get once on each shard. These
//! hold a scan in rows, an aggregate, sorted and unsorted gets and a sorted exists under 3,000 values
//! to exactly the rows the values name, resident and read back from their archives, beside fields the
//! derive never looks up.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::aggregates::{Aggregates, Number};
use shoal::client::Shoal;
use shoal::shared::filters::LookedUp;
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::traits::ShoalTableSupport;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::collections::BTreeSet;

mod utils;

use utils::TestError;

/// A title named by an alias, which the derive does not know as a `String` and never looks up
pub type Label = String;

/// An item, one a partition, filtered by its kind, its title, whether its id is even and its label
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "LookupDb")]
pub struct Item {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// One of ten kinds, which a filter may name and an aggregate sum
    #[shoal(filter, aggregate)]
    pub kind: u32,
    /// Its title
    #[shoal(filter)]
    pub title: String,
    /// Whether its id is even, a type the derive never looks up
    #[shoal(filter)]
    pub even: bool,
    /// Its title again, under an alias the derive does not know by name
    #[shoal(filter)]
    pub label: Label,
}

/// An entry on a shelf, many a partition, filtered by its title
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "LookupDb")]
pub struct Entry {
    /// The shelf, its partition
    #[shoal(partition)]
    pub shelf: u64,
    /// Its slot on the shelf, which orders it
    #[shoal(sort)]
    pub slot: u64,
    /// Its title
    #[shoal(filter)]
    pub title: String,
}

/// The test database: an unsorted and a sorted table, both persistent so their rows can be read back
/// from their archives
#[db]
pub struct LookupDb {
    /// The items
    pub items: PersistentUnsortedTable<Item, FileSystem>,
    /// The entries
    pub entries: PersistentSortedTable<Entry, FileSystem>,
}

/// The items the table holds
const ITEMS: u64 = 3_000;

/// The shelves the entries are on
const SHELVES: u64 = 30;

/// The entries on each shelf
const SLOTS: u64 = 100;

/// The values a long filter names, as many as a scan's spec holds of short titles
const NAMED: usize = 3_000;

/// An item of a kind its id gives, ten kinds in turn
///
/// # Arguments
///
/// * `id` - The item
fn item(id: u64) -> Item {
    Item {
        id,
        // truncation cannot happen: the remainder is under ten
        #[allow(clippy::cast_possible_truncation)]
        kind: (id % 10) as u32,
        title: format!("item {id}"),
        even: id % 2 == 0,
        label: format!("item {id}"),
    }
}

/// An entry of a shelf's slot
///
/// # Arguments
///
/// * `shelf` - The shelf
/// * `slot` - Its slot on the shelf
fn entry(shelf: u64, slot: u64) -> Entry {
    Entry {
        shelf,
        slot,
        title: format!("entry {shelf} {slot}"),
    }
}

/// A long list of titles: the ones held first, then titles nothing holds, to [`NAMED`] in all
///
/// # Arguments
///
/// * `held` - The titles held by rows the filter should keep
fn long(held: impl Iterator<Item = String>) -> Vec<String> {
    // the titles held, then as many absent ones as fill the list
    held.chain((0..).map(|absent| format!("absent {absent}")))
        .take(NAMED)
        .collect()
}

/// The long filter of items every test holds them to: five kinds and 3,000 titles, both looked up, and
/// evenness, which is searched
fn items_filter() -> ItemFilter {
    ItemFilter {
        kind: Some(vec![0, 1, 2, 3, 4]),
        title: Some(long(
            (0..ITEMS)
                .filter(|id| id % 3 == 0)
                .map(|id| format!("item {id}")),
        )),
        even: Some(vec![true]),
        label: None,
    }
}

/// The items [`items_filter`] keeps, by the filter's own reading
fn items_kept() -> BTreeSet<u64> {
    // a third of the titles, half the kinds and the even ids
    (0..ITEMS)
        .filter(|id| id % 3 == 0 && id % 10 < 5 && id % 2 == 0)
        .collect()
}

/// A long filter of items by their label alone, an alias searched in a line, and the items it keeps
fn labels_filter() -> (ItemFilter, BTreeSet<u64>) {
    // a seventh of the labels, then labels nothing holds
    let kept: BTreeSet<u64> = (0..ITEMS).filter(|id| id % 7 == 0).collect();
    let filter = ItemFilter {
        label: Some(long(kept.iter().map(|id| format!("item {id}")))),
        ..ItemFilter::default()
    };
    (filter, kept)
}

/// The long filter of entries: the titles of every third slot of every shelf, 1,000 held and 2,000 not
fn entries_filter() -> EntryFilter {
    EntryFilter {
        title: Some(long((0..SHELVES).flat_map(|shelf| {
            (0..SLOTS)
                .filter(|slot| slot % 3 == 0)
                .map(move |slot| format!("entry {shelf} {slot}"))
        }))),
    }
}

/// Write every item and entry through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
async fn insert_all(client: &Shoal<LookupDbClient>) -> Result<(), TestError> {
    // the items, then the entries, five hundred a bundle
    let items: Vec<Item> = (0..ITEMS).map(item).collect();
    for chunk in items.chunks(500) {
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "an item's write failed");
        }
    }
    let entries: Vec<Entry> = (0..SHELVES)
        .flat_map(|shelf| (0..SLOTS).map(move |slot| entry(shelf, slot)))
        .collect();
    for chunk in entries.chunks(500) {
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "an entry's write failed");
        }
    }
    Ok(())
}

/// Every shard's scan figures, summed
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<LookupDb>) -> ScanFigures {
    // each shard's figures, summed as the control thread sums them
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures = serde_json::from_value(answer.expect("a shard's walk figures"))
            .expect("walk figures read back");
        figures.absorb(&shard);
    }
    figures
}

/// The items a scan under a filter hands out, by id
///
/// # Arguments
///
/// * `client` - The client
/// * `filter` - The scan's filter
async fn items_scanned(
    client: &Shoal<LookupDbClient>,
    filter: ItemFilter,
) -> Result<BTreeSet<u64>, TestError> {
    // every page's rows, none handed out twice
    let mut scan = client.scan(ItemScan::new().filters(filter)).start().await?;
    let mut ids = BTreeSet::new();
    while let Some(page) = scan.next_page().await {
        for row in page? {
            assert!(ids.insert(row.id), "item {} handed out twice", row.id);
        }
    }
    Ok(ids)
}

/// The count and the sum of kinds of the items under a filter, folded on their shards
///
/// # Arguments
///
/// * `client` - The client
/// * `filter` - The aggregate's filter
async fn items_summed(
    client: &Shoal<LookupDbClient>,
    filter: ItemFilter,
) -> Result<(u64, Option<Number>), TestError> {
    // a count and a sum of every kept row's kind
    let asked = Aggregates::new().sum(ItemAggregate::Kind);
    let total = client
        .aggregate(ItemScan::new().filters(filter), asked)
        .start()
        .await?
        .total()
        .await?;
    Ok((total.rows, total.sum(ItemAggregate::Kind)))
}

/// Wait until a scan of both tables reads none of their rows from memory
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
async fn wait_archived(
    client: &Shoal<LookupDbClient>,
    pool: &ShoalPool<LookupDb>,
) -> Result<(), TestError> {
    // a scan of both tables counts what it took from memory, until nothing is
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let before = walks(pool);
        items_scanned(client, ItemFilter::default()).await?;
        let mut scan = client.scan(EntryScan::new()).start().await?;
        while let Some(page) = scan.next_page().await {
            page?;
        }
        drop(scan);
        if walks(pool).scan.resident == before.scan.resident {
            return Ok(());
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the rows never left memory"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// The items a get of every item under a filter answers with, by id
///
/// # Arguments
///
/// * `client` - The client
/// * `ids` - The items it names
/// * `filter` - The get's filter
async fn items_got(
    client: &Shoal<LookupDbClient>,
    ids: Vec<u64>,
    filter: ItemFilter,
) -> Result<BTreeSet<u64>, TestError> {
    // one get, its rows read where they lie in its answer; sent as a bundle, since `send_one` fails a get
    // that finds nothing
    let mut answers = client
        .send(client.query().add(ItemGet::new(ids).filters(filter)))
        .await?;
    let mut got = BTreeSet::new();
    while let Some(answer) = answers.next().await? {
        assert!(answer.error().is_none(), "a get failed");
        for row in answer
            .access::<Item>()?
            .into_iter()
            .flat_map(|rows| rows.iter())
        {
            assert!(
                got.insert(u64::from(row.id)),
                "item {} answered twice",
                row.id
            );
        }
    }
    Ok(got)
}

/// The entries a get of some shelves answers with under the long filter, by shelf and slot
///
/// # Arguments
///
/// * `client` - The client
/// * `get` - The get, its shelves and slots named
async fn entries_got(
    client: &Shoal<LookupDbClient>,
    get: EntryGet,
) -> Result<BTreeSet<(u64, u64)>, TestError> {
    // one get under the long filter, its rows read where they lie in its answer; sent as a bundle, since
    // `send_one` fails a get that finds nothing
    let mut answers = client
        .send(client.query().add(get.filters(entries_filter())))
        .await?;
    let mut got = BTreeSet::new();
    while let Some(answer) = answers.next().await? {
        assert!(answer.error().is_none(), "a get failed");
        for row in answer
            .access::<Entry>()?
            .into_iter()
            .flat_map(|rows| rows.iter())
        {
            assert!(
                got.insert((u64::from(row.shelf), u64::from(row.slot))),
                "an entry answered twice"
            );
        }
    }
    Ok(got)
}

/// Check a scan in rows and an aggregate against what their filters name
///
/// # Arguments
///
/// * `client` - The client
/// * `state` - Whether the rows are resident or archived, for the messages
async fn check_scans(client: &Shoal<LookupDbClient>, state: &str) -> Result<(), TestError> {
    // a scan in rows and an aggregate keep exactly what the long filter names
    let kept = items_kept();
    assert_eq!(
        items_scanned(client, items_filter()).await?,
        kept,
        "the scan, {state}"
    );
    let kinds: i128 = kept.iter().map(|id| i128::from(item(*id).kind)).sum();
    assert_eq!(
        items_summed(client, items_filter()).await?,
        (kept.len() as u64, Some(Number::Int(kinds))),
        "the aggregate, {state}"
    );
    // and so does a filter searched in a line, an alias's values
    let (labels, labelled) = labels_filter();
    assert_eq!(
        items_scanned(client, labels).await?,
        labelled,
        "the labels' scan, {state}"
    );
    Ok(())
}

/// Check sorted and unsorted gets and a sorted exists against what their filters name
///
/// # Arguments
///
/// * `client` - The client
/// * `state` - Whether the rows are resident or archived, for the messages
async fn check_gets(client: &Shoal<LookupDbClient>, state: &str) -> Result<(), TestError> {
    // a get of every item, of one it keeps and of one it does not
    let kept = items_kept();
    let every: Vec<u64> = (0..ITEMS).collect();
    assert_eq!(
        items_got(client, every, items_filter()).await?,
        kept,
        "the get, {state}"
    );
    assert_eq!(
        items_got(client, vec![12], items_filter()).await?,
        BTreeSet::from([12]),
        "a one-item get, {state}"
    );
    assert!(
        items_got(client, vec![9], items_filter()).await?.is_empty(),
        "a dropped item, {state}"
    );
    // a sorted get of every shelf whole, of named slots and of a range
    let shelves: Vec<u64> = (0..SHELVES).collect();
    let thirds: BTreeSet<(u64, u64)> = (0..SHELVES)
        .flat_map(|shelf| {
            (0..SLOTS)
                .filter(|slot| slot % 3 == 0)
                .map(move |slot| (shelf, slot))
        })
        .collect();
    assert_eq!(
        entries_got(client, EntryGet::new(shelves.clone())).await?,
        thirds,
        "the sorted get, {state}"
    );
    let named = EntryGet::new(vec![4]).sort_keys(vec![2, 3, 5, 6, 7, 9]);
    assert_eq!(
        entries_got(client, named).await?,
        BTreeSet::from([(4, 3), (4, 6), (4, 9)]),
        "named slots, {state}"
    );
    let one = EntryGet::new(vec![4]).sort_keys(vec![12]);
    assert_eq!(
        entries_got(client, one).await?,
        BTreeSet::from([(4, 12)]),
        "one slot, {state}"
    );
    // a sorted exists of a shelf the filter names slots of, and of slots it names none of
    assert!(
        client
            .exists(EntryExists::new(vec![5]).filters(entries_filter()))
            .await?,
        "a shelf, {state}"
    );
    let unnamed = EntryExists::new(vec![5])
        .sort_keys(vec![1, 2, 4, 5])
        .filters(entries_filter());
    assert!(!client.exists(unnamed).await?, "unnamed slots, {state}");
    Ok(())
}

/// A filter field is held for lookup only past its type's cut-over, and a field of a type the derive does
/// not know by name, a bool or an alias of a string, never is (O207)
#[test]
fn a_filter_is_looked_up_only_past_its_cut_over() {
    // at each type's cut-over every field is searched in a line
    let titles = |count: usize| {
        (0..count)
            .map(|id| format!("item {id}"))
            .collect::<Vec<_>>()
    };
    let kinds = |count: usize| (0..count).map(|kind| kind as u32).collect::<Vec<_>>();
    let at = ItemFilter {
        kind: Some(kinds(<u32 as LookedUp>::LISTED_MOST)),
        title: Some(titles(<String as LookedUp>::LISTED_MOST)),
        even: Some(vec![true, false]),
        label: Some(titles(NAMED)),
    };
    let set = <Item as ShoalTableSupport>::filter_set(&at);
    assert!(
        set.kind.is_none(),
        "{} kinds are searched",
        <u32 as LookedUp>::LISTED_MOST
    );
    assert!(
        set.title.is_none(),
        "{} titles are searched",
        <String as LookedUp>::LISTED_MOST
    );
    // one past it, they are looked up
    let past = ItemFilter {
        kind: Some(kinds(<u32 as LookedUp>::LISTED_MOST + 1)),
        title: Some(titles(<String as LookedUp>::LISTED_MOST + 1)),
        ..at
    };
    let set = <Item as ShoalTableSupport>::filter_set(&past);
    assert!(set.kind.is_some(), "kinds past the cut-over are looked up");
    assert!(
        set.title.is_some(),
        "titles past the cut-over are looked up"
    );
    // a bool and an alias have no lookup to hold, however many values they name
    let shown = format!("{set:?}");
    assert!(
        !shown.contains("even") && !shown.contains("label"),
        "{shown}"
    );
    // and a filter naming no field holds nothing
    let none = <Item as ShoalTableSupport>::filter_set(&ItemFilter::default());
    assert!(none.kind.is_none() && none.title.is_none(), "{none:?}");
}

/// A scan in rows and an aggregate under 3,000 titles and five kinds keep exactly the rows they name, and
/// so does a scan under 3,000 values of an alias searched in a line, resident and read back from their
/// archives (O207)
#[tokio::test]
async fn a_scan_of_thousands_of_titles_keeps_what_they_name() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // a node that evicts what it archived, so a restart's merges leave every row to be read back
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (mut client, mut pool) = utils::start_with_conf::<LookupDb>(conf.clone()).await?;
    insert_all(&client).await?;
    // every scan while the rows are resident
    check_scans(&client, "resident").await?;
    // archived by the restart, which merges every log, and read back from the archives
    pool.exit()?;
    drop(client);
    (client, pool) = utils::start_with_conf::<LookupDb>(conf).await?;
    wait_archived(&client, &pool).await?;
    let before = walks(&pool);
    check_scans(&client, "archived").await?;
    assert!(
        walks(&pool).scan.reads > before.scan.reads,
        "the scans read no archive"
    );
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sorted and an unsorted get, and a sorted exists, under 3,000 values keep exactly what the values
/// name, resident and read back from their archives, the gets of one row among them (O207)
///
/// A get builds its lookup on each shard it reaches, where a get of one row searches in a line. After a
/// restart the first get of every item parks on its partitions' reads and is replayed, and the rest are
/// answered from the archives where they lie.
#[tokio::test]
async fn a_get_of_thousands_of_values_keeps_what_they_name() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // a node that evicts what it archived
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (mut client, mut pool) = utils::start_with_conf::<LookupDb>(conf.clone()).await?;
    insert_all(&client).await?;
    // every get while the rows are resident
    check_gets(&client, "resident").await?;
    // read back from the archives after a restart: the first get parks on its reads and is replayed
    pool.exit()?;
    drop(client);
    (client, pool) = utils::start_with_conf::<LookupDb>(conf).await?;
    wait_archived(&client, &pool).await?;
    check_gets(&client, "archived").await?;
    pool.exit()?;
    drop(client);
    Ok(())
}
