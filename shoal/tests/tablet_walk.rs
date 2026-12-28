//! Integration tests for the walk of one tablet's rows (F87)
//!
//! A walk hands a driver a tablet's rows a page at a time, in ascending key order, each partition
//! once, never older than the walk's floor ([F87](../../docs/src/features/tablet-walk.md)). These
//! drive it on a standalone node through the in-process seam a driver and the fixture use, and
//! through the admin read a client sends: on every kind of table, with rows resident, archived,
//! and resident over an archive, with writes running between the pages, and across the bounds a
//! page is held to.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::shared::auth::Credentials;
use shoal::server::shard::walk::{WalkAsk, WalkPage};
use shoal::shared::identity::TableId;
use shoal::shared::placement::{tablet_of, tablet_range, TABLET_COUNT};
use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest, WalkAnswer, WalkClass};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::scan::TabletSet;
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::fs::conf::ArchiveMapConf;
use shoal::storage::FileSystem;
use shoal::tables::walk::{walked_sorted, walked_unsorted};
use shoal::tables::{
    EphemeralSortedTable, EphemeralUnsortedTable, PersistentSortedTable, PersistentUnsortedTable,
};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};
use uuid::Uuid;

mod utils;

use utils::TestError;

/// A row of an unsorted table, its version moved by every write a test makes
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "WalkDb")]
pub struct Item {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Moved by every write
    #[shoal(update)]
    pub version: u64,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A row of a sorted table
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "WalkDb")]
pub struct Entry {
    /// The partition key
    #[shoal(partition)]
    pub group: u64,
    /// The sort key, zero padded so it sorts as its number
    #[shoal(sort)]
    pub seq: String,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A row of an ephemeral unsorted table
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "WalkDb")]
pub struct VolatileItem {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Moved by every write
    #[shoal(update)]
    pub version: u64,
}

/// A row of an ephemeral sorted table
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "WalkDb")]
pub struct VolatileEntry {
    /// The partition key
    #[shoal(partition)]
    pub group: u64,
    /// The sort key, zero padded so it sorts as its number
    #[shoal(sort)]
    pub seq: String,
}

/// A schema of one table of each kind
#[db]
pub struct WalkDb {
    /// The persistent unsorted table
    pub items: PersistentUnsortedTable<Item, FileSystem>,
    /// The persistent sorted table
    pub entries: PersistentSortedTable<Entry, FileSystem>,
    /// The ephemeral unsorted table
    pub volatile_items: EphemeralUnsortedTable<VolatileItem>,
    /// The ephemeral sorted table
    pub volatile_entries: EphemeralSortedTable<VolatileEntry>,
}

/// One partition a walk handed out, as a test reads it
#[derive(Debug, Clone)]
struct Walked {
    /// Its key
    key: u64,
    /// Its live rows
    rows: u32,
    /// Its bytes, the whole partition or its first piece
    bytes: Vec<u8>,
    /// The rest of a partition a scan's page handed out in pieces (M23)
    more: Vec<Vec<u8>>,
}

/// A walked partition of a sorted table as its live rows, every piece of it read, of a row type
/// and a partition as the walk handed it out
macro_rules! sorted_of {
    ($row:ty, $walked:expr) => {
        // each piece's rows, the pieces in sort order
        std::iter::once(&$walked.bytes)
            .chain($walked.more.iter())
            .flat_map(|piece| walked_sorted::<$row>(piece).expect("a group reads back"))
            .collect::<Vec<$row>>()
    };
}

/// What a whole walk of a table came to
#[derive(Debug, Default)]
struct Walk {
    /// Every partition, in the order handed out
    partitions: Vec<Walked>,
    /// How many pages it took
    pages: usize,
    /// How many partitions came from memory
    resident: u32,
    /// How many came from an archive
    archived: u32,
    /// The archive reads its pages issued, a run of records one (M23)
    reads: u64,
    /// The resident partitions its pages planned on the loop and encoded later (M23)
    planned: u32,
    /// The encode steps its pages asked their loop for (M23)
    encode_steps: u32,
}

/// An item of a version
///
/// # Arguments
///
/// * `id` - The item
/// * `version` - Its version
fn item(id: u64, version: u64) -> Item {
    Item {
        id,
        version,
        body: format!("item {id} at {version} {}", "x".repeat((id % 64) as usize)),
    }
}

/// A row of an entry group
///
/// # Arguments
///
/// * `group` - The partition
/// * `seq` - The row's place in it
fn entry(group: u64, seq: u64) -> Entry {
    Entry {
        group,
        seq: format!("{seq:06}"),
        body: format!("entry {group}/{seq}"),
    }
}

/// A row of a volatile entry group
///
/// # Arguments
///
/// * `group` - The partition
/// * `seq` - The row's place in it
fn volatile_entry(group: u64, seq: u64) -> VolatileEntry {
    VolatileEntry {
        group,
        seq: format!("{seq:06}"),
    }
}

/// Insert every row of a list through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The rows, as the bundle's queries take them
async fn insert_all<R>(client: &Shoal<WalkDbClient>, rows: Vec<R>) -> Result<(), TestError>
where
    R: Clone,
    shoal::shared::queries::Queries<WalkDbClient>: AddRow<R>,
{
    for chunk in rows.chunks(500) {
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add_row(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    Ok(())
}

/// Add one row to a bundle, whatever table it is of
trait AddRow<R> {
    /// The bundle with the row's insert added
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    fn add_row(self, row: R) -> Self;
}

/// Every row type of the schema is added to a bundle as its own insert
macro_rules! add_row {
    ($($row:ty),*) => {$(
        impl AddRow<$row> for shoal::shared::queries::Queries<WalkDbClient> {
            /// The bundle with the row's insert added
            fn add_row(self, row: $row) -> Self {
                self.add(row)
            }
        }
    )*};
}
add_row!(Item, Entry, VolatileItem, VolatileEntry);

thread_local! {
    /// The class every page a test on this thread asks is asked as: a driver's, unless a twin
    /// below runs the test with every page a scan's ([F117](../../docs/src/features/scan-class.md))
    static CLASS: std::cell::Cell<WalkClass> = const { std::cell::Cell::new(WalkClass::Driver) };
    /// Whether every page a test on this thread asks is captured whole, as a backup's archive's
    /// are, rather than read on the rebuilt walk a driver's pages read on since M23
    static CAPTURED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Run a walk test with every page it asks asked as a scan's: admitted by the scan class's count,
/// captured from the loop's second inbox and read in the scan queue in steps, and held to the
/// same contract as a driver's (F117)
///
/// # Arguments
///
/// * `test` - The test, which builds its own runtime and node
fn as_scan(test: fn() -> Result<(), TestError>) {
    CLASS.with(|class| class.set(WalkClass::Scan));
    let outcome = test();
    CLASS.with(|class| class.set(WalkClass::Driver));
    outcome.expect("the walk test failed with its pages asked as a scan's");
}

/// Run a walk test with every page it asks captured whole, as a backup's archive asks its pages:
/// the capture M23 kept for it, held to the same contract as the rebuilt walk
///
/// # Arguments
///
/// * `test` - The test, which builds its own runtime and node
fn captured_whole(test: fn() -> Result<(), TestError>) {
    CAPTURED.with(|captured| captured.set(true));
    let outcome = test();
    CAPTURED.with(|captured| captured.set(false));
    outcome.expect("the walk test failed with its pages captured whole");
}

/// Ask a node for one page of a walk, off the test's runtime thread
///
/// # Arguments
///
/// * `pool` - The node
/// * `ask` - What the page asks for
fn page(pool: &ShoalPool<WalkDb>, ask: WalkAsk) -> Result<WalkPage, (ErrorCode, String)> {
    // asked as this thread's class, a driver's unless a twin runs the test as a scan's (F117), and
    // on the rebuilt walk unless a twin has it captured whole (M23)
    let ask = WalkAsk {
        class: CLASS.with(std::cell::Cell::get),
        plan: ask.plan && !CAPTURED.with(std::cell::Cell::get),
        ..ask
    };
    match pool.walk(ask) {
        Ok(Ok(page)) => Ok(page),
        Ok(Err(refusal)) => Err((refusal.code, refusal.msg)),
        Err(error) => Err((ErrorCode::Unknown, format!("{error:?}"))),
    }
}

/// Walk tablets of a table page by page, checking every page's invariants as it goes
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table's name
/// * `tablets` - The tablets to walk, in order
/// * `limit` - The most partitions a page holds
fn walk_tablets(
    pool: &ShoalPool<WalkDb>,
    table: &str,
    tablets: impl Iterator<Item = u16>,
    limit: u32,
) -> Walk {
    let mut walk = Walk::default();
    let mut last: Option<u64> = None;
    for tablet in tablets {
        let mut ask = WalkAsk::tablet(TableId::of(table), tablet);
        ask.limit = limit;
        loop {
            let page = page(pool, ask).unwrap_or_else(|refusal| panic!("a page was refused: {refusal:?}"));
            walk.pages += 1;
            walk.resident += page.resident;
            walk.archived += page.archived;
            walk.reads += page.reads;
            walk.planned += page.planned;
            walk.encode_steps += page.encode_steps;
            // every key ascends, past the cursor, inside its tablet, and once
            for partition in &page.partitions {
                assert!(last.is_none_or(|last| partition.key > last), "{:016x} after {last:?}", partition.key);
                assert!(ask.after.is_none_or(|after| partition.key > after));
                assert_eq!(tablet_of(partition.key), usize::from(tablet));
                assert!(partition.rows > 0, "a partition with no live row was handed out");
                // each piece after the first names its rows beside it, every piece some (F132)
                assert_eq!(partition.more_rows.len(), partition.more.len());
                assert!(partition.more_rows.iter().all(|rows| *rows > 0), "a piece of no rows");
                assert!(
                    partition.first_rows().is_some_and(|first| first > 0),
                    "{:016x}'s pieces count {:?} of its {} rows",
                    partition.key,
                    partition.more_rows,
                    partition.rows
                );
                last = Some(partition.key);
                walk.partitions.push(Walked {
                    key: partition.key,
                    rows: partition.rows,
                    bytes: partition.bytes.to_vec(),
                    more: partition.more.iter().map(|piece| piece.to_vec()).collect(),
                });
            }
            assert!(page.partitions.len() <= limit as usize);
            // the cursor is a key of the tablet at or past the last key handed out and past the
            // last cursor, since a page that read partitions with no live row goes on past them
            // (item 371), and a page short of its bound ends the range
            match page.next {
                Some(next) => {
                    assert_eq!(tablet_of(next), usize::from(tablet));
                    assert!(page.partitions.last().is_none_or(|partition| next >= partition.key));
                    assert!(ask.after.is_none_or(|after| next > after), "the cursor did not move");
                    ask.after = Some(next);
                }
                None => break,
            }
        }
    }
    walk
}

/// A scan's page plans its resident partitions on the loop and copies none of them there: each is
/// encoded later in a step of the loop's second inbox, and the page hands out what a page captured
/// whole does; since M23's seventh step a driver's page is planned so too; and one bounded by a few
/// partitions selects the smallest keys rather than sorting the tablet's, and goes on from the last
/// of them
/// ([W5](../../docs/src/future-work/scans/tablet-reader.md#2-plan-on-the-loop-serializing-nothing), M23)
#[tokio::test(flavor = "multi_thread")]
async fn a_planned_page_serializes_nothing_on_the_loop() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<WalkDb>(&temp_dir).await?;
    // resident partitions, and the tablet that holds the most of them
    let items: Vec<Item> = (0..2_000).map(|id| item(id, 1)).collect();
    insert_all(&client, items.clone()).await?;
    let mut held: BTreeMap<u16, usize> = BTreeMap::new();
    for row in &items {
        *held.entry(tablet_of(row.get_partition_key()) as u16).or_default() += 1;
    }
    let (tablet, partitions) = held.into_iter().max_by_key(|(_, count)| *count).expect("a tablet");
    assert!(partitions >= 3, "the busiest tablet holds {partitions}");
    // the tablet in one page each way: captured whole, a scan's planned, and a driver's planned
    let ask_of = |class: WalkClass, limit: u32, after: Option<u64>, plan: bool| {
        let mut ask = WalkAsk::tablet(TableId::of("Item"), tablet);
        ask.class = class;
        ask.limit = limit;
        ask.after = after;
        ask.plan = plan;
        match pool.walk(ask) {
            Ok(Ok(page)) => page,
            other => panic!("a page was refused: {other:?}"),
        }
    };
    let ask = |class: WalkClass, limit: u32, after: Option<u64>| ask_of(class, limit, after, true);
    let captured = ask_of(WalkClass::Driver, 1_000, None, false);
    let scan = ask(WalkClass::Scan, 1_000, None);
    let driver = ask(WalkClass::Driver, 1_000, None);
    // the capture copied its partitions off the loop; each plan copied none
    assert!(captured.captured_bytes > 0 && captured.planned == 0, "{} {}", captured.captured_bytes, captured.planned);
    for planned in [&scan, &driver] {
        assert_eq!(planned.captured_bytes, 0, "a planned page copied bytes in its plan");
        assert_eq!(planned.planned as usize, partitions, "every resident partition was planned");
        assert_eq!(planned.resident as usize, partitions);
    }
    // and all three handed out the same partitions, byte for byte
    let pages = |page: &WalkPage| page.partitions.iter().map(|partition| (partition.key, partition.bytes.to_vec())).collect::<Vec<_>>();
    assert_eq!(pages(&scan), pages(&captured));
    assert_eq!(pages(&driver), pages(&captured));
    // pages of two partitions select the smallest keys, each going on from the last it handed out
    let mut walked = Vec::new();
    let mut after = None;
    loop {
        let page = ask(WalkClass::Scan, 2, after);
        assert!(page.partitions.len() <= 2);
        walked.extend(page.partitions.iter().map(|partition| partition.key));
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(walked, pages(&driver).into_iter().map(|(key, _)| key).collect::<Vec<_>>());
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Every tablet, in order
fn every_tablet() -> impl Iterator<Item = u16> {
    // a tablet id is twelve bits, so every one fits
    (0..TABLET_COUNT).map(|tablet| tablet as u16)
}

/// Every table of every kind walks its tablets in key order, each partition once with its rows
#[tokio::test]
async fn every_kind_of_table_walks_in_key_order() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<WalkDb>(&temp_dir).await?;
    // a few hundred partitions of each table, the sorted ones three rows each
    let items: Vec<Item> = (0..300).map(|id| item(id, 1)).collect();
    let entries: Vec<Entry> = (0..100).flat_map(|group| (0..3).map(move |seq| entry(group, seq))).collect();
    let volatile_items: Vec<VolatileItem> = (0..300).map(|id| VolatileItem { id, version: 1 }).collect();
    let volatile_entries: Vec<VolatileEntry> =
        (0..100).flat_map(|group| (0..3).map(move |seq| volatile_entry(group, seq))).collect();
    insert_all(&client, items.clone()).await?;
    insert_all(&client, entries.clone()).await?;
    insert_all(&client, volatile_items.clone()).await?;
    insert_all(&client, volatile_entries.clone()).await?;
    // the unsorted tables: every row, once, as written
    let walk = walk_tablets(&pool, "Item", every_tablet(), 7);
    let walked: BTreeMap<u64, Item> = walk
        .partitions
        .iter()
        .map(|partition| (partition.key, walked_unsorted::<Item>(&partition.bytes).expect("an item reads back")))
        .collect();
    let expected: BTreeMap<u64, Item> = items.iter().map(|row| (row.get_partition_key(), row.clone())).collect();
    assert_eq!(walk.partitions.len(), expected.len(), "a partition was handed out twice or missed");
    assert_eq!(walked, expected);
    let walk = walk_tablets(&pool, "VolatileItem", every_tablet(), 7);
    let walked: BTreeMap<u64, VolatileItem> = walk
        .partitions
        .iter()
        .map(|partition| (partition.key, walked_unsorted::<VolatileItem>(&partition.bytes).expect("an item reads back")))
        .collect();
    let expected: BTreeMap<u64, VolatileItem> =
        volatile_items.iter().map(|row| (row.get_partition_key(), row.clone())).collect();
    assert_eq!(walked, expected);
    // the sorted tables: every partition once, its rows in sort order
    let walk = walk_tablets(&pool, "Entry", every_tablet(), 5);
    let walked: BTreeMap<u64, Vec<Entry>> = walk
        .partitions
        .iter()
        .map(|partition| {
            assert_eq!(partition.rows, 3);
            (partition.key, sorted_of!(Entry, partition))
        })
        .collect();
    let mut expected: BTreeMap<u64, Vec<Entry>> = BTreeMap::new();
    for row in &entries {
        expected.entry(row.get_partition_key()).or_default().push(row.clone());
    }
    assert_eq!(walked, expected);
    let walk = walk_tablets(&pool, "VolatileEntry", every_tablet(), 5);
    let walked: BTreeMap<u64, Vec<VolatileEntry>> = walk
        .partitions
        .iter()
        .map(|partition| (partition.key, sorted_of!(VolatileEntry, partition)))
        .collect();
    let mut expected: BTreeMap<u64, Vec<VolatileEntry>> = BTreeMap::new();
    for row in &volatile_entries {
        expected.entry(row.get_partition_key()).or_default().push(row.clone());
    }
    assert_eq!(walked, expected);
    pool.exit()?;
    Ok(())
}

/// Walk a table until some of its partitions come from archives, checking the rows each time
///
/// # Arguments
///
/// * `pool` - The node
/// * `expected` - The items the table holds, by key
fn walk_until_archived(pool: &ShoalPool<WalkDb>, expected: &BTreeMap<u64, Item>) -> Walk {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // every walk reads the same rows, wherever they are held
        let walk = walk_tablets(pool, "Item", every_tablet(), 16);
        let walked: BTreeMap<u64, Item> = walk
            .partitions
            .iter()
            .map(|partition| (partition.key, walked_unsorted::<Item>(&partition.bytes).expect("an item reads back")))
            .collect();
        assert_eq!(&walked, expected);
        if walk.archived > 0 || Instant::now() > deadline {
            return walk;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// What every shard of a node's walk pages did since it started, read through each shard
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<WalkDb>) -> ScanFigures {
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

/// The bytes of one page of an archive map's runs
const MAP_PAGE: u64 = 4096;

/// A node holding some items, every one of them in its table's archive map's runs: written, then the node
/// restarted, since a start compacts every table's intent logs, its map writing its entries to a run every
/// 512 partitions
///
/// # Arguments
///
/// * `conf` - The node's settings, which the map's are set in
/// * `items` - How many items it holds
async fn archived_items(
    conf: &mut shoal::server::conf::Conf,
    items: u64,
) -> Result<(Shoal<WalkDbClient>, ShoalPool<WalkDb>), TestError> {
    // a map whose entries go to its runs every 512 partitions
    conf.storage.default.filesystem.map = ArchiveMapConf::default().delta_entries(512);
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf.clone()).await?;
    let rows: Vec<Item> = (0..items).map(|id| item(id, 1)).collect();
    insert_all(&client, rows).await?;
    // a start compacts every table's intent logs, so after one every partition is in its map
    pool.exit()?;
    drop(client);
    Ok(utils::start_with_conf::<WalkDb>(conf.clone()).await?)
}

/// What a class of walks read of its tables' maps between two of a node's figures: reads, bytes and the
/// pages it took from the scans' cache
///
/// # Arguments
///
/// * `before` - The node's figures before
/// * `after` - Its figures after
/// * `class` - The class whose reads are counted
fn map_read(before: &ScanFigures, after: &ScanFigures, class: WalkClass) -> (u64, u64, u64) {
    // the class's own figures, a driver's or a scan's
    let (before, after) = match class {
        WalkClass::Scan => (&before.scan, &after.scan),
        _ => (&before.driver, &after.driver),
    };
    (
        after.map_reads - before.map_reads,
        after.map_bytes - before.map_bytes,
        after.map_cached - before.map_cached,
    )
}

/// Every tablet in an order drawn from a seed, as the bench's walk path deals them
///
/// # Arguments
///
/// * `seed` - What the order is drawn from
fn seeded_tablets(seed: u64) -> Vec<u16> {
    // a Fisher-Yates shuffle, its swaps drawn by SplitMix64 from the seed
    let mut order: Vec<u16> = every_tablet().collect();
    let mut draw = seed;
    for at in (1..order.len()).rev() {
        draw = draw.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = (draw ^ (draw >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;
        order.swap(at, (mixed % (at as u64 + 1)) as usize);
    }
    order
}

/// A walk reads its table's archive map ahead, sixteen of its pages a read and past its tablet, so a
/// walk of a table in small pages reads each page of the map's runs about once and takes the rest
/// from the scans' cache, where every page once read its range's index pages and the next its
/// boundary again, every read counted in its class's figures, a driver's and a scan's alike
/// ([item 392](../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md)). Since
/// [O181](../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss)
/// a driver's walk reads ahead past its tablet as it goes on through its tablets in key order, and a scan
/// reads ahead through the tablets its own page names, which a client's page over an executor's every
/// tablet is
#[tokio::test]
async fn a_walk_reads_its_tables_map_ahead_and_counts_it() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = archived_items(&mut conf, 8_000).await?;
    // a driver's walk in pages of sixty four, a page a tablet or so, in key order
    let before = walks(&pool);
    let walk = walk_tablets(&pool, "Item", every_tablet(), 64);
    let after = walks(&pool);
    assert_eq!(walk.partitions.len(), 8_000);
    let (reads, bytes, cached) = map_read(&before, &after, WalkClass::Driver);
    // a few reads of each shard's runs, where every page read its own
    assert!(reads > 0, "the driver's walk counted no read of its map");
    assert!(reads * 10 < walk.pages as u64, "{reads} reads of the map for {} pages", walk.pages);
    assert!(bytes <= reads * 16 * MAP_PAGE, "{bytes} bytes in {reads} reads");
    assert!(cached > reads, "{cached} pages from the scans' cache beside {reads} reads");
    pool.exit()?;
    drop(client);
    // then a client's scan of every tablet on a node started again, so its scans' cache holds nothing yet
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf).await?;
    let before = walks(&pool);
    let mut scan = client.scan(ItemScan::new()).start().await?;
    let mut rows = 0usize;
    while let Some(page) = scan.next_page().await {
        rows += page?.len();
    }
    drop(scan);
    let after = walks(&pool);
    assert_eq!(rows, 8_000);
    let (reads, bytes, cached) = map_read(&before, &after, WalkClass::Scan);
    // a few reads of each shard's runs for its every tablet, each one walk of the scan
    assert!(reads > 0, "the scan counted no read of its map");
    assert!(reads * 10 < TABLET_COUNT as u64, "{reads} reads of the map for {TABLET_COUNT} tablets");
    assert!(bytes <= reads * 16 * MAP_PAGE, "{bytes} bytes in {reads} reads");
    assert!(cached > reads, "{cached} pages from the scans' cache beside {reads} reads");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A scan's walks of one tablet each, asked in an order drawn from a seed as the bench's walk path asks them,
/// read their table's map no further than each tablet's own pages: each read at most the two pages a tablet
/// of a few partitions a shard lies across, where a read ahead past the tablet read sixteen for a next walk
/// that seldom came
/// ([O181](../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
#[tokio::test]
async fn a_scans_walk_of_one_tablet_reads_its_map_no_further_than_its_tablet() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = archived_items(&mut conf, 8_000).await?;
    // how many items each tablet holds, which its walk hands out
    let mut held: BTreeMap<u16, usize> = BTreeMap::new();
    for id in 0..8_000 {
        *held.entry(tablet_of(item(id, 1).get_partition_key()) as u16).or_default() += 1;
    }
    // a scan's walks of a quarter of the tablets, each walked whole before the next, in a seeded order
    CLASS.with(|asked| asked.set(WalkClass::Scan));
    let before = walks(&pool);
    let mut walked = 0usize;
    for tablet in seeded_tablets(0x0181).into_iter().take(TABLET_COUNT / 4) {
        let mut ask = WalkAsk::tablet(TableId::of("Item"), tablet);
        let mut found = 0usize;
        loop {
            let page = page(&pool, ask).unwrap_or_else(|refusal| panic!("a page was refused: {refusal:?}"));
            // every key inside its tablet
            for partition in &page.partitions {
                assert_eq!(tablet_of(partition.key), usize::from(tablet));
            }
            found += page.partitions.len();
            match page.next {
                Some(next) => ask.after = Some(next),
                None => break,
            }
        }
        assert_eq!(found, held.get(&tablet).copied().unwrap_or(0), "tablet {tablet}");
        walked += found;
    }
    let after = walks(&pool);
    CLASS.with(|asked| asked.set(WalkClass::Driver));
    assert!(walked > 0, "the walks found nothing");
    let (reads, bytes, cached) = map_read(&before, &after, WalkClass::Scan);
    // each read no more than the pages its tablet lies across
    assert!(reads > 0, "the walks counted no read of their map");
    assert!(
        bytes <= reads * 2 * MAP_PAGE,
        "{bytes} bytes in {reads} reads, {cached} pages from the scans' cache: more than two pages a read"
    );
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A client's scan of a few tablets reads their table's map through its own tablets' pages and no further:
/// each read at most the two pages tablets lying within a sixty-fourth of the key space span, where a read
/// ahead ran on sixteen pages past the last of them, every row handed out once
/// ([O181](../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
#[tokio::test]
async fn a_scan_of_a_few_tablets_reads_its_map_no_further_than_its_last() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    let (client, pool) = archived_items(&mut conf, 8_000).await?;
    // three tablets a thirty-second of the key space apart, and the items they hold
    let tablets: Vec<u16> = vec![0, 32, 64];
    let held = (0..8_000)
        .filter(|id| tablets.contains(&(tablet_of(item(*id, 1).get_partition_key()) as u16)))
        .count();
    // a client's scan of them, a page an executor over the ones it hosts
    let before = walks(&pool);
    let only: TabletSet = tablets.iter().copied().collect();
    let mut scan = client.scan(ItemScan::new()).tablets(only).start().await?;
    let mut keys = BTreeSet::new();
    while let Some(page) = scan.next_page().await {
        for row in page? {
            assert!(keys.insert(row.get_partition_key()), "a row handed out twice");
        }
    }
    drop(scan);
    let after = walks(&pool);
    assert!(held > 0, "the tablets hold no item");
    assert_eq!(keys.len(), held);
    let (reads, bytes, cached) = map_read(&before, &after, WalkClass::Scan);
    // each read no more than the pages its tablets lie across, never on past the last
    assert!(reads > 0, "the scan read nothing of the map");
    assert!(
        bytes <= reads * 2 * MAP_PAGE,
        "the scan read {bytes} bytes of the map in {reads} reads, {cached} pages cached: more than two pages a read"
    );
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A scan's reads of its table's map are paced by the device the map lies on, never by the device its archives
/// are on: a scan of a table whose archives are on another device takes every byte of its map's reads from its
/// maps' device's pace, and nothing else of it
/// ([item 445](../../docs/src/appendix/known-issues.md))
#[tokio::test]
async fn a_scans_map_reads_are_paced_by_the_device_the_map_lies_on() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // the archives on a device of their own, the maps on the test's
    let Some(archives) = utils::second_device_dir(&temp_dir) else {
        eprintln!("skipped: no directory on a second device beside {} (SHOAL_SECOND_DEVICE_DIR)", temp_dir.path().display());
        return Ok(());
    };
    // a map whose entries go to its runs every 512 partitions
    let mut conf = utils::build_config(&temp_dir);
    conf.storage.default.filesystem.map = ArchiveMapConf::default().delta_entries(512);
    conf.storage.default.filesystem.throughput_sensitive.path = archives.path().into();
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf.clone()).await?;
    let items: Vec<Item> = (0..8_000).map(|id| item(id, 1)).collect();
    insert_all(&client, items).await?;
    // a start compacts every table's intent logs, so after one every partition is in its map's runs
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf).await?;
    // each root's pace by the drive under it, as the node keys them (Resolved #549)
    let device = |path: &std::path::Path| utils::drive_of(path).expect("a root");
    let pace_of = |device: u64| pool.scan_paces().into_iter().find(|pace| pace.device() == device);
    let maps = pace_of(device(temp_dir.path())).expect("a pace of the device the maps lie on");
    let taken = |pace: &shoal::server::scans::TablePace| pace.idle_bytes() + pace.trickled_bytes();
    // walked in pages of sixty four as a scan's pages, which pace their reads
    let (before, maps_before) = (walks(&pool), taken(&maps));
    CLASS.with(|asked| asked.set(WalkClass::Scan));
    let walk = walk_tablets(&pool, "Item", every_tablet(), 64);
    CLASS.with(|asked| asked.set(WalkClass::Driver));
    let after = walks(&pool);
    assert_eq!(walk.partitions.len(), 8_000);
    // the map was read, and every byte of it was taken from its own device's pace, which nothing else took
    let map_bytes = after.scan.map_bytes - before.scan.map_bytes;
    assert!(map_bytes > 0, "the scan read nothing of its map");
    assert_eq!(taken(&maps) - maps_before, map_bytes, "the maps' device paced other bytes than the map's reads");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Partitions evicted to their archives are walked from the archives, and again after a restart
#[tokio::test]
async fn an_archived_tablet_walks_from_its_archives() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // every shard loop evicts what has been compacted, and the intent log rotates every 4 KiB
    let conf = utils::build_pressured_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf.clone()).await?;
    let items: Vec<Item> = (0..400).map(|id| item(id, 1)).collect();
    insert_all(&client, items.clone()).await?;
    let expected: BTreeMap<u64, Item> = items.iter().map(|row| (row.get_partition_key(), row.clone())).collect();
    // the rows are walked from their archives once they are evicted
    let walk = walk_until_archived(&pool, &expected);
    assert!(walk.archived > 0, "no partition was walked from an archive");
    pool.exit()?;
    drop(client);
    // and after a restart, from whatever the start left resident and the archives
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf).await?;
    let walk = walk_until_archived(&pool, &expected);
    assert!(walk.archived > 0, "no partition was walked from an archive after a restart");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Walk a table until none of its partitions is resident, checking every walk holds the same keys
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table
/// * `partitions` - How many partitions it holds
fn walk_until_evicted(pool: &ShoalPool<WalkDb>, table: &str, partitions: usize) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let walk = walk_tablets(pool, table, every_tablet(), 64);
        assert_eq!(walk.partitions.len(), partitions);
        if walk.resident == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "{table} never left memory: {} resident", walk.resident);
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A resident change shadows its archived copy: an update, a delete, and a sorted partition's
/// new rows and deleted rows over the rows its archive holds
#[tokio::test]
async fn resident_changes_shadow_their_archives() -> Result<(), TestError> {
    // a group's new row over its archive is let in blind, held alone in memory as the test reads it
    blind_entry_inserts();
    let temp_dir = utils::test_dir();
    // every shard loop evicts what has been compacted, and the intent log is the default's, so
    // what is written after the restart below stays in its log, resident, until the test ends
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf.clone()).await?;
    let items: Vec<Item> = (0..300).map(|id| item(id, 1)).collect();
    let entries: Vec<Entry> = (0..60).flat_map(|group| (0..4).map(move |seq| entry(group, seq))).collect();
    insert_all(&client, items.clone()).await?;
    insert_all(&client, entries.clone()).await?;
    let mut expected: BTreeMap<u64, Item> = items.iter().map(|row| (row.get_partition_key(), row.clone())).collect();
    // a start compacts every table's intent logs, so after one every row reaches its archive and
    // every shard loop evicts it
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf).await?;
    walk_until_evicted(&pool, "Item", 300);
    walk_until_evicted(&pool, "Entry", 60);
    // then change them: every third item rewritten, every seventh deleted
    let rewritten: Vec<Item> = (0..300).step_by(3).map(|id| item(id, 2)).collect();
    insert_all(&client, rewritten.clone()).await?;
    for row in rewritten {
        expected.insert(row.get_partition_key(), row);
    }
    for id in (0..300).step_by(7) {
        client.send_one(ItemDelete::new(id)).await?;
        expected.remove(&item(id, 1).get_partition_key());
    }
    // every third group gains a row it holds alone in memory, over the rows its archive holds -
    // a partition written before it was read - and the next third loses its first row, which a
    // delete reads the partition for
    let mut groups: BTreeMap<u64, Vec<Entry>> = BTreeMap::new();
    for row in &entries {
        groups.entry(row.get_partition_key()).or_default().push(row.clone());
    }
    for group in (0..60).step_by(3) {
        client.send_one(entry(group, 100)).await?;
        let rows = groups.get_mut(&entry(group, 0).get_partition_key()).expect("a group written");
        rows.push(entry(group, 100));
    }
    for group in (1..60).step_by(3) {
        client.send_one(EntryDelete::new(group, format!("{:06}", 0))).await?;
        let rows = groups.get_mut(&entry(group, 0).get_partition_key()).expect("a group written");
        rows.retain(|row| row.seq != format!("{:06}", 0));
    }
    // the walk reads every change, wherever it is held
    let walk = walk_tablets(&pool, "Item", every_tablet(), 16);
    let walked: BTreeMap<u64, Item> = walk
        .partitions
        .iter()
        .map(|partition| (partition.key, walked_unsorted::<Item>(&partition.bytes).expect("an item reads back")))
        .collect();
    assert_eq!(walked, expected);
    let walk = walk_tablets(&pool, "Entry", every_tablet(), 16);
    let walked: BTreeMap<u64, Vec<Entry>> = walk
        .partitions
        .iter()
        .map(|partition| {
            let rows = sorted_of!(Entry, partition);
            assert_eq!(partition.rows as usize, rows.len());
            (partition.key, rows)
        })
        .collect();
    assert_eq!(walked, groups);
    pool.exit()?;
    Ok(())
}

/// How many rotated intent logs of a table are still waiting for their merge under a node's storage, and how
/// many files its archive directory holds
///
/// A rotated log is named `-inactive-` until the merge that compacts it deletes it, so a table with none left
/// holds every row but its active log's in its archives.
///
/// # Arguments
///
/// * `root` - The node's storage root
/// * `table` - The table's directory name
fn waiting_logs_and_archives(root: &std::path::Path, table: &str) -> (usize, usize) {
    let (mut waiting, mut archives) = (0, 0);
    // every directory under the root, walked by hand
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            // a file of the table's own intent log or archive directory, never its map's intents under its archives
            let name_of = |path: Option<&std::path::Path>| {
                path.and_then(std::path::Path::file_name).and_then(|name| name.to_str()).unwrap_or("").to_owned()
            };
            let parent = path.parent();
            if name_of(parent.and_then(std::path::Path::parent)) != table {
                continue;
            }
            match name_of(parent).as_str() {
                "intents" if name_of(Some(&path)).contains("-inactive-") => waiting += 1,
                "archives" => archives += 1,
                _ => (),
            }
        }
    }
    (waiting, archives)
}

/// A sorted partition first written where its archive map holds nothing of its key is whole from its first
/// row, so once its merge archives it a walk hands it out from memory and reads no archive for it
/// ([O210](../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive))
///
/// Before O210 the copy said it might have rows on disk (`check_disk`) whatever the map said, so once its merge
/// archived it every walk read the archive and merged the copy over it, as if new rows over an archive not read.
#[tokio::test]
async fn fresh_sorted_partitions_walk_from_memory_once_merged() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // one shard, room for every row resident, and an intent log rotated every 4 KiB so the rows are merged as they
    // are written; the test map's delta of 256 entries holds every key, so its probe never answers a false maybe
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.memory = 1 << 30;
    conf.storage.default.filesystem.latency_sensitive.intent_log_size = 4 << 10;
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf).await?;
    // sixty groups of four new rows, then forty more after them so the sixty lie in rotated logs, a group a bundle
    let mut groups: BTreeMap<u64, Vec<Entry>> = BTreeMap::new();
    for group in 0..100 {
        let rows: Vec<Entry> = (0..4).map(|seq| entry(group, seq)).collect();
        insert_all(&client, rows.clone()).await?;
        groups.insert(entry(group, 0).get_partition_key(), rows);
    }
    // every rotated log merged into the archives, and some archive written
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (waiting, archives) = waiting_logs_and_archives(temp_dir.path(), "Entry");
        if waiting == 0 && archives > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "{waiting} rotated logs never merged, {archives} archive files");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // every group handed out whole from memory, and no archive read for any of them
    let walk = walk_tablets(&pool, "Entry", every_tablet(), 16);
    let walked: BTreeMap<u64, Vec<Entry>> = walk
        .partitions
        .iter()
        .map(|partition| (partition.key, sorted_of!(Entry, partition)))
        .collect();
    assert_eq!(walked, groups);
    assert_eq!(
        (walk.resident, walk.archived, walk.reads),
        (100, 0, 0),
        "the groups as (from memory, from an archive, archive reads)"
    );
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page holds no more than its bound of partitions or bytes, always one at least, and a walk
/// resumed from any cursor hands out the rest of the range
#[tokio::test]
async fn pages_are_bounded_and_resume_from_their_cursor() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<WalkDb>(&temp_dir).await?;
    // enough items that some tablet holds several, and one sorted partition far past a page's bytes
    let items: Vec<Item> = (0..12_000).map(|id| item(id, 1)).collect();
    insert_all(&client, items.clone()).await?;
    let big: Vec<Entry> = (0..2_000).map(|seq| entry(7, seq)).collect();
    insert_all(&client, big).await?;
    // the tablet holding the most items
    let mut per_tablet: HashMap<u16, usize> = HashMap::new();
    for row in &items {
        *per_tablet.entry(tablet_of(row.get_partition_key()) as u16).or_default() += 1;
    }
    let (&tablet, &held) = per_tablet.iter().max_by_key(|(_, held)| **held).expect("a tablet");
    assert!(held >= 5, "no tablet holds five items");
    // one page of all of it, against pages of one
    let whole = walk_tablets(&pool, "Item", std::iter::once(tablet), 10_000);
    assert_eq!(whole.pages, 1);
    assert_eq!(whole.partitions.len(), held);
    let ones = walk_tablets(&pool, "Item", std::iter::once(tablet), 1);
    assert_eq!(ones.pages, held + 1, "a page of one held more, or the last page was not empty");
    let keys = |walk: &Walk| walk.partitions.iter().map(|partition| partition.key).collect::<Vec<_>>();
    assert_eq!(keys(&ones), keys(&whole));
    // a page bounded at one byte holds one partition
    let mut ask = WalkAsk::tablet(TableId::of("Item"), tablet);
    ask.max_bytes = 1;
    let first = page(&pool, ask).expect("a page");
    assert_eq!(first.partitions.len(), 1);
    // resumed from the middle, the rest of the range and nothing before it
    let middle = keys(&whole)[held / 2];
    let mut ask = WalkAsk::tablet(TableId::of("Item"), tablet);
    ask.after = Some(middle);
    let rest = page(&pool, ask).expect("a page");
    assert_eq!(
        rest.partitions.iter().map(|partition| partition.key).collect::<Vec<_>>(),
        keys(&whole)[held / 2 + 1..].to_vec()
    );
    // a cursor at the range's end leaves nothing
    let (_, high) = tablet_range(tablet);
    let mut ask = WalkAsk::tablet(TableId::of("Item"), tablet);
    ask.after = Some(high);
    let done = page(&pool, ask).expect("a page");
    assert!(done.partitions.is_empty() && done.next.is_none());
    // a narrower range holds only its own keys
    let (low, _) = tablet_range(tablet);
    let cut = keys(&whole)[held / 2];
    let narrow = page(&pool, WalkAsk::range(TableId::of("Item"), tablet, (low, cut))).expect("a page");
    assert_eq!(
        narrow.partitions.iter().map(|partition| partition.key).collect::<Vec<_>>(),
        keys(&whole)[..=held / 2].to_vec()
    );
    // a sorted partition past the page's bytes is still handed out, alone
    let group = entry(7, 0).get_partition_key();
    let mut ask = WalkAsk::tablet(TableId::of("Entry"), tablet_of(group) as u16);
    ask.max_bytes = 1;
    ask.after = group.checked_sub(1);
    let alone = page(&pool, ask).expect("a page");
    assert_eq!(alone.partitions.len(), 1);
    assert_eq!(alone.partitions[0].key, group);
    assert_eq!(alone.partitions[0].rows, 2_000);
    pool.exit()?;
    Ok(())
}

/// While writes run between the pages, every partition live at the floor and never deleted is
/// handed out exactly once, none is handed out after its delete, and none older than its last
/// acknowledged write before its page was asked
#[tokio::test]
async fn the_floor_holds_while_writes_run() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // compactions and evictions run under the walk, so pages meet moved and evicted records
    let conf = utils::build_pressured_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf).await?;
    let initial: Vec<Item> = (0..3_000).map(|id| item(id, 1)).collect();
    insert_all(&client, initial.clone()).await?;
    // what each id was last acknowledged at, and when each was deleted
    let mut acked: HashMap<u64, u64> = initial.iter().map(|row| (row.id, 1)).collect();
    let mut deleted: HashMap<u64, usize> = HashMap::new();
    let key_of = |id: u64| item(id, 0).get_partition_key();
    let by_key: HashMap<u64, u64> = (0..4_000).map(|id| (key_of(id), id)).collect();
    // the first quarter of the tablets, a page of three at a time
    let tablets = 0..(TABLET_COUNT as u16 / 4);
    let mut seen: HashMap<u64, usize> = HashMap::new();
    let mut pages = 0usize;
    let mut next_id = 3_000u64;
    let mut round = 1u64;
    for tablet in tablets.clone() {
        let mut ask = WalkAsk::tablet(TableId::of("Item"), tablet);
        ask.limit = 3;
        loop {
            // the versions acknowledged before this page is asked
            let before = acked.clone();
            let walked = page(&pool, ask).unwrap_or_else(|refusal| panic!("a page was refused: {refusal:?}"));
            pages += 1;
            for partition in &walked.partitions {
                let row = walked_unsorted::<Item>(&partition.bytes).expect("an item reads back");
                let id = by_key[&partition.key];
                assert_eq!(row.id, id);
                // once, and never after its delete
                assert!(seen.insert(id, pages).is_none(), "item {id} handed out twice");
                assert!(!deleted.get(&id).is_some_and(|at| *at < pages), "item {id} handed out after its delete");
                // never older than what was acknowledged before its page
                let floor = before.get(&id).copied().unwrap_or(0);
                assert!(row.version >= floor, "item {id} at {} below {floor}", row.version);
            }
            // writes between the pages: rewrites, deletes and new items, every fourth page
            if pages % 4 == 0 {
                round += 1;
                let mut bundle = client.query();
                for id in (pages as u64 * 7..pages as u64 * 7 + 10).map(|id| id % 3_000) {
                    if !deleted.contains_key(&id) {
                        bundle = bundle.add(item(id, round));
                        acked.insert(id, round);
                    }
                }
                for _ in 0..3 {
                    bundle = bundle.add(item(next_id, 1));
                    acked.insert(next_id, 1);
                    next_id += 1;
                }
                let mut answers = client.send(bundle).await?;
                while let Some(answer) = answers.next().await? {
                    assert!(answer.error().is_none(), "a write failed");
                }
                for id in (pages as u64 * 13..pages as u64 * 13 + 3).map(|id| id % 3_000) {
                    if deleted.contains_key(&id) {
                        continue;
                    }
                    client.send_one(ItemDelete::new(id)).await?;
                    deleted.insert(id, pages);
                    acked.remove(&id);
                }
            }
            match walked.next {
                Some(next) => ask.after = Some(next),
                None => break,
            }
        }
    }
    // every item of these tablets live at the floor and never deleted was handed out
    let walked_tablets: BTreeSet<u16> = tablets.collect();
    for row in &initial {
        let tablet = tablet_of(row.get_partition_key()) as u16;
        if walked_tablets.contains(&tablet) && !deleted.contains_key(&row.id) {
            assert!(seen.contains_key(&row.id), "item {} was live throughout and never handed out", row.id);
        }
    }
    assert!(pages > 1_000, "{pages} pages");
    pool.exit()?;
    Ok(())
}

/// Send an admin walk through a client and read what it came back as
///
/// # Arguments
///
/// * `client` - The client
/// * `kind` - The request, a walk
async fn admin_walk(client: &Shoal<WalkDbClient>, kind: AdminKind) -> Result<WalkAnswer, (ErrorCode, String)> {
    let request = AdminRequest {
        op: Uuid::new_v4(),
        expected_version: 0,
        kind,
    };
    let response = client.admin(&request).await.map_err(|error| (ErrorCode::Unknown, format!("{error:?}")))?;
    match response.outcome {
        Ok(AdminOutcome::Read(json)) => Ok(serde_json::from_value(json).expect("a walk's answer")),
        Ok(other) => Err((ErrorCode::Unknown, format!("{other:?}"))),
        Err(error) => Err((error.code(), error.msg)),
    }
}

/// A walk with every bound left to its default
///
/// # Arguments
///
/// * `table` - The table
/// * `tablet` - The tablet
fn walk_kind(table: &str, tablet: u16) -> AdminKind {
    walk_bounded(table, tablet, None, None)
}

/// A walk with its low key or its limit set, every other bound left to its default
///
/// # Arguments
///
/// * `table` - The table
/// * `tablet` - The tablet
/// * `low` - The first key of the range, if set
/// * `limit` - The most partitions a page holds, if set
fn walk_bounded(table: &str, tablet: u16, low: Option<u64>, limit: Option<u32>) -> AdminKind {
    AdminKind::Walk {
        table: table.to_string(),
        tablet,
        low,
        high: None,
        after: None,
        limit,
        bytes: None,
        at_least: None,
        class: None,
        fields: None,
    }
}

/// A standalone node answers a walk as an admin read, the same keys the seam hands out, and
/// refuses by name what is not a walk of one of its tablets
#[tokio::test]
async fn a_standalone_node_answers_a_walk_and_refuses_what_is_not_one() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<WalkDb>(&temp_dir).await?;
    let items: Vec<Item> = (0..2_000).map(|id| item(id, 1)).collect();
    insert_all(&client, items.clone()).await?;
    // every tablet's answer is the seam's
    let mut keys = 0;
    for tablet in every_tablet().step_by(64) {
        let answer = admin_walk(&client, walk_kind("Item", tablet)).await.expect("a walk is answered");
        let seam = page(&pool, WalkAsk::tablet(TableId::of("Item"), tablet)).expect("a page");
        assert_eq!(answer.keys, seam.partitions.iter().map(|partition| partition.key).collect::<Vec<_>>());
        assert_eq!(answer.table, "Item");
        assert!(answer.rows.iter().all(|rows| *rows == 1));
        assert_eq!(answer.boundary, None, "a standalone node has no applied index");
        assert_eq!(answer.next, None);
        keys += answer.keys.len();
    }
    assert!(keys > 0);
    // a tablet past the twelve bits, a range outside the tablet, a table the schema does not
    // have and a page of no partitions are each refused by name
    let refused = |result: Result<WalkAnswer, (ErrorCode, String)>| result.expect_err("refused").0;
    assert_eq!(refused(admin_walk(&client, walk_kind("Item", 4096)).await), ErrorCode::InvalidRequest);
    let outside = walk_bounded("Item", 1, Some(tablet_range(2).0), None);
    assert_eq!(refused(admin_walk(&client, outside).await), ErrorCode::InvalidRequest);
    assert_eq!(refused(admin_walk(&client, walk_kind("Nothing", 1)).await), ErrorCode::UnknownOperation);
    let empty = walk_bounded("Item", 1, None, Some(0));
    assert_eq!(refused(admin_walk(&client, empty).await), ErrorCode::InvalidRequest);
    pool.exit()?;
    Ok(())
}

/// A standalone node names no admins, so an authenticated principal may not walk it
#[tokio::test]
async fn a_walk_needs_no_principal_on_a_standalone_node() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = utils::build_auth_config(&temp_dir, "walker", "walker-password");
    let mut pool = ShoalPool::<WalkDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?;
    let client =
        Shoal::<WalkDbClient>::with_credentials(&addr.to_string(), Credentials::scram("walker", "walker-password")).await?;
    let refusal = admin_walk(&client, walk_kind("Item", 0)).await.expect_err("an authenticated walk was answered");
    assert_eq!(refusal.0, ErrorCode::Unauthorized, "{}", refusal.1);
    // the seam a driver uses holds no principal and is answered
    assert!(page(&pool, WalkAsk::tablet(TableId::of("Item"), 0)).is_ok());
    pool.exit()?;
    Ok(())
}

/// Let the entries' inserts into an evicted partition in without its read, the layout of new rows over an archive
/// not yet read the tests below make, as every insert made before item 453 and a cluster below wire 26 still makes
/// ([item 453](../../docs/src/appendix/resolved/key-named-for-every-table.md))
///
/// Process-wide but for the entries' table alone, which every test of this binary that writes into an evicted
/// partition wants so, and which no other test of it writes but into new partitions, where it changes nothing.
fn blind_entry_inserts() {
    shoal::server::faults::blind_sorted_inserts(TableId::of("Entry").0, true);
}

/// Sixty groups of four entries archived and evicted by a restart, then one more row in each of the
/// first twenty: a sorted partition written before it was read, held alone in memory over its archive
///
/// Every group's other rows are in its archive, so the table holds 260 rows: 240 archived and twenty
/// held as overlays over them (`check_disk`), item 241's first layout.
///
/// # Arguments
///
/// * `conf` - The node's config, kept for the restarts a test makes after
async fn partly_read_entries(conf: &shoal::server::conf::Conf) -> Result<(Shoal<WalkDbClient>, ShoalPool<WalkDb>), TestError> {
    // an insert into an evicted partition is read first since item 453, so the entries' are let in blind, as they
    // were before it and a cluster below wire 26 still lets them
    blind_entry_inserts();
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf.clone()).await?;
    // sixty groups of four rows, archived and evicted by a restart
    let entries: Vec<Entry> = (0..60).flat_map(|group| (0..4).map(move |seq| entry(group, seq))).collect();
    insert_all(&client, entries).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf.clone()).await?;
    walk_until_evicted(&pool, "Entry", 60);
    // one more row in each of twenty groups, each held alone in memory over its archive
    for group in 0..20 {
        client.send_one(entry(group, 100)).await?;
    }
    Ok((client, pool))
}

/// Read some entry groups whole through the client, which merges each partly read one over its
/// archive as every read does, and say how many rows came back
///
/// # Arguments
///
/// * `client` - The client
/// * `groups` - The groups
async fn read_groups(client: &Shoal<WalkDbClient>, groups: std::ops::Range<u64>) -> Result<usize, TestError> {
    // every group at once
    let mut answers = client.send(client.query().add(EntryGet::new(groups.collect()))).await?;
    // every row each answer carried
    let mut rows = 0;
    while let Some(answer) = answers.next().await? {
        if let Some(found) = answer.access::<Entry>()? {
            rows += found.len();
        }
    }
    Ok(rows)
}

/// The entry table's digest on a node: its rows and the hash of them, each summed over the shards
///
/// A shard's digest is the sum of its rows' hashes, so the node's is the sum of its shards'.
///
/// # Arguments
///
/// * `pool` - The node
fn digest_entries(pool: &ShoalPool<WalkDb>) -> Result<(u64, u64), TestError> {
    let answers = pool.replication_verb(shoal::server::replication::ReplicationVerb::Digest {
        table: TableId::of("Entry"),
    })?;
    // every shard's rows and hash, summed
    let mut digest = (0u64, 0u64);
    for answer in answers {
        let answer = answer.expect("a shard digests");
        digest.0 += answer["rows"].as_u64().unwrap_or(0);
        digest.1 = digest.1.wrapping_add(answer["hash"].as_u64().unwrap_or(0));
    }
    Ok(digest)
}

/// One shard's canonical cut of the entry table, as a test reads it
#[derive(Debug, Clone, Copy)]
struct EntryCut {
    /// How many live rows the cut found
    rows: u64,
    /// The canonical digest
    digest: u64,
    /// How many resident partitions were folded over their archives
    overlays: u64,
}

/// Every shard's canonical cut of every tablet of the entry table, in shard order
///
/// # Arguments
///
/// * `pool` - The node
fn cut_entries(pool: &ShoalPool<WalkDb>) -> Result<Vec<EntryCut>, TestError> {
    let answers = pool.replication_verb(shoal::server::replication::ReplicationVerb::Cut {
        table: TableId::of("Entry"),
        tablets: every_tablet().collect(),
    })?;
    // each shard's report, every record of it verified
    let mut cuts = Vec::with_capacity(answers.len());
    for answer in answers {
        let answer = answer.expect("a shard takes and reads its cut");
        assert_eq!(answer["integrity"], serde_json::json!("Verified"), "{answer}");
        cuts.push(EntryCut {
            rows: answer["rows"].as_u64().unwrap_or(0),
            digest: answer["digest"].as_u64().unwrap_or(0),
            overlays: answer["overlays"].as_u64().unwrap_or(0),
        });
    }
    Ok(cuts)
}

/// Each shard's rows and digest of a node's cuts, which every layout of the same rows agrees on
///
/// # Arguments
///
/// * `cuts` - The cuts, in shard order
fn rows_and_digests(cuts: &[EntryCut]) -> Vec<(u64, u64)> {
    cuts.iter().map(|cut| (cut.rows, cut.digest)).collect()
}

/// A sorted partition written before it was read is digested with its archived rows
///
/// Item 241: a sorted partition a write starts before its archive is read holds only its new rows
/// (`check_disk`), and the digest took a resident partition as the whole of it, so it left its
/// archived rows out. The walk merges such a partition over its archive, which is how this was found
/// ([F87](../../docs/src/features/tablet-walk.md)). The same rows digest the same held as overlays,
/// merged by a read, and archived and evicted by a restart
/// ([Resolved #241](../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)).
#[tokio::test]
async fn a_partly_read_sorted_partition_is_digested_whole() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = partly_read_entries(&conf).await?;
    // the walk counts every row the table holds
    let walk = walk_tablets(&pool, "Entry", every_tablet(), 64);
    let walked: u64 = walk.partitions.iter().map(|partition| u64::from(partition.rows)).sum();
    assert_eq!(walked, 260);
    // and so does the digest, with twenty partitions held as overlays over their archives
    let overlaid = digest_entries(&pool)?;
    assert_eq!(overlaid.0, 260, "the digest left out the archived rows of partly read partitions");
    // a read merges each over its archive, and the same rows digest the same
    assert_eq!(read_groups(&client, 0..20).await?, 100);
    assert_eq!(digest_entries(&pool)?, overlaid, "the merged partitions digest apart from their overlays");
    // and again once a restart has archived every row and evicted every partition
    pool.exit()?;
    drop(client);
    let (_client, pool) = utils::start_with_conf::<WalkDb>(conf).await?;
    walk_until_evicted(&pool, "Entry", 60);
    assert_eq!(digest_entries(&pool)?, overlaid, "the archived partitions digest apart from their overlays");
    pool.exit()?;
    Ok(())
}

/// A sorted partition written before it was read is cut with its archived rows
///
/// Item 241's other half: the scrub's canonical cut took a resident partition as the whole of it and
/// left its key out of the archived half, so two copies holding the same rows hashed apart whenever
/// one held such a partition and the other had merged or evicted it. Each shard's cut of the same
/// rows is one digest held as overlays, merged by a read, and archived and evicted by a restart, and
/// the first is the one whose twenty partitions were folded over their archives
/// ([Resolved #241](../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)).
#[tokio::test]
async fn a_partly_read_sorted_partition_is_cut_whole() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = partly_read_entries(&conf).await?;
    // every shard's cut, with twenty partitions held as overlays over their archives
    let overlaid = cut_entries(&pool)?;
    let rows: u64 = overlaid.iter().map(|cut| cut.rows).sum();
    assert_eq!(rows, 260, "the cut left out the archived rows of partly read partitions");
    // a read merges each over its archive, and every shard cuts the same rows to the same digest
    assert_eq!(read_groups(&client, 0..20).await?, 100);
    let merged = cut_entries(&pool)?;
    assert_eq!(rows_and_digests(&merged), rows_and_digests(&overlaid), "the merged partitions cut apart from their overlays");
    // and again once a restart has archived every row and evicted every partition
    pool.exit()?;
    drop(client);
    let (_client, pool) = utils::start_with_conf::<WalkDb>(conf).await?;
    walk_until_evicted(&pool, "Entry", 60);
    let archived = cut_entries(&pool)?;
    assert_eq!(rows_and_digests(&archived), rows_and_digests(&overlaid), "the archived partitions cut apart from their overlays");
    // the overlays were folded over their archives, and nothing was folded once they were read
    let folded = |cuts: &[EntryCut]| cuts.iter().map(|cut| cut.overlays).sum::<u64>();
    assert_eq!(folded(&overlaid), 20);
    assert_eq!((folded(&merged), folded(&archived)), (0, 0));
    pool.exit()?;
    Ok(())
}

/// A driver's page reads on the rebuilt walk: its resident partitions planned on the loop and
/// encoded in steps, its archived ones read in runs ahead of its merge, and every partition what a
/// page captured whole hands out. Every walk test above asks its pages so, and its
/// `_captured_whole` twin as a backup's archive still does
/// ([W5](../../docs/src/future-work/scans/tablet-reader.md#acceptance-tests), M23)
#[tokio::test]
async fn every_walk_test_passes_on_the_rebuilt_engine() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // every shard loop evicts what has been compacted, and the intent log is the default's, so
    // what is written after the restart below stays in its log, resident, until the test ends
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf.clone()).await?;
    // four hundred items of tablet zero alone, so its archived records lie together
    let ids: Vec<u64> = (0..u64::MAX)
        .filter(|id| tablet_of(item(*id, 1).get_partition_key()) == 0)
        .take(400)
        .collect();
    insert_all(&client, ids.iter().map(|id| item(*id, 1)).collect()).await?;
    // a start compacts every table's intent logs, so after one every row is archived and evicted
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<WalkDb>(conf).await?;
    walk_until_evicted(&pool, "Item", ids.len());
    // a tenth of them rewritten, resident beside the archived rest
    insert_all(&client, ids.iter().step_by(10).map(|id| item(*id, 2)).collect()).await?;
    // a driver's walk of the tablet on the rebuilt walk, and the same walk captured whole
    let planned = walk_tablets(&pool, "Item", std::iter::once(0), 1000);
    CAPTURED.with(|captured| captured.set(true));
    let whole = walk_tablets(&pool, "Item", std::iter::once(0), 1000);
    CAPTURED.with(|captured| captured.set(false));
    // the same partitions, each with the same rows and bytes
    let pairs = |walk: &Walk| -> Vec<(u64, u32, Vec<u8>)> {
        walk.partitions
            .iter()
            .map(|partition| (partition.key, partition.rows, partition.bytes.clone()))
            .collect()
    };
    assert_eq!(planned.partitions.len(), ids.len());
    assert_eq!(pairs(&planned), pairs(&whole));
    // the rebuilt walk planned every rewritten partition and encoded them several to a step, at most
    // 64 a step ([F137](../../docs/src/features/encode-steps-together.md)), and read its archived
    // ones several records a read
    assert_eq!(planned.planned as usize, ids.len().div_ceil(10), "{} planned", planned.planned);
    assert!(
        planned.encode_steps < planned.planned && planned.encode_steps >= planned.planned.div_ceil(64),
        "{} encode steps for {} planned partitions",
        planned.encode_steps,
        planned.planned
    );
    assert!(
        planned.reads < u64::from(planned.archived),
        "{} reads for {} archived partitions",
        planned.reads,
        planned.archived
    );
    // and the walk captured whole planned nothing and read each archived partition alone
    assert_eq!((whole.planned, whole.encode_steps), (0, 0));
    assert_eq!(whole.reads, u64::from(whole.archived));
    pool.exit()?;
    Ok(())
}

/// [`every_kind_of_table_walks_in_key_order`] with every page a scan's (F117)
#[test]
fn every_kind_of_table_walks_in_key_order_as_a_scan() {
    as_scan(every_kind_of_table_walks_in_key_order);
}

/// [`an_archived_tablet_walks_from_its_archives`] with every page a scan's (F117)
#[test]
fn an_archived_tablet_walks_from_its_archives_as_a_scan() {
    as_scan(an_archived_tablet_walks_from_its_archives);
}

/// [`resident_changes_shadow_their_archives`] with every page a scan's (F117)
#[test]
fn resident_changes_shadow_their_archives_as_a_scan() {
    as_scan(resident_changes_shadow_their_archives);
}

/// [`fresh_sorted_partitions_walk_from_memory_once_merged`] with every page a scan's (F117, O210)
#[test]
fn fresh_sorted_partitions_walk_from_memory_once_merged_as_a_scan() {
    as_scan(fresh_sorted_partitions_walk_from_memory_once_merged);
}

/// [`pages_are_bounded_and_resume_from_their_cursor`] with every page a scan's (F117)
#[test]
fn pages_are_bounded_and_resume_from_their_cursor_as_a_scan() {
    as_scan(pages_are_bounded_and_resume_from_their_cursor);
}

/// [`the_floor_holds_while_writes_run`] with every page a scan's (F117): its pages captured from
/// the loop's second inbox while the writes keep the main one busy
#[test]
fn the_floor_holds_while_writes_run_as_a_scan() {
    as_scan(the_floor_holds_while_writes_run);
}

/// [`every_kind_of_table_walks_in_key_order`] with every page captured whole, as a backup's archive
/// asks its pages (M23)
#[test]
fn every_kind_of_table_walks_in_key_order_captured_whole() {
    captured_whole(every_kind_of_table_walks_in_key_order);
}

/// [`an_archived_tablet_walks_from_its_archives`] with every page captured whole (M23)
#[test]
fn an_archived_tablet_walks_from_its_archives_captured_whole() {
    captured_whole(an_archived_tablet_walks_from_its_archives);
}

/// [`resident_changes_shadow_their_archives`] with every page captured whole (M23)
#[test]
fn resident_changes_shadow_their_archives_captured_whole() {
    captured_whole(resident_changes_shadow_their_archives);
}

/// [`pages_are_bounded_and_resume_from_their_cursor`] with every page captured whole (M23)
#[test]
fn pages_are_bounded_and_resume_from_their_cursor_captured_whole() {
    captured_whole(pages_are_bounded_and_resume_from_their_cursor);
}

/// [`the_floor_holds_while_writes_run`] with every page captured whole (M23)
#[test]
fn the_floor_holds_while_writes_run_captured_whole() {
    captured_whole(the_floor_holds_while_writes_run);
}
