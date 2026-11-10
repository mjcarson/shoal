//! Integration tests for a scan's page over a shard's tablets (F141)
//!
//! A scan's page names the tablets of a table still to be read, and the executor hosting the
//! lowest of them reads its own in ascending order until a bound is met
//! ([F141](../../docs/src/features/scan-pages-over-tablets.md)). These drive pages on a standalone
//! node through the in-process seam, as a client's driver will drive them over the wire: every
//! unfinished tablet asked, the answer held to the page that asked it, and the scan's progress
//! taken from the one key the answer names.
//!
//! Some of them hold a class's reads, which is process wide, so every test takes a turn.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::faults;
use shoal::server::shard::scan::{ScanAsk, ScanRead};
use shoal::shared::identity::TableId;
use shoal::shared::placement::{tablet_of, tablet_range, TABLET_COUNT};
use shoal::shared::protocol::admin::WalkClass;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::scan::{
    ScanBody, ScanCursor, ScanEnded, ScanPage, ScanTarget, TabletSet, SCAN_MAX_ANSWER_BYTES,
};
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::FileSystem;
use shoal::tables::walk::{walked_rows, walked_unsorted};
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use uuid::Uuid;

mod utils;

use utils::TestError;

/// A row of an unsorted table
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PageDb")]
pub struct Item {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A row of a sorted table
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PageDb")]
pub struct Entry {
    /// The partition key
    #[shoal(partition)]
    pub group: u64,
    /// The sort key
    #[shoal(sort)]
    pub seq: u64,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A table nothing is ever written to
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PageDb")]
pub struct Blank {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
}

/// A schema of an unsorted table, a sorted one and one left empty
#[db]
pub struct PageDb {
    /// The unsorted table
    pub items: PersistentUnsortedTable<Item, FileSystem>,
    /// The sorted table
    pub entries: PersistentSortedTable<Entry, FileSystem>,
    /// The table left empty
    pub blanks: PersistentUnsortedTable<Blank, FileSystem>,
}

/// The lock every test takes a turn by, since a hold of a class's reads is process wide
static SERIAL: Mutex<()> = Mutex::new(());

/// Take a turn, with no hold left over from a test that failed inside one
fn turn() -> MutexGuard<'static, ()> {
    let guard = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    for table in ["Item", "Entry", "Blank"] {
        faults::hold_walk_reads(TableId::of(table).0, WalkClass::Scan, false);
    }
    guard
}

/// An item
///
/// # Arguments
///
/// * `id` - The item
fn item(id: u64) -> Item {
    Item {
        id,
        body: format!("item {id} {}", "x".repeat((id % 64) as usize)),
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
        seq,
        body: format!("entry {group}/{seq}"),
    }
}

/// Insert items through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The items
async fn insert_items(client: &Shoal<PageDbClient>, rows: &[Item]) -> Result<(), TestError> {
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

/// Insert entries through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The entries
async fn insert_entries(client: &Shoal<PageDbClient>, rows: &[Entry]) -> Result<(), TestError> {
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

/// A scan as a client holds it between pages: the tablets left and where each part read one stands
struct Scan {
    /// The table
    table: TableId,
    /// The scan's identity
    id: Uuid,
    /// The tablets not finished
    unfinished: TabletSet,
    /// A cursor for each tablet left part way
    cursors: BTreeMap<u16, ScanCursor>,
    /// The rows a page may hand out, or zero for the default
    rows: u32,
    /// The bytes a page's answer may reach, or zero for the default
    answer_bytes: u32,
}

/// What one page of a scan came to, as a test reads it
struct Paged {
    /// The frame the page was asked by
    asked: ScanPage,
    /// What the node read
    read: ScanRead,
}

impl Scan {
    /// A scan of a whole table at a page's default bounds
    ///
    /// # Arguments
    ///
    /// * `table` - The table's name
    fn of(table: &str) -> Self {
        Scan {
            table: TableId::of(table),
            id: Uuid::now_v7(),
            unfinished: TabletSet::all(),
            cursors: BTreeMap::new(),
            rows: 0,
            answer_bytes: 0,
        }
    }

    /// The frame the scan's next page is asked by: every tablet left, and every cursor
    fn frame(&self) -> ScanPage {
        ScanPage {
            page: Uuid::now_v7(),
            scan: self.id,
            target: self.table.0,
            fingerprint: 0,
            layout: 0,
            kind: ScanTarget::Table,
            level: None,
            body: ScanBody::Rows,
            tablet_bits: 12,
            groups: false,
            rows: self.rows,
            answer_bytes: self.answer_bytes,
            work: 0,
            deadline_ms: 0,
            tablets: self.unfinished.clone(),
            cursors: self.cursors.values().cloned().collect(),
            floors: Vec::new(),
            spec: Vec::new(),
        }
    }

    /// Ask the scan's next page and take its progress, as a client's driver does
    ///
    /// The frame goes through its own encoder and decoder, and the answer is held to it before
    /// anything of it is used.
    ///
    /// # Arguments
    ///
    /// * `pool` - The node
    fn page(&mut self, pool: &ShoalPool<PageDb>) -> Paged {
        let asked = self.frame();
        asked.encode(1 << 20).expect("a frame a client may send");
        assert_eq!(asked.refusal(), None);
        let read = pool
            .scan_page(ScanAsk::of_page(&asked))
            .expect("a shard answered")
            .expect("the page was read");
        self.took(&asked, &read);
        Paged { asked, read }
    }

    /// Take a page's progress: its finished tablets leave the scan, and the tablet it stopped in
    /// keeps a cursor
    ///
    /// # Arguments
    ///
    /// * `asked` - The frame the page was asked by
    /// * `read` - What the node read
    fn took(&mut self, asked: &ScanPage, read: &ScanRead) {
        // the answer the page is, held to its page as a client holds it
        let answer = read.answer(asked, 0, 0);
        assert_eq!(answer.check_against(asked, u64::from(SCAN_MAX_ANSWER_BYTES)), Ok(()));
        for tablet in answer.finished(asked).iter() {
            self.unfinished.remove(tablet);
            self.cursors.remove(&tablet);
        }
        if let Some(cursor) = answer.cursor() {
            assert!(self.unfinished.contains(cursor.tablet()));
            self.cursors.insert(cursor.tablet(), cursor);
        }
    }

    /// Whether every tablet is finished
    fn done(&self) -> bool {
        self.unfinished.is_empty()
    }
}

/// Hold one page to what every page is: its partitions ascend, lie in tablets it was asked and
/// did not refuse, at or past its cursors and never past `reached`, and it moved
///
/// Returns the keys it handed out, in order.
///
/// # Arguments
///
/// * `paged` - The page
fn held(paged: &Paged) -> Vec<u64> {
    let Paged { asked, read } = paged;
    let keys: Vec<u64> = read.partitions.iter().map(|partition| partition.key).collect();
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]), "a page's keys do not ascend");
    for key in &keys {
        // truncation cannot happen: a tablet is twelve bits
        #[allow(clippy::cast_possible_truncation)]
        let tablet = tablet_of(*key) as u16;
        assert!(asked.tablets.contains(tablet), "a key of a tablet the page did not ask");
        assert!(!read.refusals.iter().any(|refusal| refusal.tablet == tablet));
        if let Some(cursor) = asked.cursor_of(tablet) {
            assert!(*key > cursor.key, "a key at or before its tablet's cursor");
        }
        assert!(read.reached.is_some_and(|reached| *key <= reached), "a key past reached");
    }
    // refusals ascend, each a tablet the page asked
    assert!(read.refusals.windows(2).all(|pair| pair[0].tablet < pair[1].tablet));
    assert!(read.refusals.iter().all(|refusal| asked.tablets.contains(refusal.tablet)));
    assert_eq!(read.rows, read.partitions.iter().map(|partition| u64::from(partition.rows)).sum::<u64>());
    keys
}

/// Scan a whole table, every page held, and return each key handed out with the page it was in
///
/// # Arguments
///
/// * `pool` - The node
/// * `scan` - The scan, as it starts
fn scan_whole(pool: &ShoalPool<PageDb>, mut scan: Scan) -> (Vec<u64>, Vec<Paged>) {
    let mut keys = Vec::new();
    let mut pages = Vec::new();
    while !scan.done() {
        let before = scan.unfinished.len() + scan.cursors.len();
        let before_cursors: Vec<ScanCursor> = scan.cursors.values().cloned().collect();
        let paged = scan.page(pool);
        keys.extend(held(&paged));
        // every page moves its scan: a tablet finished, or a cursor moved
        let after_cursors: Vec<ScanCursor> = scan.cursors.values().cloned().collect();
        assert!(
            scan.unfinished.len() + scan.cursors.len() != before || before_cursors != after_cursors,
            "a page moved nothing"
        );
        pages.push(paged);
        assert!(pages.len() < 100_000, "the scan never ended");
    }
    (keys, pages)
}

/// The keys of some items, as a scan hands them out: each once, whatever order its pages came in
///
/// # Arguments
///
/// * `rows` - The items
fn keys_of(rows: &[Item]) -> BTreeSet<u64> {
    rows.iter().map(PartitionKeySupport::get_partition_key).collect()
}

/// Every item a scan's pages handed out, read back from its partitions
///
/// # Arguments
///
/// * `pages` - The pages
fn items_of(pages: &[Paged]) -> Vec<Item> {
    pages
        .iter()
        .flat_map(|paged| paged.read.partitions.iter())
        .map(|partition| walked_unsorted::<Item>(&partition.bytes).expect("an item reads back"))
        .collect()
}

/// Wait until a table's rows have all left memory, so a scan reads them from their archives
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table
fn until_archived(pool: &ShoalPool<PageDb>, table: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, pages) = scan_whole(pool, Scan::of(table));
        let from_memory: u64 = pages.iter().map(|paged| paged.read.from_memory).sum();
        if from_memory == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "{table} never left memory");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A page reads its executor's tablets in ascending order until a bound is met, refuses the
/// tablets another executor hosts by name, and a scan of such pages hands every row out once
#[tokio::test]
async fn a_page_reads_its_shards_tablets_in_order_until_a_bound() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<PageDb>(&temp_dir).await?;
    let items: Vec<Item> = (0..900).map(item).collect();
    insert_items(&client, &items).await?;
    // pages of fifty rows: a page crosses many tablets, and ends at its rows
    let mut scan = Scan::of("Item");
    scan.rows = 50;
    let (keys, pages) = scan_whole(&pool, scan);
    assert_eq!(keys.len(), items.len(), "a row was handed out twice or not at all");
    assert_eq!(keys.iter().copied().collect::<BTreeSet<u64>>(), keys_of(&items));
    let mut read_back = items_of(&pages);
    read_back.sort_by_key(|row| row.id);
    assert_eq!(read_back, items);
    // the first page asked every tablet: its executor read its own and refused the other's
    let first = &pages[0];
    assert_eq!(first.read.refusals.len(), TABLET_COUNT / 2);
    assert!(first.read.refusals.iter().all(|refusal| refusal.code == ErrorCode::HostedElsewhere));
    assert_eq!(first.read.ended, ScanEnded::Rows);
    assert_eq!(first.read.partitions.len(), 50);
    assert!(first.read.tablets_read > 1, "a page of fifty rows read one tablet");
    // every page but a stream's last ended at its rows, and none handed out more
    assert!(pages.iter().all(|paged| paged.read.partitions.len() <= 50));
    let ended_tablets = pages.iter().filter(|paged| paged.read.ended == ScanEnded::Tablets).count();
    assert_eq!(ended_tablets, 2, "each executor's stream ends at its tablets once");
    assert!(pages
        .iter()
        .all(|paged| matches!(paged.read.ended, ScanEnded::Rows | ScanEnded::Tablets)));
    // a page bounded by its answer's bytes ends at them, having passed them by a row at most
    let mut scan = Scan::of("Item");
    scan.answer_bytes = 4096;
    let (keys, pages) = scan_whole(&pool, scan);
    assert_eq!(keys.len(), items.len());
    assert!(pages.iter().any(|paged| paged.read.ended == ScanEnded::AnswerBytes));
    assert!(pages.iter().all(|paged| paged.read.bytes < 4096 + 512), "a page passed its bytes");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// How far a page got is one key: every tablet below it that was not refused is finished, its
/// own when the key is its last, and the next page starts past it and hands out nothing before it
#[tokio::test]
async fn a_page_covers_its_tablets_as_one_ascending_position() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<PageDb>(&temp_dir).await?;
    let items: Vec<Item> = (0..600).map(item).collect();
    insert_items(&client, &items).await?;
    let all = keys_of(&items);
    let mut scan = Scan::of("Item");
    scan.rows = 40;
    let mut handed = BTreeSet::new();
    let mut pages = 0;
    while !scan.done() {
        let was_unfinished = scan.unfinished.clone();
        let paged = scan.page(&pool);
        let keys = held(&paged);
        let reached = paged.read.reached.expect("every page of this table covers a key");
        // truncation cannot happen: a tablet is twelve bits
        #[allow(clippy::cast_possible_truncation)]
        let at = tablet_of(reached) as u16;
        let refused: BTreeSet<u16> = paged.read.refusals.iter().map(|refusal| refusal.tablet).collect();
        // every key of a tablet the page read that lies at or below `reached` was handed out by
        // this page or one before it: nothing below a page's position is left behind
        for key in &all {
            #[allow(clippy::cast_possible_truncation)]
            let tablet = tablet_of(*key) as u16;
            if was_unfinished.contains(tablet) && !refused.contains(&tablet) && *key <= reached {
                assert!(handed.contains(key) || keys.contains(key), "a key below a page's position was left");
            }
        }
        // the tablets below its position that it did not refuse are finished, and no other
        for tablet in was_unfinished.iter() {
            let finished = !scan.unfinished.contains(tablet);
            let below = tablet < at || (tablet == at && reached == tablet_range(at).1);
            assert_eq!(finished, below && !refused.contains(&tablet), "tablet {tablet} at {at}");
        }
        for key in keys {
            assert!(handed.insert(key), "a key was handed out twice");
        }
        pages += 1;
        assert!(pages < 10_000);
    }
    assert_eq!(handed, all);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Within a tablet a scan's partitions ascend and none repeats, resident and archived alike, on
/// an unsorted table and a sorted one
#[tokio::test]
async fn a_scan_hands_out_each_tablets_partitions_in_ascending_key() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // every shard loop evicts what a start compacted, so after a restart every row is archived
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    let items: Vec<Item> = (0..700).map(item).collect();
    let entries: Vec<Entry> = (0..120).flat_map(|group| (0..5).map(move |seq| entry(group, seq))).collect();
    insert_items(&client, &items).await?;
    insert_entries(&client, &entries).await?;
    let groups: BTreeSet<u64> = entries.iter().map(PartitionKeySupport::get_partition_key).collect();
    // each tablet's keys in the order the scan handed them out
    let by_tablet = |keys: &[u64]| {
        let mut tablets: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
        for key in keys {
            tablets.entry(tablet_of(*key)).or_default().push(*key);
        }
        tablets
    };
    let check = |pool: &ShoalPool<PageDb>| {
        for (table, expected, rows) in [("Item", keys_of(&items), 30), ("Entry", groups.clone(), 20)] {
            let mut scan = Scan::of(table);
            scan.rows = rows;
            let (keys, pages) = scan_whole(pool, scan);
            assert_eq!(keys.len(), expected.len(), "{table}: a partition twice or not at all");
            assert_eq!(keys.iter().copied().collect::<BTreeSet<u64>>(), expected);
            for (tablet, keys) in by_tablet(&keys) {
                assert!(keys.windows(2).all(|pair| pair[0] < pair[1]), "{table}: tablet {tablet} out of order");
            }
            // a sorted partition comes whole, its rows in sort order
            if table == "Entry" {
                for partition in pages.iter().flat_map(|paged| paged.read.partitions.iter()) {
                    let rows = walked_rows::<Entry>(partition).expect("a group reads back");
                    assert_eq!(rows.len(), 5);
                    assert!(rows.windows(2).all(|pair| pair[0].seq < pair[1].seq));
                }
            }
        }
    };
    // resident, as written
    check(&pool);
    // and archived, after a restart compacted every log and the loops evicted what it archived
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    until_archived(&pool, "Item");
    until_archived(&pool, "Entry");
    check(&pool);
    let (_, pages) = scan_whole(&pool, Scan::of("Item"));
    assert!(pages.iter().map(|paged| paged.read.from_archives).sum::<u64>() > 0);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A table that holds nothing is scanned in one page an executor: every tablet is finished on
/// the loop by its table's counts, and no tablet's page is read
#[tokio::test]
async fn an_empty_table_is_scanned_in_one_page_a_shard() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<PageDb>(&temp_dir).await?;
    // rows in another table of the node, so the node is not idle of everything
    insert_items(&client, &(0..50).map(item).collect::<Vec<Item>>()).await?;
    let (keys, pages) = scan_whole(&pool, Scan::of("Blank"));
    assert!(keys.is_empty());
    assert_eq!(pages.len(), 2, "an empty table took {} pages on two executors", pages.len());
    for paged in &pages {
        assert_eq!(paged.read.ended, ScanEnded::Tablets);
        assert_eq!(paged.read.tablets_read, 0, "a tablet that holds nothing was read");
        assert_eq!(paged.read.tablets_empty as usize, TABLET_COUNT / 2);
        assert!(paged.read.drawn.is_empty(), "a page that read nothing drew from the scan budget");
        assert_eq!(paged.read.work, 0);
    }
    // a sparse table reads only the tablets that hold something
    let (keys, pages) = scan_whole(&pool, Scan::of("Item"));
    assert_eq!(keys.len(), 50);
    let holding: BTreeSet<usize> = keys.iter().map(|key| tablet_of(*key)).collect();
    let read: u32 = pages.iter().map(|paged| paged.read.tablets_read).sum();
    assert_eq!(read as usize, holding.len(), "a scan read a tablet that holds nothing");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page ends at its deadline with what it covered, and the scan goes on from there
#[tokio::test]
async fn a_page_ends_at_its_deadline_with_what_it_covered() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<PageDb>(&temp_dir).await?;
    let items: Vec<Item> = (0..400).map(item).collect();
    insert_items(&client, &items).await?;
    let table = TableId::of("Item");
    // a page of a short deadline, its first tablet's reads held past it
    let mut scan = Scan::of("Item");
    let mut asked = scan.frame();
    asked.deadline_ms = 40;
    faults::hold_walk_reads(table.0, WalkClass::Scan, true);
    let waiting = pool.ask_scan(ScanAsk::of_page(&asked))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::walk_reads_waiting() == 0 {
        assert!(Instant::now() < deadline, "the page's first tablet never reached its reads");
        std::thread::sleep(Duration::from_millis(1));
    }
    std::thread::sleep(Duration::from_millis(80));
    faults::hold_walk_reads(table.0, WalkClass::Scan, false);
    let read = waiting
        .recv_timeout(Duration::from_secs(30))
        .expect("the page was answered")
        .expect("the page was read");
    // it read the tablet it had begun, and ended before the next
    assert_eq!(read.ended, ScanEnded::Deadline);
    assert_eq!(read.tablets_read, 1);
    assert!(!read.partitions.is_empty(), "a page past its deadline handed out nothing it read");
    assert!(read.on_shard >= Duration::from_millis(40));
    let paged = Paged { asked, read };
    let mut keys = held(&paged);
    scan.took(&paged.asked, &paged.read);
    // and the scan goes on from what it covered, every row once
    let (rest, _) = scan_whole(&pool, scan);
    keys.extend(rest);
    assert_eq!(keys.len(), items.len());
    assert_eq!(keys.into_iter().collect::<BTreeSet<u64>>(), keys_of(&items));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page is one page of the scan class whichever of its tablets it is reading: a shard reads as
/// many as it admits and sheds the next by name
#[tokio::test]
async fn a_scan_page_is_one_page_of_its_class() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // one executor, so every page is its own
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    insert_items(&client, &(0..300).map(item).collect::<Vec<Item>>()).await?;
    let table = TableId::of("Item");
    faults::hold_walk_reads(table.0, WalkClass::Scan, true);
    // two pages are admitted, each holding its first tablet's reads
    let first = pool.ask_scan(ScanAsk::of(table, TabletSet::all()))?;
    let second = pool.ask_scan(ScanAsk::of(table, TabletSet::all()))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::walk_reads_waiting() < 2 {
        assert!(Instant::now() < deadline, "two pages never reached their reads");
        std::thread::sleep(Duration::from_millis(1));
    }
    // a third is shed by the class's count, though each page reads one tablet at a time
    let third = pool.scan_page(ScanAsk::of(table, TabletSet::all()))?;
    let refusal = third.expect_err("a third page was admitted past the class's count");
    assert_eq!(refusal.code, ErrorCode::Shedding);
    // a walk's page of the class is shed beside them too, and a driver's is not
    let walk = pool.walk(shoal::server::shard::walk::WalkAsk::tablet(table, 0).as_scan())?;
    assert_eq!(walk.expect_err("a scan's walk page was admitted").code, ErrorCode::Shedding);
    assert!(pool.walk(shoal::server::shard::walk::WalkAsk::tablet(table, 0))?.is_ok());
    faults::hold_walk_reads(table.0, WalkClass::Scan, false);
    for waiting in [first, second] {
        let read = waiting
            .recv_timeout(Duration::from_secs(30))
            .expect("the page was answered")
            .expect("the page was read");
        assert_eq!(read.partitions.len(), 300);
    }
    // and once they are answered the class has room again
    assert!(pool.scan_page(ScanAsk::of(table, TabletSet::all()))?.is_ok());
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page draws no more from the scan budget than it holds once a tablet is read: what a
/// tablet's page drew past what it came to hold goes back before the next draws
#[tokio::test]
async fn a_page_keeps_no_draw_past_what_it_holds() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    let items: Vec<Item> = (0..800).map(item).collect();
    insert_items(&client, &items).await?;
    // one page of the whole table: hundreds of tablets, each admitted with a draw of what the
    // page had left, about a megabyte
    let read = pool
        .scan_page(ScanAsk::of(TableId::of("Item"), TabletSet::all()))?
        .expect("the page was read");
    assert_eq!(read.partitions.len(), 800);
    assert!(read.tablets_read > 100);
    let drawn: u64 = read.drawn.iter().map(shoal::server::budget::Permit::bytes).sum();
    assert!(drawn >= read.bytes, "a page holds {} bytes on a draw of {drawn}", read.bytes);
    assert!(
        drawn <= read.bytes * 4 + (64 << 10),
        "a page of {} bytes over {} tablets kept a draw of {drawn}",
        read.bytes,
        read.tablets_read
    );
    // and what it drew goes back with it
    let body = { read }.partition_body().expect("a body");
    drop(body);
    assert!(pool.scan_page(ScanAsk::of(TableId::of("Item"), TabletSet::all()))?.is_ok());
    pool.exit()?;
    drop(client);
    Ok(())
}
