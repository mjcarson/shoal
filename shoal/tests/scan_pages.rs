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
use shoal::aggregates::Aggregates;
use shoal::client::{Errors, Shoal};
use shoal::server::faults;
use shoal::server::shard::scan::{ScanAsk, ScanRead};
use shoal::shared::identity::TableId;
use shoal::shared::placement::{tablet_of, tablet_range, TABLET_COUNT};
use shoal::shared::protocol::admin::WalkClass;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::scan::{
    ScanBody, ScanCursor, ScanEnded, ScanPage, ScanTarget, TabletSet, SCAN_MAX_ANSWER_BYTES,
};
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::traits::{PartitionKeySupport, RkyvSupport};
use shoal::server::conf::Conf;
use shoal::shared::partitions::PARTITION_LAYOUT;
use shoal::shared::protocol::scan::{PageExpect, PageKeys, PartitionPage};
use shoal::storage::FileSystem;
use shoal::tables::walk::{walked_rows, walked_unsorted};
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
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
    // and no second inbox paced as a busy loop's, nor a capture step's bound fixed (O174), nor an encode's
    // copy deadline or row cost (O205)
    faults::force_idle_steps(false);
    faults::fix_ahead_time(None);
    faults::fix_encode_copy_time(None);
    faults::fix_encode_row_cost(None);
    // nor the sorted table's inserts left blind by a test that failed while they were (item 481)
    faults::blind_sorted_inserts(TableId::of("Entry").0, false);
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
    /// How its pages are answered: in partitions, or in rows by its spec
    body: ScanBody,
    /// What a page in rows asks of each row, archived; empty for a page in partitions
    spec: Vec<u8>,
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
            body: ScanBody::Partitions,
            spec: Vec::new(),
        }
    }

    /// The same scan answered in rows by a spec, every row handed out whole
    /// ([O173](../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    ///
    /// # Arguments
    ///
    /// * `spec` - What it asks of each row, archived
    fn in_rows(mut self, spec: Vec<u8>) -> Self {
        // a page in rows names no partition layout, and carries its spec
        self.body = ScanBody::Rows;
        self.spec = spec;
        self
    }

    /// The frame the scan's next page is asked by: every tablet left, and every cursor
    fn frame(&self) -> ScanPage {
        ScanPage {
            page: Uuid::now_v7(),
            scan: self.id,
            target: self.table.0,
            fingerprint: 0,
            // a page in partitions is read as the partitions the walk hands out, one in rows names none
            layout: if self.body == ScanBody::Partitions { PARTITION_LAYOUT } else { 0 },
            kind: ScanTarget::Table,
            level: None,
            latency: None,
            body: self.body,
            tablet_bits: 12,
            groups: false,
            rows: self.rows,
            answer_bytes: self.answer_bytes,
            work: 0,
            deadline_ms: 0,
            tablets: self.unfinished.clone(),
            cursors: self.cursors.values().cloned().collect(),
            floors: Vec::new(),
            terms: Vec::new(),
            spec: self.spec.clone().into(),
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
        // the answer the page is, held to its page as a client holds it: a body in rows by its
        // chunks, which may reach twice an answer's bytes, as a client allows it
        let (chunks, body_len, most) = match read.rows_body.as_ref() {
            Some(body) => (body.chunks(), body.len(), u64::from(SCAN_MAX_ANSWER_BYTES) * 2),
            None => (0, 0, u64::from(SCAN_MAX_ANSWER_BYTES)),
        };
        let answer = read.answer(asked, chunks, body_len);
        assert_eq!(answer.check_against(asked, most), Ok(()));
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
            // a cursor with a position is inside its partition, which the page goes on with
            let inside = !cursor.position.is_empty() && *key == cursor.key;
            assert!(*key > cursor.key || inside, "a key at or before its tablet's cursor");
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
/// It looks in pages of 128 KiB, which a node whose scan budget is a mebibyte holds as readily as
/// one at the default does.
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table
fn until_archived(pool: &ShoalPool<PageDb>, table: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut scan = Scan::of(table);
        scan.answer_bytes = 128 << 10;
        let (_, pages) = scan_whole(pool, scan);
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
/// many as it admits, and holds the next waiting in its queue for a place, which it takes once one frees
/// ([O198](../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard));
/// ~~and sheds the next by name~~ before O198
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
    // a third waits in the shard's queue past the class's count, though each page reads one tablet at a
    // time, and reaches no read while the two hold the class (O198)
    let third = pool.ask_scan(ScanAsk::of(table, TabletSet::all()))?;
    std::thread::sleep(Duration::from_millis(200));
    assert!(third.is_empty(), "a third page was answered past the class's count");
    assert_eq!(faults::walk_reads_waiting(), 2, "a third page was read past the class's count");
    // a walk's page of the class is shed beside them, never queued, and a driver's is not
    let walk = pool.walk(shoal::server::shard::walk::WalkAsk::tablet(table, 0).as_scan())?;
    assert_eq!(walk.expect_err("a scan's walk page was admitted").code, ErrorCode::Shedding);
    assert!(pool.walk(shoal::server::shard::walk::WalkAsk::tablet(table, 0))?.is_ok());
    faults::hold_walk_reads(table.0, WalkClass::Scan, false);
    // once the two are answered, the third takes its place and is read whole
    for waiting in [first, second, third] {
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

/// The group every split test cuts: one sorted partition far past a page
const BIG: u64 = 4242;

/// How many rows the big group holds as a split test writes it
const BIG_ROWS: u64 = 600;

/// A row of the big group, about a kibibyte
///
/// # Arguments
///
/// * `seq` - The row's place in it
fn wide(seq: u64) -> Entry {
    Entry {
        group: BIG,
        seq,
        body: format!("{seq:08} {}", "w".repeat(1000)),
    }
}

/// One executor, every row archived at a start and evicted, and records of at most 64 KiB, the
/// least a merge cuts by, so the big group is archived as some ten records
///
/// # Arguments
///
/// * `temp_dir` - The server's storage directory
fn split_conf(temp_dir: &tempfile::TempDir) -> Conf {
    let mut conf = utils::build_single_shard_config(temp_dir);
    conf.resources.memory = 1;
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().max_record_bytes(64 << 10);
    conf
}

/// Write the big group and twenty small ones around it
///
/// # Arguments
///
/// * `client` - The client
async fn write_groups(client: &Shoal<PageDbClient>) -> Result<Vec<Entry>, TestError> {
    let mut entries: Vec<Entry> = (0..20).flat_map(|group| (0..5).map(move |seq| entry(group, seq))).collect();
    entries.extend((0..BIG_ROWS).map(wide));
    insert_entries(client, &entries).await?;
    Ok(entries)
}

/// Delete rows of the big group
///
/// # Arguments
///
/// * `client` - The client
/// * `seqs` - The rows
async fn delete_wide(client: &Shoal<PageDbClient>, seqs: &[u64]) -> Result<(), TestError> {
    for chunk in seqs.chunks(500) {
        let mut bundle = client.query();
        for seq in chunk {
            bundle = bundle.add(EntryDelete::new(BIG, *seq));
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a delete failed");
        }
    }
    Ok(())
}

/// The rows a page handed out, by group, in the order it handed them out, and whether it stopped
/// inside a partition
///
/// # Arguments
///
/// * `paged` - The page
/// * `rows` - Every row the scan has handed out so far, by group
fn take_rows(paged: &Paged, rows: &mut BTreeMap<u64, Vec<u64>>) -> bool {
    for partition in &paged.read.partitions {
        let read = walked_rows::<Entry>(partition).expect("a group reads back");
        assert_eq!(read.len(), partition.rows as usize, "a partition's count is not its rows");
        let group = read[0].group;
        rows.entry(group).or_default().extend(read.iter().map(|row| row.seq));
    }
    !paged.read.position.is_empty()
}

/// Scan the sorted table to its end in pages of 64 KiB, every page held, from wherever the scan
/// stands, and return what it handed out by group and how many pages stopped inside a partition
///
/// # Arguments
///
/// * `pool` - The node
/// * `scan` - The scan
/// * `rows` - Every row the scan has handed out so far, by group
/// * `pages` - How many pages to ask at most
fn scan_some(pool: &ShoalPool<PageDb>, scan: &mut Scan, rows: &mut BTreeMap<u64, Vec<u64>>, pages: usize) -> Vec<Paged> {
    let mut asked = Vec::new();
    while !scan.done() && asked.len() < pages {
        let paged = scan.page(pool);
        held(&paged);
        take_rows(&paged, rows);
        asked.push(paged);
    }
    asked
}

/// A scan of the sorted table in pages of 64 KiB
fn small_pages() -> Scan {
    let mut scan = Scan::of("Entry");
    scan.answer_bytes = 64 << 10;
    scan
}

/// Hold what a scan handed out of the sorted table to its rows: every small group whole, and the
/// big group's rows each once, in sort order
///
/// # Arguments
///
/// * `rows` - Every row the scan handed out, by group
/// * `big` - The rows the big group is expected to have handed out
fn check_groups(rows: &BTreeMap<u64, Vec<u64>>, big: &[u64]) {
    for group in 0..20 {
        assert_eq!(rows.get(&group), Some(&vec![0, 1, 2, 3, 4]), "group {group}");
    }
    let handed = rows.get(&BIG).cloned().unwrap_or_default();
    assert!(handed.windows(2).all(|pair| pair[0] < pair[1]), "the big group's rows repeat or step back");
    assert_eq!(handed, big, "the big group's rows");
}

/// A sorted partition too large for a page is handed out across pages while it is resident: each
/// of its rows once, in sort order, a page never past its bytes by more than a piece
#[tokio::test]
async fn a_resident_partition_past_a_page_is_split_across_pages() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    write_groups(&client).await?;
    let mut rows = BTreeMap::new();
    let mut scan = small_pages();
    let pages = scan_some(&pool, &mut scan, &mut rows, usize::MAX);
    check_groups(&rows, &(0..BIG_ROWS).collect::<Vec<u64>>());
    // it took several pages, each stopping inside it but the last, and none far past its bytes
    let cut = pages.iter().filter(|paged| !paged.read.position.is_empty()).count();
    assert!(cut >= 5, "600 KiB in pages of 64 KiB was cut {cut} times");
    for paged in &pages {
        assert!(paged.read.bytes <= (64 << 10) + (80 << 10), "a page of {} bytes", paged.read.bytes);
        if !paged.read.position.is_empty() {
            assert_eq!(paged.read.ended, ScanEnded::AnswerBytes);
            assert_eq!(paged.read.partitions.last().map(|partition| partition.key), paged.read.reached);
        }
    }
    // a page of the default megabyte hands the same partition out in one go: it fits
    let (_, whole) = scan_whole(&pool, Scan::of("Entry"));
    assert!(whole.iter().all(|paged| paged.read.position.is_empty()));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sorted partition too large for a page is handed out across pages from its archive a record
/// at a time: each row once, each record read once, and a page that goes on inside it reads
/// nothing before where the last one stopped
#[tokio::test]
async fn an_archived_partition_past_a_page_is_read_a_record_at_a_time() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = split_conf(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    write_groups(&client).await?;
    // a start compacts every log, and the loop evicts what it archived
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    until_archived(&pool, "Entry");
    // what the whole table's archive holds, read once by a scan of whole pages
    let (_, whole) = scan_whole(&pool, Scan::of("Entry"));
    let archived: u64 = whole.iter().map(|paged| paged.read.from_archives).sum();
    assert!(archived > 500 << 10);
    // pages of 128 KiB, two records or three each
    let mut rows = BTreeMap::new();
    let mut scan = Scan::of("Entry");
    scan.answer_bytes = 128 << 10;
    let pages = scan_some(&pool, &mut scan, &mut rows, usize::MAX);
    check_groups(&rows, &(0..BIG_ROWS).collect::<Vec<u64>>());
    let cut = pages.iter().filter(|paged| !paged.read.position.is_empty()).count();
    assert!(cut >= 3, "600 KiB in pages of 128 KiB was cut {cut} times");
    // every record read once: a scan in small pages reads what a scan in whole pages reads, where
    // reading the partition again for every page would read it some ten times
    let read: u64 = pages.iter().map(|paged| paged.read.from_archives).sum();
    assert!(read <= archived + (64 << 10), "{read} bytes read of an archive of {archived}");
    assert_eq!(pages.iter().map(|paged| paged.read.from_memory).sum::<u64>(), 0);
    // a record is 64 KiB at most, so no page passes its bytes by more than one, and every piece a
    // page hands out of the big group is a record as it lies
    for paged in &pages {
        assert!(paged.read.bytes <= (128 << 10) + (66 << 10), "a page of {} bytes", paged.read.bytes);
        for partition in paged.read.partitions.iter().filter(|partition| partition.rows > 5) {
            assert!(partition.pieces().all(|piece| piece.len() <= 66 << 10));
        }
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page that goes on inside a partition from a position whose hint cannot be trusted, another
/// archive's as after a merge, looks for its place within its work: it passes over no more records
/// than the page may read, answers with where its search got to, and the pages after go on from
/// there, each row still handed out once
/// ([Resolved #385](../../docs/src/appendix/resolved/position-search-bounded.md))
#[tokio::test]
async fn a_search_for_a_position_is_held_to_its_pages_work() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = split_conf(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    write_groups(&client).await?;
    // a start compacts every log, and the loop evicts what it archived
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    until_archived(&pool, "Entry");
    // pages of 128 KiB until the scan stands deep inside the big group: some six records in
    let mut rows = BTreeMap::new();
    let mut scan = Scan::of("Entry");
    scan.answer_bytes = 128 << 10;
    let mut inside = 0;
    while inside < 3 {
        let paged = scan.page(&pool);
        held(&paged);
        inside += usize::from(take_rows(&paged, &mut rows));
        assert!(!scan.done(), "the scan ended before it stood inside the big group");
    }
    // its position's stamp is no archive's any more, as it is once a merge rewrote the partition
    let cursor = scan.cursors.values_mut().find(|cursor| !cursor.position.is_empty()).expect("a cursor inside");
    for byte in &mut cursor.position[8..16] {
        *byte ^= 0x5a;
    }
    // pages of 64 KiB from there: a record each, so the search takes several pages
    scan.answer_bytes = 64 << 10;
    let pages = scan_some(&pool, &mut scan, &mut rows, usize::MAX);
    check_groups(&rows, &(0..BIG_ROWS).collect::<Vec<u64>>());
    // the search handed out nothing while it looked, moved its position each page, and no page
    // read more than its work and a record past it
    let searching = pages.iter().take_while(|paged| paged.read.rows == 0).count();
    assert!(searching >= 3, "a search past some six records in pages of one took {searching} pages");
    for paged in &pages[..searching] {
        assert!(!paged.read.position.is_empty(), "a page that searched says where it got to");
        assert!(paged.read.work > 0, "a page that searched counted no work");
    }
    for paged in &pages {
        assert!(
            paged.read.from_archives <= (64 << 10) + (2 * 66 << 10),
            "a page of 64 KiB read {} bytes of its archive",
            paged.read.from_archives
        );
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A scan inside a partition holds through what is written to it between its pages, and through
/// a restart that rewrites its archive: every row live when the scan began and still live when
/// the scan reaches it is handed out once, a row deleted ahead of the scan is not, and a row
/// written ahead of it is handed out once
#[tokio::test]
async fn a_split_partition_holds_through_writes_and_a_restart() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = split_conf(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    write_groups(&client).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    until_archived(&pool, "Entry");
    // pages until the scan stands inside the big group, then two more
    let mut rows = BTreeMap::new();
    let mut scan = small_pages();
    let deadline = Instant::now() + Duration::from_secs(30);
    while scan.cursors.values().all(|cursor| cursor.position.is_empty()) {
        assert!(Instant::now() < deadline && !scan.done(), "the scan never stopped inside the big group");
        scan_some(&pool, &mut scan, &mut rows, 1);
    }
    scan_some(&pool, &mut scan, &mut rows, 2);
    let reached = *rows[&BIG].last().expect("the scan handed out rows of the big group");
    assert!(reached > 50 && reached < BIG_ROWS - 100, "the scan stands at row {reached}");
    // written while it stands there: rows deleted behind it and ahead of it, and rows added ahead
    delete_wide(&client, &[0, 1, reached, 580, 581, 582]).await?;
    insert_entries(&client, &(1000..1010).map(wide).collect::<Vec<Entry>>()).await?;
    // the scan goes on over its archive with those changes resident over it, each page a window of
    // its records with the overlay's rows within it, never the rest of the partition at once (O172)
    for paged in scan_some(&pool, &mut scan, &mut rows, 2) {
        assert!(paged.read.bytes <= overlaid_bound(64 << 10), "an overlaid page of {} bytes", paged.read.bytes);
    }
    // and through a restart, which merges them into an archive written anew
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    scan_some(&pool, &mut scan, &mut rows, usize::MAX);
    assert!(scan.done());
    // every row but those deleted ahead of the scan, then those added ahead of it
    let expected: Vec<u64> = (0..BIG_ROWS)
        .filter(|seq| ![580, 581, 582].contains(seq))
        .chain(1000..1010)
        .collect();
    check_groups(&rows, &expected);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// The most bytes a page cut inside a partition under an overlay may hold: twice its bytes, a record
/// and a step, since its window of records takes what the page has left and so do the overlay's rows
/// within it
/// ([O172](../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
///
/// # Arguments
///
/// * `page` - The bytes the page asked for
fn overlaid_bound(page: u64) -> u64 {
    // the window and the overlay's rows each past what the page had left by a record or a step
    2 * page + (66 << 10) + (64 << 10)
}

/// The bytes every device's pace has given scans' reads since the node started, in the whole blocks
/// each read took: what a scan read of its archives, an overlay's archive among them, which a page's
/// `from_archives` does not count when an overlay's fold read it
///
/// # Arguments
///
/// * `pool` - The node
fn paced_bytes(pool: &ShoalPool<PageDb>) -> u64 {
    // a scan's read takes its bytes from its device's pace before it is issued (F119)
    pool.scan_paces()
        .iter()
        .map(|pace| pace.idle_bytes().saturating_add(pace.trickled_bytes()))
        .sum()
}

/// What a scan of whole pages reads of a table's archives, by its device's pace
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table
fn read_whole(pool: &ShoalPool<PageDb>, table: &str) -> u64 {
    // every page of the table in one go, and the bytes its reads took
    let before = paced_bytes(pool);
    scan_whole(pool, Scan::of(table));
    paced_bytes(pool) - before
}

/// Write the big group and the small ones, and start the node again so all of it is archived and
/// nothing of it is resident
///
/// Returns the client and the node.
///
/// # Arguments
///
/// * `conf` - The node's conf
async fn archived_groups(conf: &Conf) -> Result<(Shoal<PageDbClient>, ShoalPool<PageDb>), TestError> {
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    write_groups(&client).await?;
    // a start compacts every log, and the loop evicts what it archived
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    until_archived(&pool, "Entry");
    Ok((client, pool))
}

/// Scan the sorted table to its end, every page held and refused nothing, and return its pages
///
/// # Arguments
///
/// * `pool` - The node
/// * `scan` - The scan
/// * `rows` - Every row the scan has handed out so far, by group
fn scan_unrefused(pool: &ShoalPool<PageDb>, scan: &mut Scan, rows: &mut BTreeMap<u64, Vec<u64>>) -> Vec<Paged> {
    let mut pages = Vec::new();
    while !scan.done() {
        let paged = scan.page(pool);
        // a refused tablet would leave the scan with rows it never handed out
        assert!(paged.read.refusals.is_empty(), "a page was refused: {:?}", paged.read.refusals);
        held(&paged);
        take_rows(&paged, rows);
        pages.push(paged);
        assert!(pages.len() < 10_000, "the scan never ended");
    }
    pages
}

/// A row of the big group written again over its archive, its body told apart from the first
///
/// # Arguments
///
/// * `seq` - The row's place in the group
fn rewritten(seq: u64) -> Entry {
    Entry {
        group: BIG,
        seq,
        body: format!("{seq:08} again {}", "r".repeat(1000)),
    }
}

/// A sorted partition archived past a page with a few rows written over it since, a small overlay of
/// a large archive, is cut across pages by its archive's records: no page holds the whole partition
/// past its bytes, and the archive is read about once
/// ([item 476](../../docs/src/appendix/resolved/overlay-judged-with-its-archive.md))
#[tokio::test]
async fn a_partition_under_a_small_overlay_is_cut_by_its_archive() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = split_conf(&temp_dir);
    let (client, pool) = archived_groups(&conf).await?;
    // what its archive holds, read once by a scan of whole pages
    let archived = read_whole(&pool, "Entry");
    // ten rows past its last, resident over its archive until the next start merges them
    insert_entries(&client, &(1000..1010).map(wide).collect::<Vec<Entry>>()).await?;
    // pages of 128 KiB, every row once, the ten new ones last
    let mut rows = BTreeMap::new();
    let mut scan = Scan::of("Entry");
    scan.answer_bytes = 128 << 10;
    let before = paced_bytes(&pool);
    let pages = scan_unrefused(&pool, &mut scan, &mut rows);
    let read = paced_bytes(&pool) - before;
    check_groups(&rows, &(0..BIG_ROWS).chain(1000..1010).collect::<Vec<u64>>());
    // cut across pages by its archive, none of them past twice its bytes
    let cut = pages.iter().filter(|paged| !paged.read.position.is_empty()).count();
    let largest = pages.iter().map(|paged| paged.read.bytes).max().unwrap_or(0);
    eprintln!("small overlay: {} pages, {cut} cut, largest {largest}, read {read} of {archived}", pages.len());
    assert!(cut >= 3, "600 KiB under an overlay in pages of 128 KiB was cut {cut} times");
    assert!(largest <= overlaid_bound(128 << 10), "a page of {largest} bytes");
    // and its archive read about once, never again for every page
    assert!(read <= archived + (2 * 66 << 10), "{read} bytes read of an archive of {archived}");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sorted partition under an overlay whose archive is past half the node's scan budget is served in
/// pages, never refused for its size
/// ([item 476](../../docs/src/appendix/resolved/overlay-judged-with-its-archive.md))
///
/// Judged by its resident rows alone, it was read whole with the fold's copy beside it, which the
/// budget could never hold, so the scan was refused `ResponseTooLarge` until a merge took the overlay
/// in and the loop evicted it.
#[tokio::test]
async fn a_partition_under_an_overlay_past_half_the_budget_is_served() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // a budget of 1 MiB, under twice the big group's 600 KiB, its floor held under it by a smaller frame
    let mut conf = split_conf(&temp_dir);
    conf.resources.scan_memory = Some(1 << 20);
    conf.networking.max_frame_bytes = 768 << 10;
    let (client, pool) = archived_groups(&conf).await?;
    // a few rows over it since, an overlay of its archive
    insert_entries(&client, &(1000..1004).map(wide).collect::<Vec<Entry>>()).await?;
    // served in pages of 128 KiB, every row once
    let mut rows = BTreeMap::new();
    let mut scan = Scan::of("Entry");
    scan.answer_bytes = 128 << 10;
    let pages = scan_unrefused(&pool, &mut scan, &mut rows).len();
    check_groups(&rows, &(0..BIG_ROWS).chain(1000..1004).collect::<Vec<u64>>());
    // and every draw given back once the pages' answers are let go
    let budget = pool.scan_budget();
    eprintln!("past half the budget: {pages} pages, peak {} of {}", budget.peak(), budget.limit());
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sorted partition handed out part way under an overlay that spans it, a row in four written again
/// over its archive, reads its archive about once across the scan: each page reads a window of its
/// records and lays the overlay's rows within it over them, never the whole archive
/// ([O172](../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
#[tokio::test]
async fn a_partition_under_a_dense_overlay_reads_its_archive_about_once() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = split_conf(&temp_dir);
    let (client, pool) = archived_groups(&conf).await?;
    // what its archive holds, read once by a scan of whole pages
    let archived = read_whole(&pool, "Entry");
    // a row in four written again, resident over the archive until the next start merges them
    let again: Vec<u64> = (0..BIG_ROWS).filter(|seq| seq % 4 == 1).collect();
    insert_entries(&client, &again.iter().map(|seq| rewritten(*seq)).collect::<Vec<Entry>>()).await?;
    // pages of 64 KiB, every row once
    let mut scan = small_pages();
    let mut pages = Vec::new();
    let mut bodies: BTreeMap<u64, String> = BTreeMap::new();
    let before = paced_bytes(&pool);
    let mut rows = BTreeMap::new();
    while !scan.done() {
        let paged = scan.page(&pool);
        assert!(paged.read.refusals.is_empty(), "a page was refused: {:?}", paged.read.refusals);
        held(&paged);
        take_rows(&paged, &mut rows);
        // each of the big group's rows with the value written last
        for partition in &paged.read.partitions {
            for row in walked_rows::<Entry>(partition).expect("a group reads back") {
                if row.group == BIG {
                    assert!(bodies.insert(row.seq, row.body).is_none(), "row {} handed out twice", row.seq);
                }
            }
        }
        pages.push(paged);
        assert!(pages.len() < 10_000, "the scan never ended");
    }
    let read = paced_bytes(&pool) - before;
    check_groups(&rows, &(0..BIG_ROWS).collect::<Vec<u64>>());
    for seq in 0..BIG_ROWS {
        let expected = if seq % 4 == 1 { rewritten(seq).body } else { wide(seq).body };
        assert_eq!(bodies.get(&seq), Some(&expected), "row {seq} handed out with another value");
    }
    // cut across pages, none past twice its bytes, and the archive read about once
    let cut = pages.iter().filter(|paged| !paged.read.position.is_empty()).count();
    let largest = pages.iter().map(|paged| paged.read.bytes).max().unwrap_or(0);
    eprintln!("dense overlay: {} pages, {cut} cut, largest {largest}, read {read} of {archived}", pages.len());
    assert!(cut >= 5, "600 KiB under an overlay in pages of 64 KiB was cut {cut} times");
    assert!(largest <= overlaid_bound(64 << 10), "a page of {largest} bytes");
    assert!(read <= archived + (4 * 66 << 10), "{read} bytes read of an archive of {archived}");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A row of the big group past half the scan budget [`lone_conf`] names, which a bundle of its own
/// holds within its frame
///
/// # Arguments
///
/// * `seq` - The row's place in the group
fn lone(seq: u64) -> Entry {
    Entry {
        group: BIG,
        seq,
        body: format!("{seq:08} {}", "L".repeat(800_000)),
    }
}

/// [`split_conf`]'s node at a scan budget of 1.25 MiB, under twice a [`lone`] row, its floor held
/// under it by a frame of 1 MiB, which a bundle of one such row fits
///
/// # Arguments
///
/// * `temp_dir` - The server's storage directory
fn lone_conf(temp_dir: &tempfile::TempDir) -> Conf {
    let mut conf = split_conf(temp_dir);
    conf.resources.scan_memory = Some(5 << 18);
    conf.networking.max_frame_bytes = 1 << 20;
    conf
}

/// Scan the sorted table to its end in pages of 128 KiB, none refused, and hold what it handed out to
/// its rows: every small group whole, the big group's rows each once with the value written last
///
/// # Arguments
///
/// * `pool` - The node
/// * `big` - The big group's rows as they were written last, by place
/// * `case` - What the scan reads, for an assertion's message
fn scan_lone(pool: &ShoalPool<PageDb>, big: &BTreeMap<u64, String>, case: &str) {
    let mut scan = Scan::of("Entry");
    scan.answer_bytes = 128 << 10;
    let mut rows = BTreeMap::new();
    let mut bodies: BTreeMap<u64, String> = BTreeMap::new();
    let mut pages = 0;
    while !scan.done() {
        let paged = scan.page(pool);
        // a refused tablet would leave the scan with rows it never handed out
        assert!(paged.read.refusals.is_empty(), "{case}: a page was refused: {:?}", paged.read.refusals);
        held(&paged);
        take_rows(&paged, &mut rows);
        for partition in &paged.read.partitions {
            for row in walked_rows::<Entry>(partition).expect("a group reads back") {
                if row.group == BIG {
                    assert!(bodies.insert(row.seq, row.body).is_none(), "{case}: row {} handed out twice", row.seq);
                }
            }
        }
        // the page's answer let go once it is read, as a client lets it go, its draw with it
        drop(paged);
        pages += 1;
        assert!(pages < 10_000, "{case}: the scan never ended");
    }
    check_groups(&rows, &big.keys().copied().collect::<Vec<u64>>());
    for (seq, body) in big {
        assert_eq!(bodies.get(seq).map(String::len), Some(body.len()), "{case}: row {seq}'s value");
        assert_eq!(bodies.get(seq), Some(body), "{case}: row {seq} handed out with another value");
    }
    // the budget never held more than it is, and every draw came back once the answers went
    let budget = pool.scan_budget();
    eprintln!("{case}: {pages} pages, peak {} of {}", budget.peak(), budget.limit());
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0, "{case}");
}

/// Wait until the sorted table's rows have all left memory, its pages each let go once read, as a
/// client's are, so pages holding a row past half the budget never hold each other's room
///
/// # Arguments
///
/// * `pool` - The node
fn until_archived_one_page_at_a_time(pool: &ShoalPool<PageDb>) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut scan = Scan::of("Entry");
        scan.answer_bytes = 128 << 10;
        let mut from_memory = 0;
        while !scan.done() {
            from_memory += scan.page(pool).read.from_memory;
        }
        if from_memory == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "the sorted table never left memory");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A sorted row past half the node's scan budget is handed out on a client's split pages, resident,
/// archived under new rows, and new over its partition's archive, never refused for its size
/// ([item 377](../../docs/src/appendix/resolved/resident-row-held-once.md))
///
/// A page that hands a partition out part way held a resident row's step beside the piece its fold
/// wrote it again into, and an archived row's record beside the room for its copy: about twice the
/// row, so the scan was refused `ResponseTooLarge` by the row's partition, though its node admitted
/// the row.
#[tokio::test]
async fn a_row_past_half_the_budget_is_served_on_split_pages() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = lone_conf(&temp_dir);
    // the big group and the small ones, and its 301st row written again past half the budget, all
    // resident
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    write_groups(&client).await?;
    insert_entries(&client, &[lone(301)]).await?;
    let mut big: BTreeMap<u64, String> = (0..BIG_ROWS).map(|seq| (seq, wide(seq).body)).collect();
    big.insert(301, lone(301).body);
    scan_lone(&pool, &big, "a resident row");
    pool.exit()?;
    drop(client);
    // archived by a start and evicted, with rows written over it since, an overlay of its archive; blind,
    // since an insert into an evicted partition reads it back whole since item 453, which leaves no
    // overlay (item 481 found it so)
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    until_archived_one_page_at_a_time(&pool);
    insert_blind(&client, &(1000..1004).map(wide).collect::<Vec<Entry>>()).await?;
    big.extend((1000..1004).map(|seq| (seq, wide(seq).body)));
    scan_lone(&pool, &big, "an archived row under new rows");
    // and another written past half the budget over the archive, a new row of the overlay
    insert_blind(&client, &[lone(451)]).await?;
    big.insert(451, lone(451).body);
    scan_lone(&pool, &big, "a new row over archived rows");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// How many rows the big group holds as [`a_lone_row_in_a_fragment_is_served_on_split_pages`] writes
/// it: a record of about 100 KiB, whose read and a [`lone`] row's fragment fit the budget together
const FRAGMENT_BIG_ROWS: u64 = 100;

/// [`lone_conf`]'s node at a record bound of 1 MiB, the default, which a batch of one [`lone`] row
/// counts under, so a merge writes it as a fragment rather than writing its partition whole
/// ([item 481](../../docs/src/appendix/resolved/fragment-row-held-once.md))
///
/// # Arguments
///
/// * `temp_dir` - The server's storage directory
fn fragment_lone_conf(temp_dir: &tempfile::TempDir) -> Conf {
    let mut conf = lone_conf(temp_dir);
    // a bound a lone row's batch counts under, in place of the split tests' 64 KiB
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().max_record_bytes(1 << 20);
    conf
}

/// Write rows of the sorted table blind, so an insert into a partition not resident overlays it rather
/// than reading it back first, as it did before item 453
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The rows
async fn insert_blind(client: &Shoal<PageDbClient>, rows: &[Entry]) -> Result<(), TestError> {
    // blind for these rows alone, and never past them
    faults::blind_sorted_inserts(TableId::of("Entry").0, true);
    let written = insert_entries(client, rows).await;
    faults::blind_sorted_inserts(TableId::of("Entry").0, false);
    written
}

/// A sorted row past half the node's scan budget in a fragment over its partition's base is handed
/// out on a client's split pages, over the archive and under new rows written over it since, never
/// refused for its size, every row once with the value written last
/// ([item 481](../../docs/src/appendix/resolved/fragment-row-held-once.md))
///
/// A page that cuts a partition folds the fragments that meet its window over the window's records,
/// and drew their reads and as much again as the room its fold makes pieces in, so a fragment holding
/// a row past half the budget was refused `ResponseTooLarge` by the row's partition. Its row is handed
/// out where it lies now, and its page draws the room a lone row's fragment needs.
#[tokio::test]
async fn a_lone_row_in_a_fragment_is_served_on_split_pages() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = fragment_lone_conf(&temp_dir);
    // the small groups and a big group of a hundred rows, archived by a start
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    let mut entries: Vec<Entry> = (0..20).flat_map(|group| (0..5).map(move |seq| entry(group, seq))).collect();
    entries.extend((0..FRAGMENT_BIG_ROWS).map(wide));
    insert_entries(&client, &entries).await?;
    pool.exit()?;
    drop(client);
    // its 51st row written again past half the budget over its archive, alone in a session of its own,
    // which the next start writes as a fragment over the base
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    until_archived_one_page_at_a_time(&pool);
    insert_blind(&client, &[lone(51)]).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    until_archived_one_page_at_a_time(&pool);
    // a driver's walk reads the big group as its base and its fragment
    let key = wide(0).get_partition_key();
    // truncation cannot happen: a tablet is twelve bits
    #[allow(clippy::cast_possible_truncation)]
    let tablet = tablet_of(key) as u16;
    let walked = pool.walk(shoal::server::shard::walk::WalkAsk::tablet(TableId::of("Entry"), tablet))?.expect("a driver's page");
    assert!(walked.reads >= 2, "the big group was read in {} reads, so it holds no fragment", walked.reads);
    drop(walked);
    let mut big: BTreeMap<u64, String> = (0..FRAGMENT_BIG_ROWS).map(|seq| (seq, wide(seq).body)).collect();
    big.insert(51, lone(51).body);
    scan_lone(&pool, &big, "a row in a fragment over its archive");
    // rows written over the archive since, an overlay of it and its fragment
    insert_blind(&client, &(1000..1004).map(wide).collect::<Vec<Entry>>()).await?;
    big.extend((1000..1004).map(|seq| (seq, wide(seq).body)));
    scan_lone(&pool, &big, "a row in a fragment under new rows");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sorted partition handed out part way with fragments over it reads only the fragments over each
/// page's window once it knows where each lies: two fragments of rows past its base are read by the
/// first page and the last, never by every page between
/// ([O172](../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
#[tokio::test]
async fn a_split_partition_reads_only_the_fragments_over_its_window() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = split_conf(&temp_dir);
    let (mut client, mut pool) = archived_groups(&conf).await?;
    // what its base holds, read once by a scan of whole pages
    let base = read_whole(&pool, "Entry");
    // two runs of rows past its last, each merged by a start into a fragment over its base
    for run in 0..2u64 {
        let seqs = (2000 + run * 40)..(2040 + run * 40);
        insert_entries(&client, &seqs.map(wide).collect::<Vec<Entry>>()).await?;
        pool.exit()?;
        drop(client);
        (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    }
    until_archived(&pool, "Entry");
    // the archive with its fragments, read once by a scan of whole pages, holds both
    let archived = read_whole(&pool, "Entry");
    assert!(archived >= base + (60 << 10), "no fragments were written: {archived} bytes against {base}");
    // pages of 128 KiB, every row once, the fragments' rows last
    let mut rows = BTreeMap::new();
    let mut scan = Scan::of("Entry");
    scan.answer_bytes = 128 << 10;
    let before = paced_bytes(&pool);
    let pages = scan_unrefused(&pool, &mut scan, &mut rows);
    let read = paced_bytes(&pool) - before;
    check_groups(&rows, &(0..BIG_ROWS).chain(2000..2080).collect::<Vec<u64>>());
    let cut = pages.iter().filter(|paged| !paged.read.position.is_empty()).count();
    let fragments = archived - base;
    eprintln!("fragments: {} pages, {cut} cut, read {read} of {archived}, {fragments} fragments", pages.len());
    assert!(cut >= 3, "the partition in pages of 128 KiB was cut {cut} times");
    // the base read once and each fragment twice at most, never once a page
    assert!(
        read <= archived + fragments + (2 * 66 << 10),
        "{read} bytes read of an archive of {archived}, {fragments} of them fragments"
    );
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A partition deleted while a scan stands inside it hands out nothing more, and the scan ends
#[tokio::test]
async fn a_partition_deleted_under_its_scan_hands_out_nothing_more() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    write_groups(&client).await?;
    let mut rows = BTreeMap::new();
    let mut scan = small_pages();
    let deadline = Instant::now() + Duration::from_secs(30);
    while scan.cursors.values().all(|cursor| cursor.position.is_empty()) {
        assert!(Instant::now() < deadline && !scan.done(), "the scan never stopped inside the big group");
        scan_some(&pool, &mut scan, &mut rows, 1);
    }
    let handed = rows[&BIG].clone();
    // every row of it deleted, the handed out ones too
    delete_wide(&client, &(0..BIG_ROWS).collect::<Vec<u64>>()).await?;
    scan_some(&pool, &mut scan, &mut rows, usize::MAX);
    assert!(scan.done());
    check_groups(&rows, &handed);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page that stopped inside a partition is written as a body whose last piece has more after
/// it, which a client reads only when the answer says the page stopped there, and the pages'
/// bodies together hold every row once
#[tokio::test]
async fn a_cut_partitions_body_says_more_of_it_is_to_come() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    write_groups(&client).await?;
    let mut scan = small_pages();
    let mut handed: Vec<u64> = Vec::new();
    let mut cut_pages = 0;
    while !scan.done() {
        let Paged { asked, mut read } = scan.page(&pool);
        let reached = read.reached;
        let cut = !read.position.is_empty();
        let rows = u32::try_from(read.rows).expect("a page's rows");
        let partitions = u32::try_from(read.partitions.len()).expect("a page's partitions");
        let body = read.partition_body().expect("a body");
        let expect = PageExpect {
            layout: PARTITION_LAYOUT,
            body_len: body.len(),
            chunks: body.chunks(),
            partitions,
            rows,
            reached,
            max_body: body.len(),
            cut,
            keys: PageKeys::ANY,
        };
        let page = PartitionPage::<Entry>::read(body.to_aligned(), &expect).expect("a body a client reads");
        if cut {
            cut_pages += 1;
            // a client told the page ended at a partition's end refuses a body that ends inside one
            let whole = PageExpect { cut: false, ..expect };
            assert!(PartitionPage::<Entry>::read(body.to_aligned(), &whole).is_err());
        }
        let read_rows = page.into_rows().expect("rows");
        handed.extend(read_rows.iter().filter(|row| row.group == BIG).map(|row| row.seq));
        drop(asked);
    }
    assert!(cut_pages >= 5);
    assert_eq!(handed, (0..BIG_ROWS).collect::<Vec<u64>>());
    pool.exit()?;
    drop(client);
    Ok(())
}

/// The group a cut partition's measurement scans
const CUT: u64 = 7373;

/// How many rows that group holds: 64 MiB of rows of about a kibibyte, some 64 records at the
/// default record bound
const CUT_ROWS: u64 = 65_536;

/// A row of the measured group, about a kibibyte
///
/// # Arguments
///
/// * `seq` - The row's place in it
fn cut_row(seq: u64) -> Entry {
    Entry {
        group: CUT,
        seq,
        body: format!("{seq:08} {}", "c".repeat(1000)),
    }
}

/// What every shard of a node's walk pages did since it started, read through each shard
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<PageDb>) -> ScanFigures {
    // each shard's figures, summed as the control thread sums them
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

/// The time on its cpu of every thread of this process the node's executors run on, in
/// nanoseconds, from each thread's `schedstat`: glommio names them `unnamed-` and a number
fn shards_cpu() -> u64 {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return 0;
    };
    let mut total = 0u64;
    for task in tasks.flatten() {
        let path = task.path();
        // a thread that ended between the listing and the reads is skipped
        let (Ok(name), Ok(schedstat)) = (
            std::fs::read_to_string(path.join("comm")),
            std::fs::read_to_string(path.join("schedstat")),
        ) else {
            continue;
        };
        if !name.trim().starts_with("unnamed-") {
            continue;
        }
        // its time on its cpu is the first of schedstat's three figures
        total += schedstat.split_whitespace().next().and_then(|first| first.parse::<u64>().ok()).unwrap_or(0);
    }
    total
}

/// Scan the sorted table whole at a page's default bounds, in partitions or in rows, and say what
/// the run cost its node, as one JSON line
///
/// # Arguments
///
/// * `pool` - The node
/// * `state` - Whether the measured group is read from its archive or resident
/// * `rows` - Whether its pages are answered in rows rather than in partitions
/// * `run` - Which run of its way this is
fn cut_run(pool: &ShoalPool<PageDb>, state: &str, rows: bool, run: usize) -> serde_json::Value {
    let mut scan = Scan::of("Entry");
    if rows {
        scan = scan.in_rows(RkyvSupport::serialize(&EntryScan::new().spec()).expect("a spec archives").to_vec());
    }
    let before = walks(pool);
    let cpu_before = shards_cpu();
    let started = Instant::now();
    // every page asked and taken, as a client's driver takes it
    let (mut handed, mut pages, mut cut, mut from_archives, mut from_memory) = (0u64, 0u64, 0u64, 0u64, 0u64);
    while !scan.done() {
        let paged = scan.page(pool);
        handed += paged.read.rows;
        pages += 1;
        cut += u64::from(!paged.read.position.is_empty());
        from_archives += paged.read.from_archives;
        from_memory += paged.read.from_memory;
        assert!(pages < 100_000, "the scan never ended");
    }
    let took = started.elapsed();
    let cpu = shards_cpu().saturating_sub(cpu_before);
    let after = walks(pool);
    assert_eq!(handed, CUT_ROWS, "{state} rows={rows} handed out {handed} rows");
    // the scan class's own figures, the later less the earlier
    let (was, now) = (&before.scan, &after.scan);
    let merge_polls: [u64; 3] = [0, 1, 2].map(|at| now.polls.merges.past[at] - was.polls.merges.past[at]);
    let task_polls: [u64; 3] = [0, 1, 2].map(|at| now.polls.tasks.past[at] - was.polls.tasks.past[at]);
    serde_json::json!({
        "state": state,
        "body": if rows { "rows" } else { "partitions" },
        "run": run,
        "seconds": took.as_secs_f64(),
        "rows": handed,
        "pages": pages,
        "cut_pages": cut,
        "from_archives": from_archives,
        "from_memory": from_memory,
        "shards_cpu_ns": cpu,
        "merge_cpu_ns": now.merge_cpu_ns - was.merge_cpu_ns,
        "task_cpu_ns": now.task_cpu_ns - was.task_cpu_ns,
        "validated": after.validated - before.validated,
        "validated_bytes": after.validated_bytes - before.validated_bytes,
        "reads": now.reads - was.reads,
        "encodes": now.encodes.all.steps - was.encodes.all.steps,
        "merge_polls_past": merge_polls,
        "task_polls_past": task_polls,
        "merge_poll_longest_us": now.polls.merges.longest_us,
        "task_poll_longest_us": now.polls.tasks.longest_us,
    })
}

/// What a sorted partition far past a page costs its node when every page cuts it: 64 MiB of rows of
/// about a kibibyte at the default record bound, scanned whole at a page's default bounds in rows and
/// in partitions, first from its archive and then resident as its archive's records once a get has
/// loaded it. Each run's wall time, its node's shard threads' cpu, its pages' merges' and tasks'
/// cpu and long polls, and the records validated on its walks' path, three runs a way, a JSON line
/// each
/// ([O173](../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)).
/// A measurement, not a check: run it on a quiet host in release, its storage on a filesystem that
/// reads directly, its shard placed by the physical cores it keeps off
///
/// `SHOAL_O173_DIR=/optane/o173 SHOAL_O173_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_pages -- --ignored --nocapture --exact what_a_cut_partition_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a cut partition costs, printed rather than judged"]
async fn what_a_cut_partition_costs() -> Result<(), TestError> {
    let _turn = turn();
    // under the directory named, or cargo's own
    let temp_dir = match std::env::var("SHOAL_O173_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // one shard with room for the group resident, placed by the physical cores it keeps off: a
    // taskset places only the client's threads
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.memory = 2 << 30;
    conf.resources.exclude_cores = std::env::var("SHOAL_O173_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // the cores named, or else cores nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    insert_entries(&client, &(0..CUT_ROWS).map(cut_row).collect::<Vec<Entry>>()).await?;
    // a start replays what its logs still held over the archive of what they had compacted and
    // compacts them; after a second, nothing is replayed and the group is archived alone
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    for state in ["archived", "resident"] {
        // resident: a get loads the group as its archive's records, each validated once as it loads
        if state == "resident" {
            let got = client.send_one(EntryGet::new(vec![CUT])).await?;
            assert!(got.error().is_none(), "the get of the measured group failed");
        }
        for rows in [true, false] {
            for run in 0..3 {
                println!("{}", cut_run(&pool, state, rows, run));
            }
        }
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Write the big group alone, archive it by two starts, the second replaying nothing, and start the
/// node a third time
///
/// Returns the node at its third start and its client.
///
/// # Arguments
///
/// * `conf` - The node's configuration
async fn big_group_archived(conf: &Conf) -> Result<(Shoal<PageDbClient>, ShoalPool<PageDb>), TestError> {
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    insert_entries(&client, &(0..BIG_ROWS).map(wide).collect::<Vec<Entry>>()).await?;
    // a start replays what its logs still held into memory over the archive of what they had
    // compacted, and compacts them; after a second, nothing is replayed and the group is archived alone
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    utils::start_with_conf::<PageDb>(conf.clone()).await
}

/// What a scan of the sorted table in pages of 64 KiB came to: the big group's rows, the pages that
/// stopped inside it, and its node's figures before and after
struct CutScan {
    /// The big group's rows a scan in partitions handed out, in order; empty for one in rows
    big: Vec<u64>,
    /// The rows it handed out
    rows: u64,
    /// The pages that stopped inside a partition
    cut: usize,
    /// The bytes of archived records its pages read
    from_archives: u64,
    /// The bytes of resident partitions its pages handed out
    from_memory: u64,
    /// Its node's figures before it
    before: ScanFigures,
    /// And after it
    after: ScanFigures,
}

impl CutScan {
    /// Scan the sorted table whole in pages of 64 KiB, in partitions or in rows, and keep what it came to
    ///
    /// # Arguments
    ///
    /// * `pool` - The node
    /// * `rows` - Whether its pages are answered in rows
    fn of(pool: &ShoalPool<PageDb>, rows: bool) -> Self {
        let mut scan = small_pages();
        if rows {
            scan = scan.in_rows(RkyvSupport::serialize(&EntryScan::new().spec()).expect("a spec archives").to_vec());
        }
        let before = walks(pool);
        let mut by_group = BTreeMap::new();
        let mut pages = Vec::new();
        while !scan.done() {
            let paged = scan.page(pool);
            take_rows(&paged, &mut by_group);
            pages.push(paged);
            assert!(pages.len() < 10_000, "the scan never ended");
        }
        let after = walks(pool);
        CutScan {
            big: by_group.remove(&BIG).unwrap_or_default(),
            rows: pages.iter().map(|paged| paged.read.rows).sum(),
            cut: pages.iter().filter(|paged| !paged.read.position.is_empty()).count(),
            from_archives: pages.iter().map(|paged| paged.read.from_archives).sum(),
            from_memory: pages.iter().map(|paged| paged.read.from_memory).sum(),
            before,
            after,
        }
    }

    /// The records the scan's node validated on its walks' path, and their bytes
    fn validated(&self) -> (u64, u64) {
        // the later figures less the earlier
        (
            self.after.validated - self.before.validated,
            self.after.validated_bytes - self.before.validated_bytes,
        )
    }

    /// The records of archives its node read
    fn reads(&self) -> u64 {
        // the scan class's, the later less the earlier
        self.after.scan.reads - self.before.scan.reads
    }
}

/// A sorted partition far past a page, handed out across pages from its archive in partitions and in
/// rows, has ~~each record its scan reads validated once, by the first look its page takes at it: where
/// the page is cut, or its fold. Neither the fold after a cut nor the rows encoder validates it again,
/// so the node's validations are its reads of records and their bytes the bytes it read~~ no record its
/// scan reads validated, since each read verified its record against its checksum: not where the page
/// is cut, nor by its fold, nor by the rows encoder, so the node validates nothing while it reads every
/// record, and every row is handed out once
/// ([O173](../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it),
/// [O225](../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
#[tokio::test]
async fn a_cut_partition_validates_no_record_its_reads_verified() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = split_conf(&temp_dir);
    let (client, pool) = big_group_archived(&conf).await?;
    until_archived(&pool, "Entry");
    for rows in [false, true] {
        let scanned = CutScan::of(&pool, rows);
        // every row once, the partition cut at most pages, nothing resident
        assert_eq!(scanned.rows, BIG_ROWS, "rows={rows}");
        if !rows {
            assert_eq!(scanned.big, (0..BIG_ROWS).collect::<Vec<u64>>());
        }
        assert!(scanned.cut >= 3, "600 KiB in pages of 64 KiB was cut {} times", scanned.cut);
        assert_eq!(scanned.from_memory, 0);
        // every record read, each verified against its checksum, and none of them validated (O225)
        assert!(scanned.reads() > 0, "rows={rows}: no record was read from its archive");
        let (validated, validated_bytes) = scanned.validated();
        assert_eq!(
            (validated, validated_bytes),
            (0, 0),
            "rows={rows}: validations and their bytes of {} records read, every one verified",
            scanned.reads()
        );
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// The same partition held resident as its archive's records, which its get validated as it loaded
/// them, is handed out across pages with no record validated by its walk or its fold: a page in
/// partitions validates nothing, and a page in rows only the copies it hands out, once each, their
/// bytes the bytes it handed out (O173)
#[tokio::test]
async fn a_resident_cut_partition_is_validated_only_as_its_copies() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // room for it resident, and records of at most 64 KiB, so it is some ten
    let mut conf = utils::build_single_shard_config(&temp_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().max_record_bytes(64 << 10);
    let (client, pool) = big_group_archived(&conf).await?;
    // a get loads it as its archive's records, each validated once as it loads
    let got = client.send_one(EntryGet::new(vec![BIG])).await?;
    assert!(got.error().is_none(), "the get of the big group failed");
    for rows in [false, true] {
        let scanned = CutScan::of(&pool, rows);
        // every row once, the partition cut at most pages, nothing read from its archive
        assert_eq!(scanned.rows, BIG_ROWS, "rows={rows}");
        if !rows {
            assert_eq!(scanned.big, (0..BIG_ROWS).collect::<Vec<u64>>());
        }
        assert!(scanned.cut >= 3, "600 KiB in pages of 64 KiB was cut {} times", scanned.cut);
        assert_eq!((scanned.reads(), scanned.from_archives), (0, 0), "rows={rows}: the group was read from its archive");
        // nothing validated in partitions; in rows, each copy handed out once
        let (validated, validated_bytes) = scanned.validated();
        if rows {
            assert_eq!(validated_bytes, scanned.from_memory, "a page in rows validated {validated} records");
        } else {
            assert_eq!((validated, validated_bytes), (0, 0), "a page in partitions validated");
        }
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// How many tablets the sparse table's rows lie in, one row each, unless `SHOAL_O174_TABLETS` says
const SPARSE_TABLETS: usize = 256;

/// How many tasks keep a get each in flight on the node while a busy loop's scan runs
const FOREGROUND_TASKS: usize = 4;

/// Items each alone in a tablet of its own: the first item met in each of some tablets, by its id
///
/// # Arguments
///
/// * `tablets` - How many tablets they lie in
fn sparse_items(tablets: usize) -> Vec<Item> {
    // the ids in order, each kept only if its tablet holds no item yet
    let mut held = BTreeSet::new();
    let mut rows = Vec::with_capacity(tablets);
    for id in 0u64.. {
        let row = item(id);
        if held.insert(tablet_of(row.get_partition_key())) {
            rows.push(row);
            if rows.len() == tablets {
                break;
            }
        }
    }
    rows
}

/// A foreground of gets kept in flight on a node while a scan runs, so its shard's inbox is seldom
/// empty for long, each get's time kept
struct Foreground {
    /// Set once the foreground is to stop
    stop: Arc<AtomicBool>,
    /// The tasks, each giving back its gets, each by when it was sent after the foreground started and how
    /// long it took, in nanoseconds
    tasks: Vec<tokio::task::JoinHandle<Vec<(u64, u64)>>>,
    /// When it started
    started: Instant,
}

/// How long a busy run's foreground runs whatever its scan takes, so both sides' tails are also read over
/// one window holding one scan: longer than any scan of the measurement on either side
/// ([O174](../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
const FOREGROUND_WINDOW: Duration = Duration::from_secs(6);

/// Some gets' times as one JSON object: how many, how many a second over a time, and their median, 99th
/// and 99.9th percentiles and longest, in microseconds
///
/// # Arguments
///
/// * `took` - The gets' times, in nanoseconds
/// * `seconds` - The time they were asked over
fn gets_of(mut took: Vec<u64>, seconds: f64) -> serde_json::Value {
    took.sort_unstable();
    // a rank of the sorted times, none for a foreground that got nothing
    let at = |rank: f64| -> f64 {
        if took.is_empty() {
            return 0.0;
        }
        // truncation is the rank's floor, which a percentile of a long run takes
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
        let index = ((took.len() - 1) as f64 * rank) as usize;
        #[allow(clippy::cast_precision_loss)]
        let micros = took[index] as f64 / 1_000.0;
        micros
    };
    #[allow(clippy::cast_precision_loss)]
    let rate = took.len() as f64 / seconds;
    serde_json::json!({
        "seconds": seconds,
        "gets": took.len(),
        "gets_per_s": rate,
        "p50_us": at(0.5),
        "p99_us": at(0.99),
        "p999_us": at(0.999),
        "max_us": at(1.0),
    })
}

impl Foreground {
    /// Start [`FOREGROUND_TASKS`] tasks, each asking a get of the table never written and the next as
    /// soon as it is answered
    ///
    /// # Arguments
    ///
    /// * `client` - The node's client, shared with its tasks
    fn start(client: &Arc<Shoal<PageDbClient>>) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let started = Instant::now();
        let tasks = (0..FOREGROUND_TASKS as u64)
            .map(|task| {
                let (client, stop) = (client.clone(), stop.clone());
                tokio::spawn(async move {
                    // a get a turn until told to stop, each timed from its send to its answer
                    let nanos = |time: Duration| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX);
                    let mut took = Vec::new();
                    while !stop.load(Ordering::Acquire) {
                        let sent = Instant::now();
                        // a get of a table never written works and finds nothing, which is its answer
                        let got = client.send_one(BlankGet::new(vec![task])).await;
                        assert!(
                            matches!(got, Ok(_) | Err(Errors::QueryDidNotSucceed { .. })),
                            "a foreground get failed: {got:?}"
                        );
                        took.push((nanos(sent.duration_since(started)), nanos(sent.elapsed())));
                    }
                    took
                })
            })
            .collect();
        Foreground { stop, tasks, started }
    }

    /// Stop it, and say what its gets came to: those sent before a time, its scan's end, and those over a
    /// window from its start, which it runs on to before it stops
    ///
    /// Returns the gets sent before the time, and those of the whole window.
    ///
    /// # Arguments
    ///
    /// * `ended` - When the scan it ran beside ended
    /// * `window` - How long from its start it runs, at least to `ended`
    async fn stop(self, ended: Instant, window: Duration) -> (serde_json::Value, serde_json::Value) {
        // on to the window's end, then stopped
        tokio::time::sleep_until(tokio::time::Instant::from_std(self.started + window)).await;
        self.stop.store(true, Ordering::Release);
        let mut gets = Vec::new();
        for task in self.tasks {
            gets.extend(task.await.expect("a foreground task panicked"));
        }
        let whole = self.started.elapsed().as_secs_f64();
        // the gets sent while the scan ran, and every get
        let scan_ns = u64::try_from(ended.saturating_duration_since(self.started).as_nanos()).unwrap_or(u64::MAX);
        let during: Vec<u64> = gets.iter().filter(|(sent, _)| *sent <= scan_ns).map(|(_, took)| *took).collect();
        #[allow(clippy::cast_precision_loss)]
        let scan_seconds = (scan_ns as f64 / 1e9).max(f64::MIN_POSITIVE);
        let all: Vec<u64> = gets.into_iter().map(|(_, took)| took).collect();
        (gets_of(during, scan_seconds), gets_of(all, whole))
    }
}

/// Where a run's time on its shard went, as one JSON object: the shard threads' own cpu over the run,
/// the scan class's cpu by its part, its captures' and encode steps' on the loop and its pages' merges'
/// and tasks' off it, and the polls of its merges, readers and tasks past each bound, so a busy run's
/// foreground tail can be read beside what shared its shard
/// ([O174](../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
///
/// # Arguments
///
/// * `before` - The node's figures before the run
/// * `after` - And after it
/// * `shard_cpu_ns` - The shard threads' own cpu over the run, in nanoseconds
fn sparse_diagnosis(before: &ScanFigures, after: &ScanFigures, shard_cpu_ns: u64) -> serde_json::Value {
    // the scan class's figures, the later less the earlier
    let (was, now) = (&before.scan, &after.scan);
    let past = |of: [u64; 3], from: [u64; 3]| -> [u64; 3] { [0, 1, 2].map(|at| of[at] - from[at]) };
    serde_json::json!({
        "shard_cpu_ns": shard_cpu_ns,
        "capture_cpu_ns": now.captures.all.cpu_ns - was.captures.all.cpu_ns,
        "encode_cpu_ns": now.encodes.all.cpu_ns - was.encodes.all.cpu_ns,
        "merge_cpu_ns": now.merge_cpu_ns - was.merge_cpu_ns,
        "task_cpu_ns": now.task_cpu_ns - was.task_cpu_ns,
        "merge_polls_past": past(now.polls.merges.past, was.polls.merges.past),
        "reader_polls_past": past(now.polls.readers.past, was.polls.readers.past),
        "task_polls_past": past(now.polls.tasks.past, was.polls.tasks.past),
    })
}

/// Scan the sparse table whole at a page's default bounds, in partitions, and say what the run cost
/// its node, as one JSON line
///
/// # Arguments
///
/// * `pool` - The node
/// * `state` - Whether its rows are read from their archives or resident
/// * `busy` - Whether its loop takes its second inbox's steps as a busy loop's
/// * `run` - Which run of its way this is
/// * `tablets` - How many tablets, and so rows, the table holds
fn sparse_run(pool: &ShoalPool<PageDb>, state: &str, busy: bool, run: usize, tablets: usize) -> serde_json::Value {
    let mut scan = Scan::of("Item");
    let before = walks(pool);
    let started = Instant::now();
    // every page asked and taken, as a client's driver takes it
    let (mut handed, mut pages, mut read, mut from_archives, mut from_memory) = (0u64, 0u64, 0u64, 0u64, 0u64);
    while !scan.done() {
        let paged = scan.page(pool);
        handed += paged.read.rows;
        pages += 1;
        read += u64::from(paged.read.tablets_read);
        from_archives += paged.read.from_archives;
        from_memory += paged.read.from_memory;
        assert!(pages < 100_000, "the scan never ended");
    }
    let took = started.elapsed();
    let after = walks(pool);
    assert_eq!(handed, tablets as u64, "{state} busy={busy} handed out {handed} rows");
    // the scan class's own figures, the later less the earlier
    let (was, now) = (&before.scan, &after.scan);
    let past = |of: [u64; 3], from: [u64; 3]| -> [u64; 3] { [0, 1, 2].map(|at| of[at] - from[at]) };
    serde_json::json!({
        "state": state,
        "loop": if busy { "busy" } else { "idle" },
        "run": run,
        "seconds": took.as_secs_f64(),
        "rows": handed,
        "pages": pages,
        "tablets_read": read,
        "from_archives": from_archives,
        "from_memory": from_memory,
        "captures": now.captures.all.steps - was.captures.all.steps,
        "encodes": now.encodes.all.steps - was.encodes.all.steps,
        "captures_past": past(now.captures.past, was.captures.past),
        "captures_past_cpu": past(now.captures.past_cpu, was.captures.past_cpu),
        "steps_past": past(now.steps_past, was.steps_past),
        "reads": now.reads - was.reads,
        "map_reads": now.map_reads - was.map_reads,
        "task_cpu_ns": now.task_cpu_ns - was.task_cpu_ns,
        "ahead": now.ahead - was.ahead,
        "ahead_read": now.ahead_read - was.ahead_read,
        "ahead_dropped": now.ahead_dropped - was.ahead_dropped,
        // the planned partitions its capture steps encoded, none on a build before it
        // ([O205](../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
        "capture_encoded": now.capture_encoded - was.capture_encoded,
    })
}

/// Scan the sparse table three times on an idle loop and three on a busy one, printing a JSON line a
/// run, a busy run's with its foreground's gets beside it
///
/// # Arguments
///
/// * `client` - The node's client, shared with a busy run's foreground
/// * `pool` - The node
/// * `state` - Whether its rows are read from their archives or resident
/// * `tablets` - How many tablets, and so rows, the table holds
async fn sparse_runs(client: &Arc<Shoal<PageDbClient>>, pool: &ShoalPool<PageDb>, state: &str, tablets: usize) {
    // the foreground alone first, no scan beside it, which a busy run's gets are judged against
    for run in 0..3 {
        let foreground = Foreground::start(client);
        let (before, cpu_before) = (walks(pool), shards_cpu());
        tokio::time::sleep(Duration::from_millis(500)).await;
        let diagnosis = sparse_diagnosis(&before, &walks(pool), shards_cpu().saturating_sub(cpu_before));
        let (gets, _) = foreground.stop(Instant::now(), Duration::ZERO).await;
        let line = serde_json::json!({
            "state": state,
            "loop": "control",
            "run": run,
            "seconds": 0.5,
            "foreground": gets,
            "diagnosis": diagnosis,
        });
        println!("{line}");
    }
    for busy in [false, true] {
        for run in 0..3 {
            // a busy loop: a foreground in flight first, then every step paced as a busy loop's
            let foreground = busy.then(|| Foreground::start(client));
            faults::force_idle_steps(busy);
            // what shared the shard over the run, read around it
            let (before, cpu_before) = (walks(pool), shards_cpu());
            // the scan blocks on its pages, so its worker's other tasks move off it while it does
            let mut line = tokio::task::block_in_place(|| sparse_run(pool, state, busy, run, tablets));
            let ended = Instant::now();
            line["diagnosis"] = sparse_diagnosis(&before, &walks(pool), shards_cpu().saturating_sub(cpu_before));
            faults::force_idle_steps(false);
            // its gets while the scan ran, and over a window as long on either side
            if let Some(foreground) = foreground {
                let (during, window) = foreground.stop(ended, FOREGROUND_WINDOW).await;
                line["foreground"] = during;
                line["window"] = window;
            }
            println!("{line}");
        }
    }
}

/// What a scan of a table spread thin over its tablets costs, a row in each of a few hundred, on an
/// idle loop and beside a busy foreground, resident and from its archives: each run's wall time, its
/// pages and the tablets they read, its capture and encode steps and those past 100 µs, the tablets its
/// capture steps took ahead of their walks, read and let go, and a busy run's foreground gets, three runs a
/// way, a JSON line each
/// ([O174](../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)).
/// A busy loop is every shard's second inbox paced as a loop never idle paces it, one step every
/// 10 ms or fifty holds (`faults::force_idle_steps`), beside four gets kept in flight. A measurement,
/// not a check: run it on a quiet host in release, its storage on a filesystem that reads directly,
/// its shard placed by the physical cores it keeps off
///
/// `SHOAL_O174_DIR=/optane/o174 SHOAL_O174_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test scan_pages -- --ignored --nocapture --exact what_a_sparse_scan_costs`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a sparse scan costs, printed rather than judged"]
async fn what_a_sparse_scan_costs() -> Result<(), TestError> {
    let _turn = turn();
    let tablets = std::env::var("SHOAL_O174_TABLETS")
        .ok()
        .and_then(|count| count.parse().ok())
        .unwrap_or(SPARSE_TABLETS);
    // under the directory named, or cargo's own
    let temp_dir = match std::env::var("SHOAL_O174_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // one shard, placed by the physical cores it keeps off: a taskset places only the client's threads
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.exclude_cores = std::env::var("SHOAL_O174_EXCLUDE_CORES")
        .map(|list| list.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    // resident: written and scanned at once, every row in memory
    // the cores named, or else cores nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    let client = Arc::new(client);
    insert_items(&client, &sparse_items(tablets)).await?;
    sparse_runs(&client, &pool, "resident", tablets).await;
    // archived: a start compacts what its logs held, a second replays nothing, and a third at a
    // budget of one byte evicts every row, which a scan then reads from its archive alone
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    let client = Arc::new(client);
    until_archived(&pool, "Item");
    sparse_runs(&client, &pool, "archived", tablets).await;
    pool.exit()?;
    drop(client);
    Ok(())
}

/// How many tablets the tests of tablets taken ahead of their walks spread their rows over, one row each
const AHEAD_TEST_TABLETS: usize = 200;

/// What a scan's node did between two readings of its figures: its capture steps, the tablets its
/// pages read, and the tablets taken ahead of their walks, read and let go
struct AheadSeen {
    /// Capture steps
    captures: u64,
    /// Tablets taken ahead of their walks
    ahead: u64,
    /// Those a walk read
    read: u64,
    /// Those let go unread
    dropped: u64,
}

impl AheadSeen {
    /// The scan class's figures between two readings
    ///
    /// # Arguments
    ///
    /// * `before` - The figures before
    /// * `after` - And after
    fn between(before: &ScanFigures, after: &ScanFigures) -> Self {
        // the later less the earlier
        let (was, now) = (&before.scan, &after.scan);
        AheadSeen {
            captures: now.captures.all.steps - was.captures.all.steps,
            ahead: now.ahead - was.ahead,
            read: now.ahead_read - was.ahead_read,
            dropped: now.ahead_dropped - was.ahead_dropped,
        }
    }

    /// Hold them to a scan of many small tablets: every tablet taken ahead read or let go, some read,
    /// and at most a capture step for every four tablets read
    ///
    /// # Arguments
    ///
    /// * `way` - Which scan it was, for its failures
    /// * `tablets` - The tablets its pages read
    fn several_to_a_step(&self, way: &str, tablets: u64) {
        assert_eq!(self.ahead, self.read + self.dropped, "{way}: a tablet taken ahead was neither read nor let go");
        assert!(self.read > 0, "{way}: no tablet taken ahead was read");
        assert!(
            self.captures * 4 <= tablets,
            "{way}: {} capture steps for {tablets} tablets read",
            self.captures
        );
    }
}

/// Scan the items whole three ways, in partitions, in rows and as a count, each holding every row once
/// and taking several small tablets to a capture step
///
/// # Arguments
///
/// * `client` - The node's client, which counts
/// * `pool` - The node
/// * `state` - Whether the items are read resident or from their archives
/// * `rows` - The items
async fn scan_small_tablets(
    client: &Shoal<PageDbClient>,
    pool: &ShoalPool<PageDb>,
    state: &str,
    rows: &[Item],
) -> Result<(), TestError> {
    let expected: Vec<u64> = keys_of(rows).into_iter().collect();
    // in partitions: every key once, in ascending order, from as many tablets as there are rows
    let before = walks(pool);
    let (keys, pages) = scan_whole(pool, Scan::of("Item"));
    let tablets: u64 = pages.iter().map(|paged| u64::from(paged.read.tablets_read)).sum();
    assert_eq!(keys, expected, "{state}: a scan in partitions handed out otherwise than every key once in order");
    assert_eq!(tablets, rows.len() as u64);
    AheadSeen::between(&before, &walks(pool)).several_to_a_step(&format!("{state} partitions"), tablets);
    // in rows: every row once
    let before = walks(pool);
    let spec = RkyvSupport::serialize(&ItemScan::new().spec()).expect("a spec archives").to_vec();
    let mut scan = Scan::of("Item").in_rows(spec);
    let (mut handed, mut tablets) = (0u64, 0u64);
    while !scan.done() {
        // a page in rows holds no partitions, so it is read by its rows and tablets alone
        let paged = scan.page(pool);
        handed += paged.read.rows;
        tablets += u64::from(paged.read.tablets_read);
        assert!(handed <= rows.len() as u64, "{state}: a scan in rows handed out a row twice");
    }
    assert_eq!(handed, rows.len() as u64, "{state}: a scan in rows handed out {handed} rows");
    AheadSeen::between(&before, &walks(pool)).several_to_a_step(&format!("{state} rows"), tablets);
    // as a count, through the client: every row, with as few capture steps
    let before = walks(pool);
    let counted = client.aggregate(ItemScan::new(), Aggregates::new()).start().await?.total().await?.rows;
    assert_eq!(counted, rows.len() as u64, "{state}: a count came to {counted}");
    AheadSeen::between(&before, &walks(pool)).several_to_a_step(&format!("{state} count"), rows.len() as u64);
    Ok(())
}

/// A scan of a table spread thin over its tablets, a row in each of two hundred, takes its tablets
/// several to a capture step: a step captures its own tablet and the next small ones of its page ahead of
/// their walks, and each of their walks starts its reads with no step of its own. Resident and from their
/// archives, in partitions, in rows and as a count, every row is handed out once and in key order, and
/// there is at most one capture step for every four tablets read
/// ([O174](../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
#[tokio::test]
async fn small_tablets_are_captured_several_to_a_step() -> Result<(), TestError> {
    let _turn = turn();
    // a step takes every tablet its run may, whatever a debug build's captures cost
    faults::fix_ahead_time(Some(Duration::from_secs(1)));
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_single_shard_config(&temp_dir);
    let rows = sparse_items(AHEAD_TEST_TABLETS);
    // resident, written and scanned at once
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    insert_items(&client, &rows).await?;
    scan_small_tablets(&client, &pool, "resident", &rows).await?;
    // archived: two starts compact what the logs held, and a third at a budget of a byte evicts every row
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<PageDb>(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<PageDb>(conf).await?;
    until_archived(&pool, "Item");
    scan_small_tablets(&client, &pool, "archived", &rows).await?;
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Every tablet a capture step took ahead of its walk is read by its walk or let go once its page is
/// answered: a page whose answer bound its first tablet's row meets lets go of every tablet it took ahead,
/// and the scan that goes on from it takes them again, every row handed out once
/// ([O174](../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
#[tokio::test]
async fn a_page_leaves_no_capture_ahead_once_answered() -> Result<(), TestError> {
    let _turn = turn();
    faults::fix_ahead_time(Some(Duration::from_secs(1)));
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_single_shard_config(&temp_dir)).await?;
    let rows = sparse_items(64);
    insert_items(&client, &rows).await?;
    // a page of a row's bytes ends at its first tablet's row, its tablets taken ahead read by no walk
    let mut scan = Scan::of("Item");
    scan.answer_bytes = 1;
    let before = walks(&pool);
    let first = scan.page(&pool);
    let seen = AheadSeen::between(&before, &walks(&pool));
    assert_eq!(first.read.ended, ScanEnded::AnswerBytes);
    assert_eq!(first.read.tablets_read, 1, "a page of a row's bytes read more than its first tablet");
    assert!(seen.ahead > 0, "the page's first capture took no tablet ahead");
    assert_eq!((seen.read, seen.dropped), (0, seen.ahead), "a page answered kept a tablet taken ahead");
    // the scan goes on at the default bounds: every row once, every tablet taken ahead read or let go
    scan.answer_bytes = 0;
    let mut keys = held(&first);
    while !scan.done() {
        keys.extend(held(&scan.page(&pool)));
    }
    let seen = AheadSeen::between(&before, &walks(&pool));
    assert_eq!(keys, keys_of(&rows).into_iter().collect::<Vec<u64>>());
    assert_eq!(seen.ahead, seen.read + seen.dropped);
    assert!(seen.read > 0, "the scan read no tablet taken ahead");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A tablet a walk refusal names is never captured ahead of its walk: the walk that asks for it meets
/// the refusal where it would have, the page names it refused and reads on, and every other tablet's row is
/// handed out once
/// ([O174](../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
#[tokio::test]
async fn a_refused_tablet_is_never_captured_ahead() -> Result<(), TestError> {
    let _turn = turn();
    faults::fix_ahead_time(Some(Duration::from_secs(1)));
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_single_shard_config(&temp_dir)).await?;
    let rows = sparse_items(64);
    insert_items(&client, &rows).await?;
    // the fifth tablet in key order refused, as a cluster's copy that cannot answer refuses it
    let mut tablets: Vec<u16> = rows
        .iter()
        // truncation cannot happen: a tablet is twelve bits
        .map(|row| tablet_of(row.get_partition_key()) as u16)
        .collect();
    tablets.sort_unstable();
    let refused = tablets[4];
    let item = TableId::of("Item").0;
    faults::refuse_walk_tablet(item, refused, Some(ErrorCode::Unavailable));
    let before = walks(&pool);
    let paged = Scan::of("Item").page(&pool);
    let seen = AheadSeen::between(&before, &walks(&pool));
    faults::refuse_walk_tablet(item, refused, None);
    // the page refused it by name and read every other tablet, taking some of them ahead
    assert_eq!(paged.read.refusals.iter().map(|refusal| refusal.tablet).collect::<Vec<u16>>(), vec![refused]);
    assert_eq!(paged.read.tablets_read, 63);
    assert_eq!(paged.read.ended, ScanEnded::Tablets);
    assert!(seen.read > 0, "no tablet was taken ahead");
    assert_eq!(seen.ahead, seen.read + seen.dropped);
    let keys = held(&paged);
    let expected: Vec<u64> = rows
        .iter()
        .filter(|row| tablet_of(row.get_partition_key()) as u16 != refused)
        .map(PartitionKeySupport::get_partition_key)
        .collect::<BTreeSet<u64>>()
        .into_iter()
        .collect();
    assert_eq!(keys, expected);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Entries each alone in a tablet of its own, a row a group: the first group met in each of some tablets
///
/// # Arguments
///
/// * `tablets` - How many tablets they lie in
fn sparse_entries(tablets: usize) -> Vec<Entry> {
    // the groups in order, each kept only if its tablet holds no entry yet
    let mut held = BTreeSet::new();
    let mut rows = Vec::with_capacity(tablets);
    for group in 0u64.. {
        let row = entry(group, 0);
        if held.insert(tablet_of(row.get_partition_key())) {
            rows.push(row);
            if rows.len() == tablets {
                break;
            }
        }
    }
    rows
}

/// What a scan's node did between two readings of its figures: its capture and encode steps, the planned
/// partitions its capture steps encoded, and the tablets taken ahead of their walks, read and let go
/// ([O205](../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
struct EncodesSeen {
    /// Capture steps
    captures: u64,
    /// Encode steps
    encodes: u64,
    /// Planned partitions its capture steps encoded
    capture_encoded: u64,
    /// Tablets taken ahead of their walks
    ahead: u64,
    /// Those a walk read
    read: u64,
    /// Those let go unread
    dropped: u64,
}

impl EncodesSeen {
    /// The scan class's figures between two readings
    ///
    /// # Arguments
    ///
    /// * `before` - The figures before
    /// * `after` - And after
    fn between(before: &ScanFigures, after: &ScanFigures) -> Self {
        // the later less the earlier
        let (was, now) = (&before.scan, &after.scan);
        EncodesSeen {
            captures: now.captures.all.steps - was.captures.all.steps,
            encodes: now.encodes.all.steps - was.encodes.all.steps,
            capture_encoded: now.capture_encoded - was.capture_encoded,
            ahead: now.ahead - was.ahead,
            read: now.ahead_read - was.ahead_read,
            dropped: now.ahead_dropped - was.ahead_dropped,
        }
    }

    /// Hold them to a resident scan of many one-row tablets: at most a capture step and an encode step for
    /// every four tablets read, and at least three in four of its partitions encoded by its capture steps
    ///
    /// # Arguments
    ///
    /// * `way` - Which scan it was, for its failures
    /// * `tablets` - The tablets its pages read
    fn encoded_by_captures(&self, way: &str, tablets: u64) {
        assert_eq!(self.ahead, self.read + self.dropped, "{way}: a tablet taken ahead was neither read nor let go");
        assert!(self.captures * 4 <= tablets, "{way}: {} capture steps for {tablets} tablets read", self.captures);
        assert!(self.encodes * 4 <= tablets, "{way}: {} encode steps for {tablets} tablets read", self.encodes);
        assert!(
            self.capture_encoded * 4 >= tablets * 3,
            "{way}: its capture steps encoded {} partitions of {tablets} tablets",
            self.capture_encoded
        );
    }
}

/// Fix what a capture step's encodes may take, whatever a debug build's steps cost: no tablet taken ahead or
/// partition encoded ended by the step's time or its copy's, and a row said to cost a microsecond, so a
/// step's rows allow fifty (O205)
fn fix_capture_encodes() {
    faults::fix_ahead_time(Some(Duration::from_secs(1)));
    faults::fix_encode_copy_time(Some(Duration::from_secs(1)));
    faults::fix_encode_row_cost(Some(Duration::from_micros(1)));
}

/// A resident scan of a table spread thin over its tablets, a row in each of two hundred, encodes its
/// tablets' planned partitions in the capture steps that take them: a step encodes its own tablet's and
/// those of the small tablets it takes ahead of their walks, so their walks' merges take no encode step.
/// In partitions and in rows of an unsorted table, and in partitions of a sorted one, every row is handed
/// out once, in key order and as written, with at most a capture step and an encode step for every four
/// tablets read
/// ([O205](../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
#[tokio::test]
async fn small_resident_tablets_are_encoded_in_their_capture_step() -> Result<(), TestError> {
    let _turn = turn();
    fix_capture_encodes();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_single_shard_config(&temp_dir)).await?;
    let items = sparse_items(AHEAD_TEST_TABLETS);
    let entries = sparse_entries(AHEAD_TEST_TABLETS);
    insert_items(&client, &items).await?;
    insert_entries(&client, &entries).await?;
    // the items in partitions: every key once, in order, each item as written
    let before = walks(&pool);
    let (keys, pages) = scan_whole(&pool, Scan::of("Item"));
    let tablets: u64 = pages.iter().map(|paged| u64::from(paged.read.tablets_read)).sum();
    assert_eq!(keys, keys_of(&items).into_iter().collect::<Vec<u64>>());
    assert_eq!(tablets, items.len() as u64);
    let mut written = items.clone();
    written.sort_by_key(PartitionKeySupport::get_partition_key);
    let mut handed = items_of(&pages);
    handed.sort_by_key(PartitionKeySupport::get_partition_key);
    assert_eq!(handed, written, "an item encoded by its capture step was handed out otherwise than written");
    EncodesSeen::between(&before, &walks(&pool)).encoded_by_captures("items in partitions", tablets);
    // the items in rows: every row once
    let before = walks(&pool);
    let spec = RkyvSupport::serialize(&ItemScan::new().spec()).expect("a spec archives").to_vec();
    let mut scan = Scan::of("Item").in_rows(spec);
    let (mut rows, mut tablets) = (0u64, 0u64);
    while !scan.done() {
        let paged = scan.page(&pool);
        rows += paged.read.rows;
        tablets += u64::from(paged.read.tablets_read);
        assert!(rows <= items.len() as u64, "a scan in rows handed out a row twice");
    }
    assert_eq!(rows, items.len() as u64, "a scan in rows handed out {rows} rows");
    EncodesSeen::between(&before, &walks(&pool)).encoded_by_captures("items in rows", tablets);
    // the entries in partitions: every group once, in order, its row as written
    let before = walks(&pool);
    let (keys, pages) = scan_whole(&pool, Scan::of("Entry"));
    let tablets: u64 = pages.iter().map(|paged| u64::from(paged.read.tablets_read)).sum();
    let expected: BTreeSet<u64> = entries.iter().map(PartitionKeySupport::get_partition_key).collect();
    assert_eq!(keys, expected.into_iter().collect::<Vec<u64>>());
    let mut handed: Vec<Entry> = pages
        .iter()
        .flat_map(|paged| paged.read.partitions.iter())
        .flat_map(|partition| walked_rows::<Entry>(partition).expect("a group reads back"))
        .collect();
    handed.sort_by_key(|row| row.group);
    let mut written = entries.clone();
    written.sort_by_key(|row| row.group);
    assert_eq!(handed, written, "an entry encoded by its capture step was handed out otherwise than written");
    EncodesSeen::between(&before, &walks(&pool)).encoded_by_captures("entries in partitions", tablets);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Wait until a node's scan budget holds nothing, as a page's ends give its draws back
///
/// # Arguments
///
/// * `pool` - The node
/// * `when` - What had just ended, for its failure
fn until_budget_free(pool: &ShoalPool<PageDb>, when: &str) {
    let budget = pool.scan_budget();
    let deadline = Instant::now() + Duration::from_secs(10);
    while budget.used() > 0 {
        assert!(Instant::now() < deadline, "{} bytes stayed drawn after {when}", budget.used());
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Every draw a capture step makes for the partitions it encodes is given back once their page is answered
/// or lets their tablets go: a page whose answer bound ends it a few tablets in lets go of the tablets it
/// took ahead and encoded, and the scan that goes on from it, every row handed out once, leaves the scan
/// budget as it found it
/// ([O205](../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
#[tokio::test]
async fn a_capture_steps_encodes_give_their_draws_back() -> Result<(), TestError> {
    let _turn = turn();
    fix_capture_encodes();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<PageDb>(utils::build_single_shard_config(&temp_dir)).await?;
    let rows = sparse_items(64);
    insert_items(&client, &rows).await?;
    until_budget_free(&pool, "the writes");
    // a page of half a kibibyte ends a few one-row tablets in, the rest it took ahead and encoded let go
    let mut scan = Scan::of("Item");
    scan.answer_bytes = 512;
    let before = walks(&pool);
    let first = scan.page(&pool);
    let seen = EncodesSeen::between(&before, &walks(&pool));
    assert_eq!(first.read.ended, ScanEnded::AnswerBytes);
    assert!(first.read.tablets_read < 16, "a page of 512 bytes read {} tablets", first.read.tablets_read);
    assert!(seen.dropped > 0, "the page let go of no tablet taken ahead");
    assert!(
        seen.capture_encoded > u64::from(first.read.tablets_read),
        "the page's capture step encoded {} partitions, none past the {} tablets it read",
        seen.capture_encoded,
        first.read.tablets_read
    );
    let mut keys = held(&first);
    drop(first);
    until_budget_free(&pool, "a page that let go of what it encoded ahead");
    // the scan goes on at the default bounds: every row once, every tablet taken ahead read or let go
    scan.answer_bytes = 0;
    while !scan.done() {
        keys.extend(held(&scan.page(&pool)));
    }
    let seen = EncodesSeen::between(&before, &walks(&pool));
    assert_eq!(keys, keys_of(&rows).into_iter().collect::<Vec<u64>>());
    assert_eq!(seen.ahead, seen.read + seen.dropped);
    until_budget_free(&pool, "a whole scan");
    pool.exit()?;
    drop(client);
    Ok(())
}
