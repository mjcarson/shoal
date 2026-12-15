//! A scan's page at the edges of what its node's scan budget holds
//! ([X19](../../docs/src/future-work/scans/spikes.md#x19-the-edges))
//!
//! A scan's page draws every buffer it holds from its node's scan budget before the buffer is
//! allocated ([F118](../../docs/src/features/scan-budget.md)). These walk a sorted table on a
//! standalone node in process, with a budget of a few mebibytes, at the two edges X19 found it
//! wrong at: one partition the budget cannot hold beside the buffer it was read into, which was
//! shed on every ask and never refused by name
//! ([item 370](../../docs/src/appendix/resolved/scan-partition-past-its-budget.md)), and a tablet of
//! partitions every row of which was deleted, whose page drew for every dead record it read
//! until it was shed, and was asked again from the same cursor for ever
//! ([item 371](../../docs/src/appendix/resolved/scan-page-over-dead-partitions.md)). Since
//! [F134](../../docs/src/features/walked-records-uncopied.md) an archived record is handed out where
//! its read put it, so a page holds an archived partition once, and these hold it to that. Since
//! [O163](../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused)
//! a resident partition the budget cannot hold is refused after its first encode step and an overlay's
//! before its archive is read, and three rows here hold that and its timing. Since
//! [O168](../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made)
//! a partition with a fragment over its base is held about once too, its fold giving each record of
//! the base back once it has read past it, and a row and a measurement here hold that. Since
//! [item 377](../../docs/src/appendix/resolved/resident-row-held-once.md) a resident or overlaid row past
//! half the budget is held once, never copied by its page's fold, and a resident partition about once,
//! its fold letting each step's part go as it passes it: four rows and a measurement here hold that, and
//! O163's rows hold partitions past the whole budget.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::faults;
use shoal::server::shard::walk::{WalkAsk, WalkPage, WalkRefusal};
use shoal::shared::identity::TableId;
use shoal::shared::placement::tablet_of;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::FileSystem;
use shoal::tables::walk::walked_sorted;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::server::conf::Conf;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::time::{Duration, Instant};

mod utils;
use utils::TestError;

/// A row of the sorted table the scans walk
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "EdgeDb")]
pub struct Wide {
    /// The partition key
    #[shoal(partition)]
    pub group: u64,
    /// The sort key, zero padded so it sorts as its number
    #[shoal(sort)]
    pub seq: String,
    /// A kibibyte of bytes, so a row has a size
    pub body: String,
}

/// A row of the unsorted table the reference cell's mixture reads and writes beside a scan
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "EdgeDb")]
pub struct Cell {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// A kibibyte of bytes, as the reference cell's rows hold
    pub body: String,
}

/// A schema of the sorted table walked and the cell's table beside it
#[db]
pub struct EdgeDb {
    /// The table walked
    pub wide: PersistentSortedTable<Wide, FileSystem>,
    /// The table the cell's mixture reads and writes, only by the ignored timing
    pub cell: PersistentUnsortedTable<Cell, FileSystem>,
}

/// The scan budget every test here runs its node with: a few partitions' room, so an edge is
/// reached with megabytes rather than the hundreds a default node would need
const SCAN_MEMORY: usize = 2 << 20;

/// The largest frame every test here but the default budget's runs its node with: a bundle of 500
/// rows of a kibibyte fits it, and the scan budget's floor of the largest row it admits stays under
/// [`SCAN_MEMORY`] and every budget below it a test names (F135)
const FRAME_BYTES: u32 = 1 << 20;

/// A row of a group
///
/// # Arguments
///
/// * `group` - Its partition
/// * `seq` - Its place in the partition
fn wide(group: u64, seq: u64) -> Wide {
    Wide {
        group,
        seq: format!("{seq:06}"),
        body: "x".repeat(1024),
    }
}

/// The partition key of a group
///
/// # Arguments
///
/// * `group` - The group
fn key_of(group: u64) -> u64 {
    wide(group, 0).get_partition_key()
}

/// The first groups past `from` whose partitions all lie in one tablet, and that tablet
///
/// # Arguments
///
/// * `from` - Where to start looking
/// * `count` - How many groups
fn groups_in_one_tablet(from: u64, count: usize) -> (u16, Vec<u64>) {
    // the tablet of the first group, and every later group hashed into it
    let tablet = tablet_of(key_of(from));
    let groups: Vec<u64> = (from..)
        .filter(|group| tablet_of(key_of(*group)) == tablet)
        .take(count)
        .collect();
    (u16::try_from(tablet).expect("a tablet is twelve bits"), groups)
}

/// Held by every test of this binary for its whole length: a hold of a table's page reads is a
/// process-wide static, and every test walks a table of one name
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Take this binary's turn, whichever test before it panicked, with no page read held and no insert
/// blind
fn turn() -> std::sync::MutexGuard<'static, ()> {
    let turn = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    faults::hold_page_reads(TableId::of("Wide").0, false);
    // a test that armed blind inserts and failed leaves none armed for the next (item 481)
    faults::blind_sorted_inserts(TableId::of("Wide").0, false);
    turn
}

/// A node's conf for these tests: every loop evicts what has been compacted, so a partition
/// written before a start is read from its archive after it, and a scan budget of
/// [`SCAN_MEMORY`]
///
/// A node keeps a scan budget of at least the largest row it admits, its request body bound and a
/// row's slack ([F135](../../docs/src/features/scan-budget-floor.md)), so these take bundles of
/// [`FRAME_BYTES`] at most, which keeps that floor under every budget they name.
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
fn conf(temp_dir: &tempfile::TempDir) -> Conf {
    let mut conf = utils::build_config(temp_dir);
    conf.resources.memory = 1;
    conf.resources.scan_memory = Some(SCAN_MEMORY);
    conf.networking.max_frame_bytes = FRAME_BYTES;
    conf
}

/// Wait until a driver's walk of the tablets finds nothing of them in memory, so every page after
/// reads its partitions from their archives
///
/// # Arguments
///
/// * `pool` - The node
/// * `tablets` - The tablets
fn until_evicted(pool: &ShoalPool<EdgeDb>, tablets: &[u16]) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // every page of every tablet, as a driver walks it, counting what came from memory
        let mut resident = 0u32;
        for tablet in tablets {
            let mut ask = WalkAsk::tablet(TableId::of("Wide"), *tablet);
            loop {
                let page = pool.walk(ask).expect("the node took the page").expect("a driver's page");
                resident += page.resident;
                match page.next {
                    Some(next) => ask.after = Some(next),
                    None => break,
                }
            }
        }
        if resident == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "{resident} partitions never left memory");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Insert every row through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The rows
async fn insert_all(client: &Shoal<EdgeDbClient>, rows: &[Wide]) -> Result<(), TestError> {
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

/// Delete every row of the groups through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `groups` - The groups
/// * `rows` - How many rows each holds
async fn delete_all(client: &Shoal<EdgeDbClient>, groups: &[u64], rows: u64) -> Result<(), TestError> {
    let deletes: Vec<(u64, u64)> = groups.iter().flat_map(|group| (0..rows).map(move |seq| (*group, seq))).collect();
    for chunk in deletes.chunks(500) {
        let mut bundle = client.query();
        for (group, seq) in chunk {
            bundle = bundle.add(WideDelete::new(*group, format!("{seq:06}")));
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a delete failed");
        }
    }
    Ok(())
}

/// Ask one page of a scan of a tablet, after a cursor
///
/// # Arguments
///
/// * `pool` - The node
/// * `tablet` - The tablet
/// * `after` - The cursor, none for the tablet's first page
fn scan_page(pool: &ShoalPool<EdgeDb>, tablet: u16, after: Option<u64>) -> Result<WalkPage, WalkRefusal> {
    scan_page_of(pool, "Wide", tablet, after)
}

/// Ask one page of a scan of a tablet of a named table, after a cursor
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table's name
/// * `tablet` - The tablet
/// * `after` - The cursor, none for the tablet's first page
fn scan_page_of(pool: &ShoalPool<EdgeDb>, table: &str, tablet: u16, after: Option<u64>) -> Result<WalkPage, WalkRefusal> {
    let mut ask = WalkAsk::tablet(TableId::of(table), tablet).as_scan();
    ask.after = after;
    pool.walk(ask).expect("the node took the page")
}

/// Ask a scan of a tablet until it is walked whole or refused, asking a shed page again from
/// where it was, as a client's scan does, for a while at most
///
/// Returns the pages it took and the partitions they handed out, or the refusal that ended it
/// and how many times it was shed first.
///
/// # Arguments
///
/// * `pool` - The node
/// * `tablet` - The tablet
/// * `patience` - How long a scan goes on asking pages that are shed
fn scan_tablet(pool: &ShoalPool<EdgeDb>, tablet: u16, patience: Duration) -> Result<Scanned, (WalkRefusal, u32)> {
    let started = Instant::now();
    let mut scanned = Scanned::default();
    let mut after = None;
    let mut sheds = 0u32;
    loop {
        match scan_page(pool, tablet, after) {
            Ok(page) => {
                scanned.pages += 1;
                scanned.partitions += page.partitions.len();
                scanned.reads += page.reads;
                // what the page drew beside its admission, which it held until it was dropped
                let drawn: u64 = page.drawn.iter().map(|permit| permit.bytes()).sum();
                scanned.most_drawn = scanned.most_drawn.max(drawn);
                // a cursor never goes back, and stays in its tablet
                if let Some(next) = page.next {
                    assert!(after.is_none_or(|after| next > after), "the cursor went back to {next:016x}");
                    assert_eq!(tablet_of(next), usize::from(tablet), "the cursor left its tablet");
                }
                match page.next {
                    Some(next) => after = Some(next),
                    None => return Ok(scanned),
                }
            }
            // a shed page is asked again from where it was, while the scan's patience lasts
            Err(refusal) if refusal.is_transient() && started.elapsed() < patience => {
                sheds += 1;
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(refusal) => return Err((refusal, sheds)),
        }
    }
}

/// What a scan of a tablet came to
#[derive(Debug, Default)]
struct Scanned {
    /// The pages it took
    pages: u64,
    /// The partitions they handed out
    partitions: usize,
    /// The archive reads they issued
    reads: u64,
    /// The most any page drew from the scan budget past its admission
    most_drawn: u64,
}

/// A partition the node's scan budget cannot hold is refused `ResponseTooLarge` by its key at once,
/// archived or resident, and never shed to be asked again; one the budget holds is handed out whole
/// ([item 370](../../docs/src/appendix/resolved/scan-partition-past-its-budget.md))
///
/// A page holds a resident partition's steps beside the pieces its fold makes, so a resident
/// partition of `S` bytes needs about `2S` of the budget; an archived one is handed out where its
/// read put it since [F134](../../docs/src/features/walked-records-uncopied.md), and needs about
/// `S`. Each draw was judged alone: past half the budget the second draw found no room within its
/// wait, and the page, holding nothing, was shed, every time, so the scan was asked again until its
/// patience ran out.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_no_scan_budget_holds_is_refused_by_name() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    // an archived partition of about 2.5 MiB, past the whole budget, and one of about 0.4 MiB,
    // under it, each alone in a tablet of its own
    let (large_tablet, large) = groups_in_one_tablet(0, 1);
    let (small_tablet, small) = (1..)
        .map(|from| groups_in_one_tablet(from, 1))
        .find(|(tablet, _)| *tablet != large_tablet)
        .expect("another tablet");
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (0..2_500).map(|seq| wide(large[0], seq)).chain((0..400).map(|seq| wide(small[0], seq))).collect();
    insert_all(&client, &rows).await?;
    // a start compacts every intent log, so after one both are read from their archives
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[large_tablet, small_tablet]);
    // the small one is handed out whole
    let scanned = scan_tablet(&pool, small_tablet, Duration::from_secs(5)).expect("the small partition was refused");
    assert_eq!(scanned.partitions, 1);
    // the large one is refused by name at once, and by its key, every time it is asked
    for _ in 0..3 {
        let started = Instant::now();
        let (refusal, sheds) = scan_tablet(&pool, large_tablet, Duration::from_secs(2)).expect_err("a partition past the budget was handed out");
        assert_eq!(refusal.code, ErrorCode::ResponseTooLarge, "{refusal:?} after {sheds} sheds");
        assert_eq!(sheds, 0, "the page was shed {sheds} times before it was refused");
        assert!(refusal.msg.contains(&format!("{:016x}", key_of(large[0]))), "{refusal:?}");
        assert!(started.elapsed() < Duration::from_millis(250), "the refusal waited {:?}", started.elapsed());
    }
    // a resident partition of about 2.5 MiB, written after the start and kept in its log, is refused
    // so too, its steps' parts past the budget alone; ~~one of 1.5 MiB, its parts and its fold's pieces
    // past the budget together~~, which its page holds about once since item 377
    let (resident_tablet, resident) = (2..)
        .map(|from| groups_in_one_tablet(from, 1))
        .find(|(tablet, _)| *tablet != large_tablet && *tablet != small_tablet)
        .expect("a third tablet");
    let rows: Vec<Wide> = (0..2_500).map(|seq| wide(resident[0], seq)).collect();
    insert_all(&client, &rows).await?;
    let (refusal, sheds) = scan_tablet(&pool, resident_tablet, Duration::from_secs(2)).expect_err("a resident partition past the budget was handed out");
    assert_eq!(refusal.code, ErrorCode::ResponseTooLarge, "{refusal:?} after {sheds} sheds");
    assert_eq!(sheds, 0, "the resident page was shed {sheds} times before it was refused");
    // nothing was ever drawn past the budget, and every draw came back
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    pool.exit()?;
    Ok(())
}

/// A wave of a scan's archived reads plans no partition past its first that the budget could not
/// hold beside the rest, so two partitions each within the budget alone, read ahead together past
/// it, are each handed out, a page each, and neither is shed nor refused
/// ([item 370](../../docs/src/appendix/resolved/scan-partition-past-its-budget.md))
///
/// A page whose bound one partition does not reach plans the next into its wave too. Each was held
/// once as its read and once as its merge's copy: two of 0.9 MiB under a budget of 2 MiB needed
/// 3.6 MiB together, so the first's copy found no room behind the wave's reads, and the page,
/// holding nothing yet, was shed on every ask. Since
/// [F134](../../docs/src/features/walked-records-uncopied.md) each is held once, so the two need
/// 1.8 MiB, and the budget here is 1.5 MiB: each alone fits, and together they do not.
#[tokio::test(flavor = "multi_thread")]
async fn a_wave_reads_no_further_ahead_than_its_budget_holds() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let mut conf = conf(&temp_dir);
    conf.resources.scan_memory = Some(3 << 19);
    // two partitions of about 0.9 MiB in one tablet, each within the budget and the two past it
    let (tablet, groups) = groups_in_one_tablet(0, 2);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = groups.iter().flat_map(|group| (0..900).map(move |seq| wide(*group, seq))).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[tablet]);
    // both are handed out, neither shed nor refused
    let scanned = scan_tablet(&pool, tablet, Duration::from_secs(2)).map_err(|(refusal, sheds)| {
        TestError::from(std::io::Error::other(format!(
            "the scan of two partitions within the budget ended {refusal:?} after {sheds} sheds"
        )))
    })?;
    assert_eq!(scanned.partitions, 2, "{scanned:?}");
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A scan's page that finds no room for its partition's whole need waits for it before it reads
/// anything, never holding its read while it waits for room for what its fold makes, so two pages
/// of partitions the budget holds one at a time never each hold a read and wait for the other
/// ([item 374](../../docs/src/appendix/resolved/scan-draws-held-and-waited.md)); since
/// [F135](../../docs/src/features/scan-budget-floor.md) it waits its turn and is served once the
/// room is given back, where it was shed
///
/// A page drew its wave's read first and its merge's copy after. With the first page's read held in
/// flight, the second drew and read its own partition too, and the two then each waited for room for
/// a copy the other's read held: on the lab, eight streams over 16 MiB rows listed one in two minutes,
/// shed 73,210 times, reading 7.46 GB. Since [F134](../../docs/src/features/walked-records-uncopied.md)
/// a record is handed out where its read put it, so only a partition with fragments over it, whose
/// fold makes pieces of its own, still needs a copy: these are written so.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_holds_no_read_while_it_waits_for_its_copy() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // two partitions of about 1.42 MiB, each in a tablet of its own and a fragment over each, under a
    // budget of 4 MiB: ~~one page's read and the pieces its fold makes, 2.84 MiB, fit beside the other
    // page's admission of 1 MiB, and two reads and a fold's pieces, 4.26 MiB, do not~~ since O168 one
    // page's read and the room its fold makes its pieces in, a record of 1 MiB and its fragment's and a
    // step's slack, about 2.5 MiB, fit beside the other page's admission of 1 MiB, and both pages'
    // reads and rooms, about 5 MiB, do not; the second page's read drawn alone, 1.43 MiB, would fit
    // beside the first's, which is what this holds against
    let mut conf = conf(&temp_dir);
    conf.resources.scan_memory = Some(4 << 20);
    let (first_tablet, first) = groups_in_one_tablet(0, 1);
    let (second_tablet, second) = (1..)
        .map(|from| groups_in_one_tablet(from, 1))
        .find(|(tablet, _)| *tablet != first_tablet)
        .expect("another tablet");
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (0..1_390).flat_map(|seq| [wide(first[0], seq), wide(second[0], seq)]).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    // a few more rows each, which the next start's merge writes as a fragment over each base
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (1_390..1_400).flat_map(|seq| [wide(first[0], seq), wide(second[0], seq)]).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[first_tablet, second_tablet]);
    // the first page's read held in flight, once its wave has drawn
    let table = TableId::of("Wide");
    faults::hold_page_reads(table.0, true);
    let ask = |tablet: u16| pool.ask_walk(WalkAsk::tablet(table, tablet).as_scan()).expect("the node took the page");
    let a = ask(first_tablet);
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::page_reads_waiting() < 1 {
        assert!(Instant::now() < deadline, "the first page's read never reached its hold");
        std::thread::sleep(Duration::from_millis(1));
    }
    // the second page, asked while the first holds its read: it waits its turn for room, past a
    // draw's quarter second, and never reaches a read of its own while it waits; it was shed after
    // that quarter second until its waiters were served in turn (F135)
    let b = ask(second_tablet);
    let watched = Instant::now() + Duration::from_millis(600);
    let mut most_held = faults::page_reads_waiting();
    let mut b_answer = None;
    while Instant::now() < watched {
        most_held = most_held.max(faults::page_reads_waiting());
        if b_answer.is_none() {
            b_answer = b.try_recv().ok().flatten();
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    faults::hold_page_reads(table.0, false);
    assert_eq!(most_held, 1, "the second page read its partition while the first held its own");
    assert!(
        b_answer.is_none(),
        "the second page was answered while it waited its turn: {:?}",
        b_answer.map(|answer| answer.map(|page| page.partitions.len()).map_err(|refusal| refusal.code))
    );
    // the first is handed out once let go, and the second has its room once the first is dropped
    let a = a.recv_timeout(Duration::from_secs(30)).expect("the first page was answered");
    assert_eq!(a.map(|page| page.partitions.len()).map_err(|refusal| refusal.code), Ok(1));
    let b = b.recv_timeout(Duration::from_secs(30)).expect("the second page was answered");
    assert_eq!(b.map(|page| page.partitions.len()).map_err(|refusal| refusal.code), Ok(1));
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    drop(client);
    pool.exit()?;
    Ok(())
}

/// Two pages of archived partitions the budget holds once each but not twice read at once, each
/// holding its partition where its reads put it, and neither is shed
/// ([F134](../../docs/src/features/walked-records-uncopied.md))
///
/// A page held an archived partition twice, its read and its copy, so the second of two such pages
/// waited for the first and was shed: [item 374](../../docs/src/appendix/resolved/scan-draws-held-and-waited.md)'s
/// test held it so. Holding each once, two partitions of 1.42 MiB fit under a budget of 4 MiB
/// together, as a node of four shards scans two 16 MiB rows at once where it scanned one.
#[tokio::test(flavor = "multi_thread")]
async fn two_pages_of_partitions_the_budget_holds_once_each_read_at_once() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // two partitions of about 1.42 MiB, each in a tablet of its own, under a budget of 4 MiB
    let mut conf = conf(&temp_dir);
    conf.resources.scan_memory = Some(4 << 20);
    let (first_tablet, first) = groups_in_one_tablet(0, 1);
    let (second_tablet, second) = (1..)
        .map(|from| groups_in_one_tablet(from, 1))
        .find(|(tablet, _)| *tablet != first_tablet)
        .expect("another tablet");
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (0..1_400).flat_map(|seq| [wide(first[0], seq), wide(second[0], seq)]).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[first_tablet, second_tablet]);
    // both pages' reads held in flight once their waves have drawn
    let table = TableId::of("Wide");
    faults::hold_page_reads(table.0, true);
    let ask = |tablet: u16| pool.ask_walk(WalkAsk::tablet(table, tablet).as_scan()).expect("the node took the page");
    let a = ask(first_tablet);
    let b = ask(second_tablet);
    // the two read at once, each within the budget beside the other
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::page_reads_waiting() < 2 {
        assert!(Instant::now() < deadline, "the two pages never held their reads at once: {} held", faults::page_reads_waiting());
        std::thread::sleep(Duration::from_millis(1));
    }
    faults::hold_page_reads(table.0, false);
    // and each hands out its partition, neither shed
    for (name, answer) in [("first", a), ("second", b)] {
        let answer = answer.recv_timeout(Duration::from_secs(30)).expect("the page was answered");
        assert_eq!(answer.map(|page| page.partitions.len()).map_err(|refusal| refusal.code), Ok(1), "the {name} page");
    }
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A scan's page over a tablet of partitions whose every row was deleted, archived as their
/// records and the tombstones over them, ends once it has read its bound of them, its cursor past
/// the last it read, and draws no more than a page of live partitions would; the scan walks the
/// tablet in a few pages and hands out nothing
/// ([item 371](../../docs/src/appendix/resolved/scan-page-over-dead-partitions.md))
///
/// A dead partition hands out nothing, so it counted against no bound of its page: its waves
/// went on planning past every one of them, each drawn and drawn again at the merge and never
/// given back, until a draw found no room and the page, holding nothing, was shed, and asked
/// again from the same cursor, which was shed the same way.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_over_dead_partitions_moves_its_cursor_within_its_draw() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    // six hundred partitions of eight kibibyte rows in one tablet: about 5 MiB of records, past
    // the budget, each base large enough that a merge writes its deletes as a fragment over it
    let (tablet, groups) = groups_in_one_tablet(0, 600);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = groups.iter().flat_map(|group| (0..8).map(move |seq| wide(*group, seq))).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    // archived, then every row deleted, and archived again as tombstones over their bases; a
    // start loads what its compaction of the last log rewrote, which stays in memory until a log
    // after it rotates, so a second start leaves every one of them only in its archive
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    delete_all(&client, &groups, 8).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    // the scan walks the tablet whole, reading its dead records, and hands out nothing
    let scanned = scan_tablet(&pool, tablet, Duration::from_secs(10)).map_err(|(refusal, sheds)| {
        TestError::from(std::io::Error::other(format!(
            "the scan of the dead tablet ended {refusal:?} after {sheds} sheds"
        )))
    })?;
    assert_eq!(scanned.partitions, 0, "a dead partition was handed out");
    assert!(scanned.reads > 0, "the dead records were never read: {scanned:?}");
    // in pages of about a page's bound of records each, never one page for the tablet
    assert!(scanned.pages >= 3, "{scanned:?}");
    // and no page drew past what a page of live partitions holds: its bound twice, beside its record
    assert!(scanned.most_drawn <= SCAN_MEMORY as u64, "{scanned:?}");
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A scan's page over a tablet of dead partitions ends at its bound of bytes however large its node's
/// scan budget, every dead record it read counting toward the bound as the bytes it hands out do
/// ([item 376](../../docs/src/appendix/resolved/dead-archived-bytes-counted.md))
///
/// Since F133 a page's merge folded an archived partition's records in a call of their own and left
/// the bytes it read uncounted, so a dead partition counted nothing toward its page's bound: a page
/// went on planning waves past every one of them to the end of its range, ended only by its budget,
/// which item 371's own test is small enough to end it by.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_over_dead_partitions_ends_at_its_bound_whatever_its_budget() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // a budget far past what the tablet's dead records hold, so nothing but the page's bound ends it
    let mut conf = conf(&temp_dir);
    conf.resources.scan_memory = Some(64 << 20);
    // six hundred partitions of eight kibibyte rows in one tablet, about 5 MiB of records, each
    // base large enough that a merge writes its deletes as a fragment over it
    let (tablet, groups) = groups_in_one_tablet(0, 600);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = groups.iter().flat_map(|group| (0..8).map(move |seq| wide(*group, seq))).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    // every row deleted and archived as tombstones over its base, then a start that leaves each of
    // them only in its archive, as item 371's test does
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    delete_all(&client, &groups, 8).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    // the scan walks the tablet whole, reading its dead records, and hands out nothing
    let scanned = scan_tablet(&pool, tablet, Duration::from_secs(10)).map_err(|(refusal, sheds)| {
        TestError::from(std::io::Error::other(format!(
            "the scan of the dead tablet ended {refusal:?} after {sheds} sheds"
        )))
    })?;
    assert_eq!(scanned.partitions, 0, "a dead partition was handed out");
    assert!(scanned.reads > 0, "the dead records were never read: {scanned:?}");
    // in pages of about a page's bound of records each, never one page for the whole tablet
    assert!(scanned.pages >= 3, "a page read past its bound of dead records: {scanned:?}");
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// An archived partition past half its node's scan budget is handed out from the buffers its reads
/// put it in, its page drawing about its bytes once, where it drew them twice, its read's and its
/// copy's, and was refused by name
/// ([F134](../../docs/src/features/walked-records-uncopied.md),
/// [O162](../../docs/src/appendix/optimizations.md#o162-a-walked-archived-partition-is-copied-while-its-runs-buffer-holds-it))
#[tokio::test(flavor = "multi_thread")]
async fn an_archived_partition_past_half_the_budget_is_handed_out_from_its_reads() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    // a partition of about 1.5 MiB, three quarters of the budget, alone in its tablet
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (0..1_500).map(|seq| wide(groups[0], seq)).collect();
    insert_all(&client, &rows).await?;
    // a start compacts every intent log, so after one it is read from its archive
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[tablet]);
    // handed out whole, a page of it at a time, never refused for its size
    let page = scan_page(&pool, tablet, None).map_err(|refusal| {
        TestError::from(std::io::Error::other(format!(
            "an archived partition within the budget was refused: {refusal:?}"
        )))
    })?;
    assert_eq!(page.partitions.len(), 1, "the page did not hand out its partition");
    assert_eq!(page.partitions[0].rows, 1_500);
    // its page drew its bytes once, a few blocks of its reads' alignment beside them, never twice
    let drawn: u64 = page.drawn.iter().map(|permit| permit.bytes()).sum();
    assert!(drawn >= page.bytes, "the page drew {drawn} for {} bytes", page.bytes);
    assert!(drawn <= page.bytes + (64 << 10), "the page drew {drawn} for {} bytes", page.bytes);
    drop(page);
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// An archived partition with a fragment over its base, past half its node's scan budget, is walked
/// whole as a scan's page and served, its page drawing its read and one record's room where it drew
/// its read and a copy of the whole and was refused by name
/// ([O168](../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made))
///
/// A fragment lies over every record of its base, so the page folds the partition into pieces of its
/// own. The fold held every record it read until its last piece was made, and its page drew the read
/// and a copy of the whole together, about twice the partition. It now lets each record of the base
/// go, and gives its read's room back, once it has read past the record's last row, holding only the
/// fragments to its end.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_with_a_fragment_over_it_is_held_about_once() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // a partition of about 3 MiB of kibibyte rows, its base four records at the default bound of
    // 1 MiB, under a budget of 5 MiB: its read and one record's room fit, its read and a copy do not
    let mut conf = conf(&temp_dir);
    conf.resources.scan_memory = Some(5 << 20);
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (0..3_000).map(|seq| wide(groups[0], seq)).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    // a few more rows, which the next start's merge writes as a fragment over the base
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (3_000..3_010).map(|seq| wide(groups[0], seq)).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[tablet]);
    // handed out whole, every row of the base and the fragment, never refused for its size
    let page = scan_page(&pool, tablet, None).map_err(|refusal| {
        TestError::from(std::io::Error::other(format!(
            "a partition with a fragment over it, within the budget once, was refused: {refusal:?}"
        )))
    })?;
    assert_eq!(page.partitions.len(), 1, "the page did not hand out its partition");
    assert_eq!(page.partitions[0].rows, 3_010);
    // read as its base's records and its fragment, a read each, so it was folded
    assert!(page.reads >= 5, "the partition was read in {} reads, so it holds no fragment", page.reads);
    // its page drew its read and one record's room beside it: a record of the base, the fragment
    // and a step's slack, and its reads' blocks, never a copy of the whole
    let budget = pool.scan_budget();
    let bound = page.bytes + (5 << 18);
    assert!(budget.peak() <= bound, "the page drew {} for {} bytes, past {bound}", budget.peak(), page.bytes);
    drop(page);
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// Write one partition of kibibyte rows alone in a tablet of its own, archived by a start, and, if
/// asked, a few rows more over it that the next start's merge writes as a fragment over its base;
/// then a start that reads it from its archive
///
/// Returns the node, its client, and the tablet.
///
/// # Arguments
///
/// * `conf` - The node's conf
/// * `from` - Where to look for its group
/// * `rows` - Its rows
/// * `fragment` - Whether a fragment lies over its base
async fn one_archived_partition(
    conf: &Conf,
    from: u64,
    rows: u64,
    fragment: bool,
) -> Result<(Shoal<EdgeDbClient>, ShoalPool<EdgeDb>, u16), TestError> {
    let (tablet, groups) = groups_in_one_tablet(from, 1);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let written: Vec<Wide> = (0..rows).map(|seq| wide(groups[0], seq)).collect();
    insert_all(&client, &written).await?;
    pool.exit()?;
    drop(client);
    // sixteen rows spread over its keys, rewritten, which a merge writes as a fragment over the base
    if fragment {
        let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
        let over: Vec<Wide> = (0..16).map(|at| wide(groups[0], at * rows / 16)).collect();
        insert_all(&client, &over).await?;
        pool.exit()?;
        drop(client);
    }
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    until_evicted(&pool, &[tablet]);
    Ok((client, pool, tablet))
}

/// What a scan's page of an archived partition with a fragment over its base draws from its node's
/// scan budget against the partition's bytes, beside one with no fragment, and how long the page
/// takes, as one JSON line a case
/// ([O168](../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made),
/// [X19's E2](../../docs/src/future-work/scans/the-edges.md#e2-one-sorted-partition-past-a-page))
///
/// Partitions of 4, 16 and 64 MiB of kibibyte rows, each alone in its tablet and on a node of its
/// own, one shard and a budget of 256 MiB, each walked whole as a scan's page five times: the most
/// its budget held (its peak, which no other page shares) and each page's time. Then X19's E2 case,
/// a partition of 17 MiB with a fragment over its base on a node of four shards at their default
/// budget of 32 MiB, served or refused. Its storage is under `SHOAL_FRAGMENT_DIR` (an XFS, as a
/// node's roots are); it is run in release at the tree before O168 and on it, and a peak is a count
/// of bytes, which repeats.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "a measurement, run in release on a quiet host with SHOAL_FRAGMENT_DIR set"]
async fn what_a_fragmented_partition_draws() -> Result<(), TestError> {
    let _turn = turn();
    let root = std::env::var_os("SHOAL_FRAGMENT_DIR").map_or_else(|| env!("CARGO_TARGET_TMPDIR").into(), std::path::PathBuf::from);
    // the cases: each size with a fragment over its base and without, on one shard
    let cases: [(&str, u64, bool); 6] = [
        ("fragment-4MiB", 4 << 10, true),
        ("plain-4MiB", 4 << 10, false),
        ("fragment-16MiB", 16 << 10, true),
        ("plain-16MiB", 16 << 10, false),
        ("fragment-64MiB", 64 << 10, true),
        ("plain-64MiB", 64 << 10, false),
    ];
    for (name, rows, fragment) in cases {
        let temp_dir = tempfile::TempDir::new_in(&root)?;
        // one shard off the cores the host's other work runs on, and a budget past twice the largest
        let mut conf = conf(&temp_dir);
        conf.resources.cores = Some(1);
        conf.resources.exclude_cores = (0..8).collect();
        utils::place_timing(&mut conf);
        conf.resources.scan_memory = Some(256 << 20);
        let (client, pool, tablet) = one_archived_partition(&conf, 0, rows, fragment).await?;
        utils::report_placement(pool.shard_cpus());
        // five pages of it, each handed out whole, timed, with what its pace held it and the cpu its
        // merge and its reads' readers took of the shard (F157)
        let (mut millis, mut paced, mut merge, mut bytes, mut reads) = (Vec::new(), Vec::new(), Vec::new(), 0u64, 0u64);
        for _ in 0..5 {
            let cpu_before = walks(&pool).scan.merge_cpu_ns;
            let started = Instant::now();
            let page = scan_page(&pool, tablet, None).map_err(|refusal| {
                TestError::from(std::io::Error::other(format!("{name} was refused: {refusal:?}")))
            })?;
            millis.push(started.elapsed().as_secs_f64() * 1e3);
            paced.push(page.paced.as_secs_f64() * 1e3);
            assert_eq!(page.partitions.len(), 1, "{name}");
            assert_eq!(u64::from(page.partitions[0].rows), rows, "{name}");
            bytes = page.bytes;
            reads = page.reads;
            drop(page);
            merge.push((walks(&pool).scan.merge_cpu_ns - cpu_before) as f64 / 1e6);
        }
        let peak = pool.scan_budget().peak();
        let line = serde_json::json!({
            "case": name,
            "bytes": bytes,
            "reads": reads,
            "peak": peak,
            "peak_over_bytes": peak as f64 / bytes as f64,
            "ms": millis,
            "paced_ms": paced,
            "merge_cpu_ms": merge,
        });
        println!("O168 {line}");
        drop(client);
        pool.exit()?;
    }
    // X19's E2: 17 MiB with a fragment over its base, four shards at their default budget
    let temp_dir = tempfile::TempDir::new_in(&root)?;
    let mut conf = conf(&temp_dir);
    conf.resources.cores = Some(4);
    conf.resources.exclude_cores = (0..8).collect();
    utils::place_timing(&mut conf);
    conf.resources.scan_memory = None;
    let (client, pool, tablet) = one_archived_partition(&conf, 0, 17 << 10, true).await?;
    utils::report_placement(pool.shard_cpus());
    let started = Instant::now();
    let outcome = match scan_page(&pool, tablet, None) {
        Ok(page) => serde_json::json!({ "served": true, "bytes": page.bytes, "rows": page.partitions.first().map(|walked| walked.rows) }),
        Err(refusal) => serde_json::json!({ "served": false, "code": format!("{:?}", refusal.code), "msg": refusal.msg }),
    };
    let line = serde_json::json!({
        "case": "e2-fragment-17MiB-4-shards",
        "budget": pool.scan_budget().limit(),
        "peak": pool.scan_budget().peak(),
        "ms": started.elapsed().as_secs_f64() * 1e3,
        "outcome": outcome,
    });
    println!("O168 {line}");
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A row past what a node of one shard's default scan budget held is handed out, its node keeping a
/// scan budget of at least the largest row it admits
/// ([F135](../../docs/src/features/scan-budget-floor.md))
///
/// A node's scan budget was eight mebibytes a shard unless named, so a node of one shard refused
/// any row past eight mebibytes by name, a 16 MiB inline object among them, though it admitted rows
/// to its request body bound of 64 MiB. A row cannot be split across pages, so a scan of its table
/// ended there ([X19](../../docs/src/future-work/scans/the-edges.md#what-it-says-for-the-design)).
#[tokio::test(flavor = "multi_thread")]
async fn a_row_past_a_one_shard_nodes_default_budget_is_handed_out() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // a node of one shard at the default frame, its scan budget left to its start to settle
    let mut conf = conf(&temp_dir);
    conf.resources.cores = Some(1);
    conf.resources.scan_memory = None;
    conf.networking.max_frame_bytes = shoal::shared::protocol::DEFAULT_MAX_FRAME_BYTES;
    // one row of twelve mebibytes, alone in its partition and its tablet
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let row = Wide {
        group: groups[0],
        seq: format!("{:06}", 0),
        body: "x".repeat(12 << 20),
    };
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    insert_all(&client, std::slice::from_ref(&row)).await?;
    // a start compacts every intent log, so after one it is read from its archive
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[tablet]);
    // the row is handed out whole, never refused for its size
    let page = scan_page(&pool, tablet, None).map_err(|refusal| {
        TestError::from(std::io::Error::other(format!(
            "a row the node admits was refused by its scan: {refusal:?}"
        )))
    })?;
    assert_eq!(page.partitions.len(), 1, "the page did not hand out the row's partition");
    assert_eq!(page.partitions[0].rows, 1);
    drop(page);
    // since the budget holds the largest row the node admits, a bundle of the default frame
    let budget = pool.scan_budget().clone();
    let largest = u64::from(shoal::shared::protocol::DEFAULT_MAX_FRAME_BYTES);
    assert!(budget.limit() >= largest, "a scan budget of {} under the {largest} a row may hold", budget.limit());
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A scan's page whose partition fits its node's scan budget alone, but not beside a page already
/// reading, waits its turn for the room and is handed its partition once the room is given back,
/// and a page asked after it never takes that room first
/// ([F135](../../docs/src/features/scan-budget-floor.md))
///
/// A draw that found no room polled for a quarter second and was shed, with nothing to order the
/// draws waiting, so a page of a large partition could lose its room to smaller pages on every ask
/// until its walk gave it up ([item 374](../../docs/src/appendix/resolved/scan-draws-held-and-waited.md)'s
/// Still open).
#[tokio::test(flavor = "multi_thread")]
async fn a_large_partitions_page_waits_its_turn() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // under a budget of 4 MiB: a partition of about 1.42 MiB whose page reads first, one of about
    // 3 MiB that fits alone but not beside it, and a small one whose page of a mebibyte would fit
    // beside the first page and the second's admission, each in a tablet of its own
    let mut conf = conf(&temp_dir);
    conf.resources.scan_memory = Some(4 << 20);
    let (first_tablet, first) = groups_in_one_tablet(0, 1);
    let (large_tablet, large) = (1..)
        .map(|from| groups_in_one_tablet(from, 1))
        .find(|(tablet, _)| *tablet != first_tablet)
        .expect("another tablet");
    let (small_tablet, small) = (2..)
        .map(|from| groups_in_one_tablet(from, 1))
        .find(|(tablet, _)| *tablet != first_tablet && *tablet != large_tablet)
        .expect("a third tablet");
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (0..1_400)
        .map(|seq| wide(first[0], seq))
        .chain((0..3_000).map(|seq| wide(large[0], seq)))
        .chain((0..100).map(|seq| wide(small[0], seq)))
        .collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[first_tablet, large_tablet, small_tablet]);
    // the first page's read held in flight once its wave has drawn
    let table = TableId::of("Wide");
    faults::hold_page_reads(table.0, true);
    let ask = |tablet: u16| pool.ask_walk(WalkAsk::tablet(table, tablet).as_scan()).expect("the node took the page");
    let first_page = ask(first_tablet);
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::page_reads_waiting() < 1 {
        assert!(Instant::now() < deadline, "the first page's read never reached its hold");
        std::thread::sleep(Duration::from_millis(1));
    }
    // the large page, asked while the first holds its room: it waits past a draw's quarter second
    let large_page = ask(large_tablet);
    std::thread::sleep(Duration::from_millis(100));
    // and a small page asked behind it never takes the room it waits for
    let small_page = ask(small_tablet);
    let watched = Instant::now() + Duration::from_millis(600);
    let (mut large_answer, mut small_answer) = (None, None);
    while Instant::now() < watched && large_answer.is_none() {
        large_answer = large_page.try_recv().ok().flatten();
        if small_answer.is_none() {
            small_answer = small_page.try_recv().ok().flatten();
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let held = faults::page_reads_waiting();
    faults::hold_page_reads(table.0, false);
    assert!(
        large_answer.is_none(),
        "the large page was answered while it waited its turn: {:?}",
        large_answer.map(|answer| answer.map(|page| page.partitions.len()))
    );
    assert_eq!(held, 1, "a page read beside the first while the large page waited for its room");
    match small_answer {
        Some(Err(refusal)) => assert_eq!(refusal.code, ErrorCode::Shedding, "{refusal:?}"),
        Some(Ok(page)) => panic!("the small page took room ahead of the large page: {} partitions", page.partitions.len()),
        None => panic!("the small page was not refused while the large page waited its turn"),
    }
    // the first is handed out once let go, and once its page is dropped the large page has its room
    let first_answer = first_page.recv_timeout(Duration::from_secs(30)).expect("the first page was answered");
    assert_eq!(first_answer.map(|page| page.partitions.len()).map_err(|refusal| refusal.code), Ok(1));
    let large_answer = large_page.recv_timeout(Duration::from_secs(30)).expect("the large page was answered");
    assert_eq!(large_answer.map(|page| page.partitions.len()).map_err(|refusal| refusal.code), Ok(1));
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// What every shard of a node's walk pages did since it started, summed as the control thread sums
/// them
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<EdgeDb>) -> ScanFigures {
    // each shard's figures, summed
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

/// The encode steps every shard's loop has taken for scans' pages since the node started
///
/// # Arguments
///
/// * `pool` - The node
fn scan_encode_steps(pool: &ShoalPool<EdgeDb>) -> u64 {
    // a scan's class's encode steps, every one counted on its loop whatever its page came to
    walks(pool).scan.encodes.all.steps
}

/// The bytes every device's pace has given scans' reads since the node started, idle and trickled
///
/// # Arguments
///
/// * `pool` - The node
fn paced_bytes(pool: &ShoalPool<EdgeDb>) -> u64 {
    // a scan's read takes its bytes from its device's pace before it is issued (F119)
    pool.scan_paces()
        .iter()
        .map(|pace| pace.idle_bytes().saturating_add(pace.trickled_bytes()))
        .sum()
}

/// A resident sorted partition the node's scan budget cannot hold is refused by its key after its
/// first encode step, at every ask, never encoded whole first
/// ([O163](../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused))
///
/// ~~A page holds a resident partition's steps' parts and, at their end, the pieces its fold makes beside
/// them, about twice the partition.~~ A page holds a resident partition's steps' parts about once since
/// [item 377](../../docs/src/appendix/resolved/resident-row-held-once.md), its fold letting each go as
/// it passes it. Judged only at the fold's draw, a partition past the budget was encoded whole, a step
/// of its loop's second inbox for each 64 KiB of it, before each refusal: about two dozen steps an ask
/// here, and X19 measured 226 ms of them for 15 MiB on europa.
#[tokio::test(flavor = "multi_thread")]
async fn a_resident_partition_past_the_budget_is_refused_at_its_first_step() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    // a partition of about 2.5 MiB, past the budget of 2 MiB alone, written after the start and kept in
    // its log, alone in its tablet
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    let rows: Vec<Wide> = (0..2_500).map(|seq| wide(groups[0], seq)).collect();
    insert_all(&client, &rows).await?;
    // refused by name at each ask, one encode step of it each time
    for ask in 0..3 {
        let before = scan_encode_steps(&pool);
        let (refusal, sheds) = scan_tablet(&pool, tablet, Duration::from_secs(2))
            .expect_err("a resident partition past the budget was handed out");
        let steps = scan_encode_steps(&pool) - before;
        assert_eq!(refusal.code, ErrorCode::ResponseTooLarge, "{refusal:?} after {sheds} sheds");
        assert_eq!(sheds, 0, "the page was shed {sheds} times before it was refused");
        assert!(refusal.msg.contains(&format!("{:016x}", key_of(groups[0]))), "{refusal:?}");
        assert_eq!(steps, 1, "ask {ask} took {steps} encode steps of a partition it refused");
    }
    // nothing was ever drawn past the budget, and every draw came back
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// An overlay whose archive's read and the room its fold makes pieces in cannot fit the node's scan
/// budget is refused before its archive is read
/// ([O163](../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused))
///
/// An overlay's page holds its archive's read and, once the fold begins, the pieces it makes beside
/// it. The read was drawn alone, which the budget held, and read whole, and only the fold's draw was
/// refused: X19 measured 259 ms of it for an overlaid 17 MiB partition. ~~Its read fit the budget alone
/// and beside the fold's copy of it did not~~; since
/// [item 377](../../docs/src/appendix/resolved/resident-row-held-once.md) the fold makes its pieces in
/// a record's room, so the partition here is past the budget by its read.
#[tokio::test(flavor = "multi_thread")]
async fn an_overlay_past_the_budget_is_refused_before_its_archive_is_read() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    // a partition of about 2.1 MiB, archived before a start, alone in its tablet: its read is past the
    // budget of 2 MiB
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (0..2_100).map(|seq| wide(groups[0], seq)).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[tablet]);
    // a few rows written over it since, an overlay of its archive
    let rows: Vec<Wide> = (2_100..2_108).map(|seq| wide(groups[0], seq)).collect();
    insert_all(&client, &rows).await?;
    // refused by name, its archive never paced for a read
    let before = paced_bytes(&pool);
    let (refusal, sheds) = scan_tablet(&pool, tablet, Duration::from_secs(2))
        .expect_err("an overlay past the budget was handed out");
    let paced = paced_bytes(&pool) - before;
    assert_eq!(refusal.code, ErrorCode::ResponseTooLarge, "{refusal:?} after {sheds} sheds");
    assert_eq!(sheds, 0, "the page was shed {sheds} times before it was refused");
    assert!(refusal.msg.contains(&format!("{:016x}", key_of(groups[0]))), "{refusal:?}");
    assert!(paced < 256 << 10, "the refused page's reads took {paced} bytes of its device's pace");
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A resident sorted partition the node's scan budget holds beside the pieces its fold makes is still
/// handed out whole, its first piece's projection never refusing it
/// ([O163](../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused))
#[tokio::test(flavor = "multi_thread")]
async fn a_resident_partition_the_budget_holds_is_served_whole() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    // a partition of about 0.75 MiB, written after the start: even twice it fits a budget of 2 MiB
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    let rows: Vec<Wide> = (0..750).map(|seq| wide(groups[0], seq)).collect();
    insert_all(&client, &rows).await?;
    // handed out whole, in more than one step, so its first piece was judged
    let before = scan_encode_steps(&pool);
    let scanned = scan_tablet(&pool, tablet, Duration::from_secs(5)).map_err(|(refusal, sheds)| {
        TestError::from(std::io::Error::other(format!(
            "a resident partition the budget holds was refused: {refusal:?} after {sheds} sheds"
        )))
    })?;
    let steps = scan_encode_steps(&pool) - before;
    assert_eq!(scanned.partitions, 1);
    assert!(steps > 1, "the partition was encoded in {steps} step, so no first piece was judged");
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// The largest frame the rows past half a scan budget are written under: a bundle of one such row
/// fits it, and the floor it sets the scan budget at, its bound and a row's slack, stays under
/// [`LONE_SCAN_MEMORY`] (F135)
const LONE_FRAME_BYTES: u32 = 2 << 20;

/// The scan budget a row past half of it is walked under
const LONE_SCAN_MEMORY: usize = 3 << 20;

/// A row's body past half [`LONE_SCAN_MEMORY`], whose bundle fits [`LONE_FRAME_BYTES`]
const LONE_BODY_BYTES: usize = 1_800_000;

/// The room a page holds beside a partition with a row past half its budget once it holds that row
/// once: a step's draw, the pieces made of the small rows around the row before their parts are let
/// go, and an overlay's record of them and a step's slack; never the row's copy
/// ([item 377](../../docs/src/appendix/resolved/resident-row-held-once.md))
const LONE_ROOM: u64 = 512 << 10;

/// A node's conf for the rows past half its scan budget: [`conf`]'s, at [`LONE_FRAME_BYTES`] and
/// [`LONE_SCAN_MEMORY`]
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
fn lone_conf(temp_dir: &tempfile::TempDir) -> Conf {
    let mut conf = conf(temp_dir);
    conf.resources.scan_memory = Some(LONE_SCAN_MEMORY);
    conf.networking.max_frame_bytes = LONE_FRAME_BYTES;
    conf
}

/// A row of a group past half [`LONE_SCAN_MEMORY`], which is written in a bundle of its own
///
/// # Arguments
///
/// * `group` - Its partition
/// * `seq` - Its place in the partition
fn lone(group: u64, seq: u64) -> Wide {
    Wide {
        group,
        seq: format!("{seq:06}"),
        body: "L".repeat(LONE_BODY_BYTES),
    }
}

/// Delete some rows of a group through the client
///
/// # Arguments
///
/// * `client` - The client
/// * `group` - The group
/// * `seqs` - The rows' places in it
async fn delete_rows(client: &Shoal<EdgeDbClient>, group: u64, seqs: &[u64]) -> Result<(), TestError> {
    let mut bundle = client.query();
    for seq in seqs {
        bundle = bundle.add(WideDelete::new(group, format!("{seq:06}")));
    }
    let mut answers = client.send(bundle).await?;
    while let Some(answer) = answers.next().await? {
        assert!(answer.error().is_none(), "a delete failed");
    }
    Ok(())
}

/// One page of a scan of a tablet of a table, which a row past half the budget must not be refused on
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table's name
/// * `tablet` - The tablet
/// * `case` - What the page holds, for a refusal's message
fn served(pool: &ShoalPool<EdgeDb>, table: &str, tablet: u16, case: &str) -> Result<WalkPage, TestError> {
    scan_page_of(pool, table, tablet, None).map_err(|refusal| {
        TestError::from(std::io::Error::other(format!(
            "{case}, which its node admitted, was refused by its scan: {refusal:?}"
        )))
    })
}

/// A resident sorted row past half its node's scan budget is handed out whole on a scan's page, among
/// small rows and beside a deleted one, its page holding it once
/// ([item 377](../../docs/src/appendix/resolved/resident-row-held-once.md))
///
/// A page held a resident partition's steps' parts and, beside them, the pieces its fold wrote them
/// again into: about twice the row. Past half the budget it was refused `ResponseTooLarge` by name,
/// though its node admitted it, and its table's scan ended there. A step takes such a row alone now,
/// and the fold hands that piece out where its step wrote it, letting every other part go as it passes
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn a_resident_row_past_half_the_budget_is_served() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(lone_conf(&temp_dir)).await?;
    // a hundred kibibyte rows at even places, the row past half the budget at an odd one among them,
    // and one small row deleted, all written after the start and kept in its log
    let rows: Vec<Wide> = (0..100).map(|at| wide(groups[0], at * 2)).collect();
    insert_all(&client, &rows).await?;
    insert_all(&client, &[lone(groups[0], 101)]).await?;
    delete_rows(&client, groups[0], &[20]).await?;
    // handed out whole, every live row, never refused for its size
    let page = served(&pool, "Wide", tablet, "a resident row past half the budget")?;
    assert_eq!(page.partitions.len(), 1, "the page did not hand out the row's partition");
    assert_eq!(page.partitions[0].rows, 100);
    // its page held the row once, its bytes and the room its steps and pieces take
    let budget = pool.scan_budget();
    let bound = page.bytes + LONE_ROOM;
    eprintln!("resident: {} bytes, peak {} of {}", page.bytes, budget.peak(), budget.limit());
    assert!(budget.peak() <= bound, "the page drew {} for {} bytes, past {bound}", budget.peak(), page.bytes);
    drop(page);
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A sorted row past half its node's scan budget under an overlay is handed out on a scan's page,
/// held once: an archived row with new rows written over its partition since, and a new row written
/// over an archived partition of small rows
/// ([item 377](../../docs/src/appendix/resolved/resident-row-held-once.md))
///
/// An overlay's page drew its archive's read and a copy of the archive and of the new rows beside it,
/// so a row past half the budget, archived or new, was refused by name before its archive was read. The
/// fold hands such a row out where it lies now, its record's or its step's, and the page draws its
/// read beside the room for a record of the small rows' pieces.
#[tokio::test(flavor = "multi_thread")]
async fn an_overlaid_row_past_half_the_budget_is_served() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = lone_conf(&temp_dir);
    // two partitions of a hundred kibibyte rows at even places, each alone in its tablet, the first
    // holding the row past half the budget too, all archived by a start and evicted
    let (under_tablet, under) = groups_in_one_tablet(0, 1);
    let (over_tablet, over) = (1..)
        .map(|from| groups_in_one_tablet(from, 1))
        .find(|(tablet, _)| *tablet != under_tablet)
        .expect("another tablet");
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = [under[0], over[0]]
        .iter()
        .flat_map(|group| (0..100).map(move |at| wide(*group, at * 2)))
        .collect();
    insert_all(&client, &rows).await?;
    insert_all(&client, &[lone(under[0], 101)]).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[under_tablet, over_tablet]);
    // two small rows written over the first since, either side of its archived row; and the row past
    // half the budget written over the second's archive; blind, since an insert into an evicted
    // partition reads it back whole since item 453, which leaves no overlay (item 481 found it so)
    faults::blind_sorted_inserts(TableId::of("Wide").0, true);
    let mut overlaid = insert_all(&client, &[wide(under[0], 51), wide(under[0], 151)]).await;
    if overlaid.is_ok() {
        overlaid = insert_all(&client, &[lone(over[0], 101)]).await;
    }
    faults::blind_sorted_inserts(TableId::of("Wide").0, false);
    overlaid?;
    // each handed out whole, every row, never refused for its size
    let mut largest = 0;
    for (tablet, rows, case) in [
        (under_tablet, 103, "an archived row past half the budget under new rows"),
        (over_tablet, 101, "a new row past half the budget over archived rows"),
    ] {
        let page = served(&pool, "Wide", tablet, case)?;
        assert_eq!(page.partitions.len(), 1, "{case}");
        assert_eq!(page.partitions[0].rows, rows, "{case}");
        // an overlay reads the archive its rows lie over, which a partition read back whole never does
        assert!(page.reads >= 1, "{case}: its archive was never read, so no overlay lay over it");
        largest = largest.max(page.bytes);
    }
    // neither page held its row twice, its read or its step's beside a copy
    let budget = pool.scan_budget();
    let bound = largest + LONE_ROOM;
    eprintln!("overlaid: largest {largest} bytes, peak {} of {}", budget.peak(), budget.limit());
    assert!(budget.peak() <= bound, "a page drew {} for at most {largest} bytes, past {bound}", budget.peak());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A resident unsorted row past half its node's scan budget is handed out on a scan's page, held once
/// ([item 377](../../docs/src/appendix/resolved/resident-row-held-once.md))
///
/// An unsorted partition is one row, which an encode step takes whole and its page hands out where
/// the step wrote it; this holds it to that, as item 377 holds a sorted row to it.
#[tokio::test(flavor = "multi_thread")]
async fn an_unsorted_resident_row_past_half_the_budget_is_served() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<EdgeDb>(lone_conf(&temp_dir)).await?;
    // one row past half the budget, written after the start and kept in its log
    let cell = Cell {
        id: 7,
        body: "C".repeat(LONE_BODY_BYTES),
    };
    let tablet = u16::try_from(tablet_of(cell.get_partition_key())).expect("a tablet is twelve bits");
    let mut answers = client.send(client.query().add(cell)).await?;
    while let Some(answer) = answers.next().await? {
        assert!(answer.error().is_none(), "a write failed");
    }
    // handed out whole, held once
    let page = served(&pool, "Cell", tablet, "a resident unsorted row past half the budget")?;
    assert_eq!(page.partitions.len(), 1, "the page did not hand out the row");
    assert_eq!(page.partitions[0].rows, 1);
    let budget = pool.scan_budget();
    let bound = page.bytes + LONE_ROOM;
    eprintln!("unsorted: {} bytes, peak {} of {}", page.bytes, budget.peak(), budget.limit());
    assert!(budget.peak() <= bound, "the page drew {} for {} bytes, past {bound}", budget.peak(), page.bytes);
    drop(page);
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A resident sorted partition past half its node's scan budget, which its page held about twice and
/// refused by name, is handed out whole, held about once
/// ([item 377](../../docs/src/appendix/resolved/resident-row-held-once.md))
///
/// The partition [`a_resident_partition_past_the_budget_is_refused_at_its_first_step`] refused at 1.5
/// MiB under 2 MiB: its fold lets each of its steps' parts go as it passes it now, so its page holds the
/// parts once and the pieces made since the last part it let go.
#[tokio::test(flavor = "multi_thread")]
async fn a_resident_partition_past_half_the_budget_is_served() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    // a partition of about 1.5 MiB, written after the start and kept in its log, alone in its tablet
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    let rows: Vec<Wide> = (0..1_500).map(|seq| wide(groups[0], seq)).collect();
    insert_all(&client, &rows).await?;
    // handed out whole, every row
    let page = served(&pool, "Wide", tablet, "a resident partition past half the budget")?;
    assert_eq!(page.partitions.len(), 1, "the page did not hand out the partition");
    assert_eq!(page.partitions[0].rows, 1_500);
    // its page held its parts once, beside the pieces made of a part or two
    let budget = pool.scan_budget();
    let bound = page.bytes + LONE_ROOM;
    eprintln!("resident partition: {} bytes, peak {} of {}", page.bytes, budget.peak(), budget.limit());
    assert!(budget.peak() <= bound, "the page drew {} for {} bytes, past {bound}", budget.peak(), page.bytes);
    drop(page);
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// The record bound the fragments past half [`LONE_SCAN_MEMORY`] are written under: a merge writes a
/// batch counting past its bound whole, never as a fragment, so at the default of 1 MiB no fragment
/// could hold a [`lone`] row ([item 481](../../docs/src/appendix/resolved/fragment-row-held-once.md))
const FRAGMENT_RECORD_BYTES: usize = 4 << 20;

/// A node's conf for a fragment past half its scan budget: [`lone_conf`]'s, at a record bound of
/// [`FRAGMENT_RECORD_BYTES`]
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
fn fragment_conf(temp_dir: &tempfile::TempDir) -> Conf {
    let mut conf = lone_conf(temp_dir);
    // a bound a batch of one lone row, or of many small rows as large, counts under
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().max_record_bytes(FRAGMENT_RECORD_BYTES);
    conf
}

/// Write rows over partitions already archived, blind, in a session of their own on a node started
/// for them, so the next start's merge writes each partition's as one fragment over its base
///
/// A standalone insert into an evicted partition reads it back before it lands since item 453, and a
/// merge then writes the partition whole; a blind insert overlays it as before, and its rows alone in
/// their session are a fragment (`fragment-over-a-small-sorted-record-in-tests`).
///
/// # Arguments
///
/// * `conf` - The node's conf
/// * `tablets` - The tablets the partitions lie in, waited on until nothing of them is resident
/// * `batches` - The rows, each batch a bundle of its own
async fn write_fragments(conf: &Conf, tablets: &[u16], batches: &[Vec<Wide>]) -> Result<(), TestError> {
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    until_evicted(&pool, tablets);
    // the table's inserts blind for this session alone, and never past it
    faults::blind_sorted_inserts(TableId::of("Wide").0, true);
    let mut written = Ok(());
    for batch in batches {
        written = insert_all(&client, batch).await;
        if written.is_err() {
            break;
        }
    }
    faults::blind_sorted_inserts(TableId::of("Wide").0, false);
    written?;
    pool.exit()?;
    drop(client);
    Ok(())
}

/// How many archive reads a driver's walk of a tablet issues, a record a read, so a partition read as
/// its base and a fragment over it is read twice
///
/// # Arguments
///
/// * `pool` - The node
/// * `tablet` - The tablet
fn driver_reads(pool: &ShoalPool<EdgeDb>, tablet: u16) -> u64 {
    // one page holds a tablet of one partition, and a driver's page draws nothing
    let page = pool
        .walk(WalkAsk::tablet(TableId::of("Wide"), tablet))
        .expect("the node took the page")
        .expect("a driver's page");
    page.reads
}

/// How many of a page's pieces hold a row of `body` bytes, each asserted to hold it alone
///
/// # Arguments
///
/// * `page` - The page
/// * `body` - The row's body's bytes
/// * `case` - What the page holds, for an assertion's message
fn lone_pieces(page: &WalkPage, body: usize, case: &str) -> usize {
    let mut lone = 0;
    for partition in &page.partitions {
        for piece in partition.pieces() {
            let rows = walked_sorted::<Wide>(piece).expect("a piece reads back");
            // a lone row is handed out where it lies, a piece of its own
            if rows.iter().any(|row| row.body.len() == body) {
                assert_eq!(rows.len(), 1, "{case}: the lone row shares a piece of {} rows", rows.len());
                lone += 1;
            }
        }
    }
    lone
}

/// A sorted row past half its node's scan budget in a fragment over its partition's base is handed
/// out on a scan's page, held once, the fragment a piece of its own: over an archived partition, and
/// under new rows written over the archive since
/// ([item 481](../../docs/src/appendix/resolved/fragment-row-held-once.md))
///
/// A fragment lies over every record of its base, so a page's fold held it to its end and wrote its
/// rows again into pieces, and its page drew the fragment's read and as much again as the room its
/// fold makes pieces in. Past half the budget that was refused by name before the archive was read,
/// though the node admitted the row. A fragment of one live row past a step's bytes is handed out
/// where it lies now, and a page whose fold room could never fit the budget beside its reads draws
/// the room a lone row's fragment needs.
#[tokio::test(flavor = "multi_thread")]
async fn a_lone_row_in_a_fragment_past_half_the_budget_is_served() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = fragment_conf(&temp_dir);
    // two partitions of a hundred kibibyte rows at even places, each alone in its tablet, archived by a
    // start
    let (under_tablet, under) = groups_in_one_tablet(0, 1);
    let (over_tablet, over) = (1..)
        .map(|from| groups_in_one_tablet(from, 1))
        .find(|(tablet, _)| *tablet != under_tablet)
        .expect("another tablet");
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = [under[0], over[0]]
        .iter()
        .flat_map(|group| (0..100).map(move |at| wide(*group, at * 2)))
        .collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    // the row past half the budget written over each, alone, which the next start writes as a fragment
    let tablets = [under_tablet, over_tablet];
    write_fragments(&conf, &tablets, &[vec![lone(under[0], 101)], vec![lone(over[0], 101)]]).await?;
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &tablets);
    for tablet in tablets {
        assert!(driver_reads(&pool, tablet) >= 2, "tablet {tablet}'s partition holds no fragment");
    }
    // two small rows written over the second's archive, either side of its lone row, an overlay
    faults::blind_sorted_inserts(TableId::of("Wide").0, true);
    let overlaid = insert_all(&client, &[wide(over[0], 51), wide(over[0], 151)]).await;
    faults::blind_sorted_inserts(TableId::of("Wide").0, false);
    overlaid?;
    // each handed out whole, every row, the fragment read and its row a piece of its own
    let mut largest = 0;
    for (tablet, rows, case) in [
        (under_tablet, 101, "a lone row in a fragment over an archived partition"),
        (over_tablet, 103, "a lone row in a fragment under new rows"),
    ] {
        let page = served(&pool, "Wide", tablet, case)?;
        assert_eq!(page.partitions.len(), 1, "{case}");
        assert_eq!(page.partitions[0].rows, rows, "{case}");
        assert!(page.reads >= 2, "{case}: read in {} reads, so neither its base nor its fragment", page.reads);
        assert_eq!(lone_pieces(&page, LONE_BODY_BYTES, case), 1, "{case}: the lone row in a piece of its own");
        largest = largest.max(page.bytes);
    }
    // neither page held its row twice, its fragment's read beside a piece it was written again into
    let budget = pool.scan_budget();
    let bound = largest + LONE_ROOM;
    eprintln!("in a fragment: largest {largest} bytes, peak {} of {}", budget.peak(), budget.limit());
    assert!(budget.peak() <= bound, "a page drew {} for at most {largest} bytes, past {bound}", budget.peak());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A fragment of many rows past half its node's scan budget is still refused by name at every ask,
/// and every draw its page made comes back
/// ([item 481](../../docs/src/appendix/resolved/fragment-row-held-once.md))
///
/// Only a fragment of one live row is handed out where it lies; a fragment of many is folded into
/// pieces, held to its fold's end beside them. A page whose fold room could never fit its budget
/// draws the room a lone row's fragment needs and its fold draws the rest as it makes it, so such a
/// fragment is refused once its pieces pass the budget, after its read rather than before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_fragment_of_many_rows_past_the_budget_is_refused_by_name() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = fragment_conf(&temp_dir);
    // a hundred kibibyte rows at even places, archived by a start
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    let rows: Vec<Wide> = (0..100).map(|at| wide(groups[0], at * 2)).collect();
    insert_all(&client, &rows).await?;
    pool.exit()?;
    drop(client);
    // 1,750 kibibyte rows at odd places over it, about 1.8 MB, which the next start writes as one
    // fragment
    let many: Vec<Wide> = (0..1_750).map(|at| wide(groups[0], at * 2 + 1)).collect();
    write_fragments(&conf, &[tablet], &[many]).await?;
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    until_evicted(&pool, &[tablet]);
    assert!(driver_reads(&pool, tablet) >= 2, "the partition holds no fragment");
    // refused by name every time it is asked, never shed to be asked again
    for _ in 0..3 {
        let (refusal, sheds) = scan_tablet(&pool, tablet, Duration::from_secs(2)).expect_err("a fragment of many rows past the budget was handed out");
        assert_eq!(refusal.code, ErrorCode::ResponseTooLarge, "{refusal:?} after {sheds} sheds");
        assert_eq!(sheds, 0, "the page was shed {sheds} times before it was refused");
        assert!(refusal.msg.contains(&format!("{:016x}", key_of(groups[0]))), "{refusal:?}");
    }
    // nothing was ever drawn past the budget, and every draw came back
    let budget = pool.scan_budget();
    assert!(budget.peak() <= budget.limit());
    assert_eq!(budget.used(), 0);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// What a measured case writes: its rows and their placement, resident or under an archive
#[derive(Debug, Clone, Copy)]
enum LoneCase {
    /// Every row written after the start, kept in its log
    Resident,
    /// Every row archived by a start, a few small rows written over it since
    Overlaid,
    /// The small rows archived by a start, the lone row written over them since
    NewOver,
    /// Every row archived by a start, a few small rows over its base merged as a fragment by the next
    UnderFragment,
}

/// One partition of 4,096 kibibyte rows at even places, alone in its tablet on a node of its own, with
/// a row of `lone` bytes at an odd place among them if asked, placed as its case says; then a start
/// that reads it as that case reads it
///
/// Returns the node, its client, the tablet and the partition's live rows.
///
/// # Arguments
///
/// * `conf` - The node's conf
/// * `case` - Where the rows lie
/// * `lone` - The lone row's body, none for none
async fn lone_partition(
    conf: &Conf,
    case: LoneCase,
    lone: Option<usize>,
) -> Result<(Shoal<EdgeDbClient>, ShoalPool<EdgeDb>, u16, u64), TestError> {
    let (tablet, groups) = groups_in_one_tablet(0, 1);
    let group = groups[0];
    let small: Vec<Wide> = (0..4_096).map(|at| wide(group, at * 2)).collect();
    let big = lone.map(|bytes| Wide {
        group,
        // at an odd place no small row written over the partition takes, which lie 512 apart
        seq: format!("{:06}", 4_099),
        body: "L".repeat(bytes),
    });
    let over: Vec<Wide> = (0..16).map(|at| wide(group, at * 512 + 1)).collect();
    let mut live = 4_096 + u64::from(big.is_some());
    let (mut client, mut pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    insert_all(&client, &small).await?;
    // a lone row written with the small rows, unless it is written over their archive
    if let (Some(big), false) = (&big, matches!(case, LoneCase::NewOver)) {
        insert_all(&client, std::slice::from_ref(big)).await?;
    }
    if !matches!(case, LoneCase::Resident) {
        // archived by a start and evicted
        pool.exit()?;
        drop(client);
        (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
        match case {
            LoneCase::Overlaid => {
                until_evicted(&pool, &[tablet]);
                insert_all(&client, &over).await?;
                live += 16;
            }
            LoneCase::NewOver => {
                until_evicted(&pool, &[tablet]);
                if let Some(big) = &big {
                    insert_all(&client, std::slice::from_ref(big)).await?;
                }
            }
            LoneCase::UnderFragment => {
                // a few rows over its base, which the next start's merge writes as a fragment
                insert_all(&client, &over).await?;
                live += 16;
                pool.exit()?;
                drop(client);
                (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
                until_evicted(&pool, &[tablet]);
            }
            LoneCase::Resident => {}
        }
    }
    Ok((client, pool, tablet, live))
}

/// What a scan's page of a partition holding a row past a step's bytes draws from its node's scan
/// budget against the partition's bytes, beside one with no such row, and how long the page takes,
/// as one JSON line a case
/// ([item 377](../../docs/src/appendix/resolved/resident-row-held-once.md))
///
/// A partition of 4,096 kibibyte rows, with and without a lone row of 16 MiB among them, resident,
/// archived under a few new rows, the lone row new over the archive, and archived under a fragment;
/// each alone in its tablet on a node of its own, one shard off cores 0 to 7 and a budget of 256 MiB,
/// walked whole as a scan's page five times: the most its budget held (its peak, which no other page
/// shares), each page's time, its pace's, and its merge's cpu. Its storage is under
/// `SHOAL_LONE_DIR` (an XFS, as a node's roots are); it is run in release at the tree before item
/// 377's fix and on it, each built as one codegen unit, and a peak is a count of bytes, which repeats.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "a measurement, run in release on a quiet host with SHOAL_LONE_DIR set"]
async fn what_a_lone_row_draws() -> Result<(), TestError> {
    let _turn = turn();
    let root = std::env::var_os("SHOAL_LONE_DIR").map_or_else(|| env!("CARGO_TARGET_TMPDIR").into(), std::path::PathBuf::from);
    // each placement with and without the lone row
    let cases: [(&str, LoneCase, Option<usize>); 8] = [
        ("resident-4MiB", LoneCase::Resident, None),
        ("resident-4MiB-lone-16MiB", LoneCase::Resident, Some(16 << 20)),
        ("overlaid-4MiB", LoneCase::Overlaid, None),
        ("overlaid-4MiB-lone-16MiB", LoneCase::Overlaid, Some(16 << 20)),
        ("new-over-4MiB", LoneCase::NewOver, None),
        ("new-over-4MiB-lone-16MiB", LoneCase::NewOver, Some(16 << 20)),
        ("fragment-4MiB", LoneCase::UnderFragment, None),
        ("fragment-4MiB-lone-16MiB", LoneCase::UnderFragment, Some(16 << 20)),
    ];
    for (name, case, lone) in cases {
        let temp_dir = tempfile::TempDir::new_in(&root)?;
        // one shard off the cores the host's other work runs on, a frame that admits the lone row,
        // and a budget past twice it
        let mut conf = conf(&temp_dir);
        conf.resources.cores = Some(1);
        conf.resources.exclude_cores = (0..8).collect();
        utils::place_timing(&mut conf);
        conf.resources.scan_memory = Some(256 << 20);
        conf.networking.max_frame_bytes = shoal::shared::protocol::DEFAULT_MAX_FRAME_BYTES;
        let (client, pool, tablet, live) = lone_partition(&conf, case, lone).await?;
        utils::report_placement(pool.shard_cpus());
        // five pages of it, each handed out whole, timed, with what its pace held it and the cpu its
        // merge took of the shard (F157)
        let (mut millis, mut paced, mut merge, mut bytes) = (Vec::new(), Vec::new(), Vec::new(), 0u64);
        for _ in 0..5 {
            let cpu_before = walks(&pool).scan.merge_cpu_ns;
            let started = Instant::now();
            let page = scan_page(&pool, tablet, None).map_err(|refusal| {
                TestError::from(std::io::Error::other(format!("{name} was refused: {refusal:?}")))
            })?;
            millis.push(started.elapsed().as_secs_f64() * 1e3);
            paced.push(page.paced.as_secs_f64() * 1e3);
            assert_eq!(page.partitions.len(), 1, "{name}");
            assert_eq!(u64::from(page.partitions[0].rows), live, "{name}");
            bytes = page.bytes;
            drop(page);
            merge.push((walks(&pool).scan.merge_cpu_ns - cpu_before) as f64 / 1e6);
        }
        let peak = pool.scan_budget().peak();
        let line = serde_json::json!({
            "case": name,
            "bytes": bytes,
            "peak": peak,
            "peak_over_bytes": peak as f64 / bytes as f64,
            "ms": millis,
            "paced_ms": paced,
            "merge_cpu_ms": merge,
        });
        println!("I377 {line}");
        drop(client);
        pool.exit()?;
    }
    Ok(())
}

/// The p99 of some latencies, in microseconds
///
/// # Arguments
///
/// * `latencies` - The latencies
fn p99_us(latencies: &mut [Duration]) -> f64 {
    // the 99th of every hundred, sorted
    if latencies.is_empty() {
        return 0.0;
    }
    latencies.sort_unstable();
    let at = (latencies.len() * 99 / 100).min(latencies.len() - 1);
    latencies[at].as_secs_f64() * 1e6
}

/// What the reference cell's mixture came to over a window
#[derive(Debug, Default)]
struct CellRun {
    /// Every get's latency
    gets: Vec<Duration>,
    /// Every insert's latency
    inserts: Vec<Duration>,
}

/// Run the reference cell's mixture for a while: half gets of the rows preloaded and half inserts of
/// new ones, kibibyte rows, four in flight, every key on one executor
///
/// # Arguments
///
/// * `client` - The client
/// * `preloaded` - The keys preloaded, which gets read
/// * `fresh` - The keys no row holds yet, which inserts take in turn
/// * `window` - How long it runs
async fn run_cell(
    client: std::sync::Arc<Shoal<EdgeDbClient>>,
    preloaded: std::sync::Arc<Vec<u64>>,
    fresh: std::sync::Arc<std::sync::Mutex<std::vec::IntoIter<u64>>>,
    window: Duration,
) -> CellRun {
    let until = Instant::now() + window;
    let mut tasks = tokio::task::JoinSet::new();
    for worker in 0..4u64 {
        let (client, preloaded, fresh) = (client.clone(), preloaded.clone(), fresh.clone());
        tasks.spawn(async move {
            let mut run = CellRun::default();
            // a seeded walk over the preloaded keys, a worker's own
            let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ worker;
            let mut insert = worker % 2 == 0;
            while Instant::now() < until {
                let sent = Instant::now();
                if insert {
                    let Some(id) = fresh.lock().expect("the fresh keys").next() else {
                        break;
                    };
                    let row = Cell { id, body: "c".repeat(1024) };
                    let mut answers = client.send(client.query().add(row)).await.expect("an insert was sent");
                    while answers.next().await.expect("an insert was answered").is_some() {}
                    run.inserts.push(sent.elapsed());
                } else {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    let id = preloaded[(seed % preloaded.len() as u64) as usize];
                    let mut answers =
                        client.send(client.query().add(CellGet::new(vec![id]))).await.expect("a get was sent");
                    while answers.next().await.expect("a get was answered").is_some() {}
                    run.gets.push(sent.elapsed());
                }
                insert = !insert;
            }
            run
        });
    }
    // every worker's latencies together
    let mut all = CellRun::default();
    while let Some(run) = tasks.join_next().await {
        let run = run.expect("a cell worker");
        all.gets.extend(run.gets);
        all.inserts.extend(run.inserts);
    }
    all
}

/// What a scan's page of a partition past a four-shard node's scan budget costs before it is refused,
/// and what back-to-back asks of one cost the reference cell's mixture on its shard: each refusal's
/// time and the encode steps it took, and the cell's p99s alone and beside the asks, as one JSON line
/// ([O163](../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused),
/// [X19's E2](../../docs/src/future-work/scans/the-edges.md#e2-one-sorted-partition-past-a-page))
///
/// The node keeps every row resident and its four shards' default budget, 32 MiB. Three partitions of
/// kibibyte rows, each alone in its tablet, are archived by two starts, the second replaying nothing:
/// two rewritten whole after them, every row over its archived copy, of 8 and 15 MiB, which X19 calls
/// resident, and one of 17 MiB with a few rows written over its archive unread, which it calls overlaid.
/// Its storage is under `SHOAL_EDGES_DIR` (an XFS, as a node's roots are), and it is run in release
/// beside the tree before O163, its order alternating, as O163's entry says.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "a timing, run in release on a quiet host with SHOAL_EDGES_DIR set"]
async fn what_a_refusal_past_the_budget_costs() -> Result<(), TestError> {
    let _turn = turn();
    let root = std::env::var_os("SHOAL_EDGES_DIR").map_or_else(|| env!("CARGO_TARGET_TMPDIR").into(), std::path::PathBuf::from);
    let temp_dir = tempfile::TempDir::new_in(&root)?;
    // four shards at their default scan budget, every row kept resident
    let mut conf = conf(&temp_dir);
    conf.resources.cores = Some(4);
    conf.resources.scan_memory = None;
    conf.resources.memory = 8 << 30;
    // three partitions, each alone in its tablet
    let sizes: [(&str, u64); 3] = [("resident-8MiB", 8 << 10), ("resident-15MiB", 15 << 10), ("overlaid-17MiB", 17 << 10)];
    let mut tablets: Vec<(u16, u64)> = Vec::new();
    for from in 0.. {
        let (tablet, groups) = groups_in_one_tablet(from, 1);
        if tablets.iter().all(|(seen, _)| *seen != tablet) {
            tablets.push((tablet, groups[0]));
        }
        if tablets.len() == sizes.len() {
            break;
        }
    }
    // on cores nothing else pins, said where (item 472)
    utils::place_timing(&mut conf);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    utils::report_placement(pool.shard_cpus());
    let rows: Vec<Wide> = sizes
        .iter()
        .zip(&tablets)
        .flat_map(|((_, rows), (_, group))| (0..*rows).map(move |seq| wide(*group, seq)))
        .collect();
    insert_all(&client, &rows).await?;
    // a start replays what its logs still held into memory, over the archive of what they had
    // compacted, and compacts them; after a second, nothing is replayed and each is archived alone
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<EdgeDb>(conf).await?;
    // the two resident ones rewritten whole over their archives, and a few rows over the overlaid
    // one's archive, which nothing has read
    let rewritten: Vec<Wide> = sizes[..2]
        .iter()
        .zip(&tablets)
        .flat_map(|((_, rows), (_, group))| (0..*rows).map(move |seq| wide(*group, seq)))
        .chain((sizes[2].1..sizes[2].1 + 16).map(|seq| wide(tablets[2].1, seq)))
        .collect();
    insert_all(&client, &rewritten).await?;
    // each refused five times, each refusal timed with the encode steps it took
    let mut refusals = serde_json::Map::new();
    for ((name, _), (tablet, _)) in sizes.iter().zip(&tablets) {
        let (mut millis, mut steps) = (Vec::new(), Vec::new());
        for _ in 0..5 {
            let before = scan_encode_steps(&pool);
            let started = Instant::now();
            let refusal = scan_page(&pool, *tablet, None).expect_err("a partition past the budget was handed out");
            millis.push(started.elapsed().as_secs_f64() * 1e3);
            steps.push(scan_encode_steps(&pool) - before);
            assert_eq!(refusal.code, ErrorCode::ResponseTooLarge, "{name}: {refusal:?}");
        }
        refusals.insert((*name).to_string(), serde_json::json!({ "ms": millis, "steps": steps }));
    }
    // the cell's keys on the executor hosting the 15 MiB partition's tablet, preloaded a quarter of
    // X19's hundred thousand rows
    let executor = pool.hosting().owner_of_tablet(usize::from(tablets[1].0));
    let mut keys = (0u64..).filter(|id| {
        let key = Cell { id: *id, body: String::new() }.get_partition_key();
        pool.hosting().owner_of_tablet(tablet_of(key)) == executor
    });
    let preloaded: Vec<u64> = keys.by_ref().take(25_000).collect();
    for chunk in preloaded.chunks(500) {
        let mut bundle = client.query();
        for id in chunk {
            bundle = bundle.add(Cell { id: *id, body: "c".repeat(1024) });
        }
        let mut answers = client.send(bundle).await?;
        while answers.next().await?.is_some() {}
    }
    let preloaded = std::sync::Arc::new(preloaded);
    let fresh = std::sync::Arc::new(std::sync::Mutex::new(keys.take(400_000).collect::<Vec<u64>>().into_iter()));
    // the cell alone, then beside back-to-back asks of the 15 MiB partition on its shard
    let window = Duration::from_secs(20);
    let client = std::sync::Arc::new(client);
    let mut alone = run_cell(client.clone(), preloaded.clone(), fresh.clone(), window).await;
    // the cell on the runtime's other workers, and the asks on this one, back to back until it ends
    let cell_run = tokio::spawn(run_cell(client.clone(), preloaded.clone(), fresh.clone(), window));
    let mut asks = 0u64;
    while !cell_run.is_finished() {
        let _ = scan_page(&pool, tablets[1].0, None);
        asks += 1;
    }
    let mut beside = cell_run.await.expect("the cell beside the asks");
    let cell = |run: &mut CellRun| {
        serde_json::json!({
            "gets": run.gets.len(),
            "inserts": run.inserts.len(),
            "get_p99_us": p99_us(&mut run.gets),
            "insert_p99_us": p99_us(&mut run.inserts),
        })
    };
    let line = serde_json::json!({
        "refusals": refusals,
        "alone": cell(&mut alone),
        "beside": cell(&mut beside),
        "asks": asks,
    });
    println!("O163 {line}");
    drop(client);
    pool.exit()?;
    Ok(())
}
