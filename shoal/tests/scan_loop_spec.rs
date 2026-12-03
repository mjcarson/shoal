//! A scan page's loaded rows held to its filter and built as its projection on its shard's loop
//! ([O188](../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s
//! side C): what such a page hands out is what the same rows archived hand out, every row read counted, a
//! dropped row hiding its archived copy, and a row rewritten after its page planned it judged as its step
//! finds it. A test here holds every shard's encode steps, which is process wide, so the binary's tests
//! take their turns.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::Conf;
use shoal::server::faults;
use shoal::shared::protocol::stats::ScanFigures;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalProjection, ShoalUnsortedTable};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

mod utils;

use utils::TestError;

/// A thing of some kind, which a scan can filter on its kind and project to its title
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "LoopDb")]
pub struct Thing {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// One of ten kinds, which a scan can filter on
    #[shoal(filter)]
    pub kind: u32,
    /// Its title, out of line past eight bytes
    pub title: String,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A thing's title alone
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Thing")]
pub struct ThingTitle {
    /// The thing
    #[shoal(partition)]
    pub id: u64,
    /// Its title
    pub title: String,
}

/// A schema of one unsorted table
#[db]
pub struct LoopDb {
    /// The things the scans read
    #[shoal(projections(ThingTitle))]
    pub things: PersistentUnsortedTable<Thing, FileSystem>,
}

/// Every test of this binary takes its turn, since one holds every shard's encode steps
static SERIAL: Mutex<()> = Mutex::new(());

/// Take a turn, with no hold left over from a test that failed inside one
fn turn() -> MutexGuard<'static, ()> {
    let guard = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    // every encode step let go
    faults::hold_encode_steps(None);
    guard
}

/// A thing of a kind, at a version its title names
///
/// # Arguments
///
/// * `id` - The thing
/// * `kind` - Its kind
/// * `version` - The version its title names
fn thing(id: u64, kind: u32, version: u32) -> Thing {
    Thing {
        id,
        kind,
        title: format!("thing {id} v{version}"),
        body: "b".repeat(300),
    }
}

/// Write things through the client, five hundred a bundle, every one acknowledged
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The things
async fn insert(client: &Shoal<LoopDbClient>, rows: &[Thing]) -> Result<(), TestError> {
    for chunk in rows.chunks(500) {
        // a bundle of the chunk's inserts, each answered without an error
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

/// Every shard's scan figures, summed
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<LoopDb>) -> ScanFigures {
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

/// What a scan kept, and the rows its pages read
#[derive(Debug, PartialEq, Eq)]
struct Kept<T> {
    /// The rows it handed out, in the order it handed them out
    rows: Vec<T>,
    /// The rows its pages read, kept or not
    read: u64,
}

/// The things of one kind, every field
///
/// # Arguments
///
/// * `client` - The client
/// * `kind` - The kind kept
async fn filtered(client: &Shoal<LoopDbClient>, kind: u32) -> Result<Kept<Thing>, TestError> {
    // one kind, every page taken
    let filter = ThingFilter {
        kind: Some(vec![kind]),
        ..Default::default()
    };
    let mut scan = client.scan(ThingScan::new().filters(filter)).start().await?;
    let mut rows = Vec::new();
    while let Some(page) = scan.next_page().await {
        rows.extend(page?);
    }
    Ok(Kept { rows, read: scan.stats().rows_read })
}

/// Every thing's title, of one kind or of every kind
///
/// # Arguments
///
/// * `client` - The client
/// * `kind` - The kind kept, none for every kind
async fn titles(client: &Shoal<LoopDbClient>, kind: Option<u32>) -> Result<Kept<ThingTitle>, TestError> {
    // the projection, under the kind's filter if one is named
    let ask = match kind {
        Some(kind) => ThingScan::new().filters(ThingFilter {
            kind: Some(vec![kind]),
            ..Default::default()
        }),
        None => ThingScan::new(),
    };
    let mut scan = client.scan(ask.projection::<ThingTitle>()).start().await?;
    let mut rows = Vec::new();
    while let Some(page) = scan.next_page().await {
        rows.extend(page?);
    }
    Ok(Kept { rows, read: scan.stats().rows_read })
}

/// A node of one shard under a directory of its own, with room for every row resident
///
/// # Arguments
///
/// * `temp_dir` - Its directory
fn conf(temp_dir: &tempfile::TempDir) -> Conf {
    // one shard, every row resident
    let mut conf = utils::build_single_shard_config(temp_dir);
    conf.resources.memory = 1 << 30;
    conf
}

/// Wait until a scan of every row reads none of them from memory, once a node at the least memory budget
/// has evicted what it archived
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
async fn until_archived(client: &Shoal<LoopDbClient>, pool: &ShoalPool<LoopDb>) -> Result<(), TestError> {
    // a scan of rows counts what it took from memory, until nothing is
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let before = walks(pool);
        let mut scan = client.scan(ThingScan::new()).start().await?;
        while let Some(page) = scan.next_page().await {
            page?;
        }
        if walks(pool).scan.resident == before.scan.resident {
            return Ok(());
        }
        assert!(Instant::now() < deadline, "the things never left memory");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A resident page in rows that filters or projects has its rows held to its spec on the loop, and hands out
/// exactly the rows, in the same order, that the same rows archived hand out, every row read counted either
/// way: filtered, projected, and both. On the loop a dropped row copies nothing, so the filtered scan's encode
/// steps copy a small part of what its rows hold (O188)
#[tokio::test(flavor = "multi_thread")]
async fn a_page_held_to_its_spec_on_the_loop_hands_out_what_its_archive_does() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let mut conf = conf(&temp_dir);
    let (client, pool) = utils::start_with_conf::<LoopDb>(conf.clone()).await?;
    // three thousand things of ten kinds, every one resident
    let count = 3_000u64;
    let rows: Vec<Thing> = (0..count)
        .map(|id| {
            // truncation cannot happen: the remainder is under ten
            #[allow(clippy::cast_possible_truncation)]
            let kind = (id % 10) as u32;
            thing(id, kind, 1)
        })
        .collect();
    insert(&client, &rows).await?;
    // resident: each way, and what its encode steps copied off the loop
    let before = walks(&pool);
    let resident_filtered = filtered(&client, 7).await?;
    let copied = walks(&pool).scan.encodes.all.bytes - before.scan.encodes.all.bytes;
    let resident_titles = titles(&client, None).await?;
    let resident_both = titles(&client, Some(3)).await?;
    // every row read, a tenth kept, and the dropped rows copying nothing: a tenth of the rows' bytes or so
    assert_eq!(resident_filtered.rows.len() as u64, count / 10);
    assert_eq!(resident_filtered.read, count, "a filtered page read {} rows", resident_filtered.read);
    assert_eq!(resident_titles.rows.len() as u64, count);
    assert_eq!(resident_both.rows.len() as u64, count / 10);
    let held = count * 300;
    assert!(copied < held / 4, "a filtered scan's steps copied {copied} bytes of rows holding {held}");
    // archived: a start that compacts its logs, then one at the least budget, which evicts what it archived
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<LoopDb>(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<LoopDb>(conf).await?;
    until_archived(&client, &pool).await?;
    // the same rows, the same order and the same rows read, the task holding each to the spec
    assert_eq!(filtered(&client, 7).await?, resident_filtered);
    assert_eq!(titles(&client, None).await?, resident_titles);
    assert_eq!(titles(&client, Some(3)).await?, resident_both);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A loaded row its step drops on the loop hides its archived copy, which its filter would keep: no row is
/// handed out, and the merge reads no archive for it (O188)
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_row_hides_its_archived_copy() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    let (client, pool) = utils::start_with_conf::<LoopDb>(conf.clone()).await?;
    // five hundred things of kind 7, archived by a start that compacts their logs, then evicted by one at the
    // least budget, so a node started after holds none of them resident
    let count = 500u64;
    let first: Vec<Thing> = (0..count).map(|id| thing(id, 7, 1)).collect();
    insert(&client, &first).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<LoopDb>(conf.clone()).await?;
    pool.exit()?;
    drop(client);
    let mut least = conf.clone();
    least.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<LoopDb>(least).await?;
    until_archived(&client, &pool).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<LoopDb>(conf).await?;
    // the archive holds them, read from it
    let before = walks(&pool);
    assert_eq!(filtered(&client, 7).await?.rows.len() as u64, count);
    assert!(walks(&pool).scan.reads > before.scan.reads, "the things were not archived");
    // every one rewritten as kind 8, loaded over its archived copy of kind 7
    let second: Vec<Thing> = (0..count).map(|id| thing(id, 8, 2)).collect();
    insert(&client, &second).await?;
    let before = walks(&pool);
    let kept = filtered(&client, 7).await?;
    let after = walks(&pool);
    // none handed out, each held on the loop and dropped, its archive never read
    assert!(kept.rows.is_empty(), "a filter of kind 7 kept {:?}", kept.rows.first());
    assert_eq!(kept.read, count);
    assert_eq!(after.scan.encodes.all.bytes - before.scan.encodes.all.bytes, 0, "a dropped row was copied");
    assert_eq!(after.scan.reads - before.scan.reads, 0, "a dropped row's archive was read");
    // and its kind's filter finds every one, handed out in key order
    let mut found = filtered(&client, 8).await?.rows;
    found.sort_unstable_by_key(|row| row.id);
    assert_eq!(found, second);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A row rewritten after its page planned it is held to the page's filter as its step's fresh lookup finds it:
/// with every encode step held once the page is planned, half the rows rewritten out of the kind and the rest
/// left, the page hands out exactly the rows left (O188)
#[tokio::test(flavor = "multi_thread")]
async fn a_row_rewritten_after_its_page_planned_it_is_held_as_its_step_finds_it() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<LoopDb>(conf(&temp_dir)).await?;
    // two hundred things of kind 7, every one resident
    let count = 200u64;
    let rows: Vec<Thing> = (0..count).map(|id| thing(id, 7, 1)).collect();
    insert(&client, &rows).await?;
    // every encode step held, and the page started, planned and held at its first step
    faults::hold_encode_steps(Some(0));
    let declined = faults::encode_steps_declined();
    let rewritten: Vec<Thing> = (0..count).filter(|id| id % 2 == 0).map(|id| thing(id, 8, 2)).collect();
    let rewrite = async {
        let deadline = Instant::now() + Duration::from_secs(30);
        while faults::encode_steps_declined() == declined {
            assert!(Instant::now() < deadline, "no encode step was held");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // the even things rewritten out of the kind while the page waits, then every step let go
        let written = insert(&client, &rewritten).await;
        faults::hold_encode_steps(None);
        written
    };
    // the scan and the rewrite together, on this task
    let (kept, written) = tokio::join!(filtered(&client, 7), rewrite);
    written?;
    let kept = kept?;
    // the odd things alone, as each step found them
    let mut ids: Vec<u64> = kept.rows.iter().map(|row| row.id).collect();
    ids.sort_unstable();
    let odd: Vec<u64> = (0..count).filter(|id| id % 2 == 1).collect();
    assert_eq!(ids, odd);
    assert!(kept.rows.iter().all(|row| row.kind == 7 && row.title.ends_with("v1")));
    pool.exit()?;
    drop(client);
    Ok(())
}
