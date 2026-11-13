//! Integration tests for a scan's answers paced by a share of their link (F147)
//!
//! A scan of resident rows is read from memory, and before F147 nothing paced it, so it went as
//! fast as its client's link carried it and every other answer on that link waited behind it
//! ([item 390](../../docs/src/appendix/resolved/resident-scan-fills-the-link.md)). A node now paces
//! every connection writing a scan's answer to its part of its link's share
//! ([F147](../../docs/src/features/scan-link-pace.md)). A node and its client in process meet on
//! loopback, which a node never paces, so these ask it to take loopback for a link of the speed
//! their config names: a process wide fault, so this binary is its own and every test takes a
//! turn.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::{Conf, LinkSpeed, Scans, Share};
use shoal::server::faults;
use shoal::shared::protocol::stats::ScanFigures;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::collections::BTreeSet;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

mod utils;

use utils::TestError;

/// A row of a kibibyte or so, held resident once written
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PaceDb")]
pub struct Reel {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A schema of one table
#[db]
pub struct PaceDb {
    /// The table every scan reads
    pub reels: PersistentUnsortedTable<Reel, FileSystem>,
}

/// The lock every test takes a turn by, since loopback's pace is process wide
static SERIAL: Mutex<()> = Mutex::new(());

/// Take a turn
fn turn() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The speed every test's loopback is taken at when it is paced
const SPEED: &str = "80Mbit";

/// The share of it every scan answer on it takes together
const SHARE: &str = "50%";

/// The bytes a second that comes to: half of ten million
const RATE: u64 = 5_000_000;

/// The rows each test writes, about five megabytes of them
const ROWS: u64 = 4_800;

/// The bytes of each row's body
const BODY: usize = 1_000;

/// A node of two executors, its loopback paced or not, and the rows written to it
///
/// # Arguments
///
/// * `temp_dir` - The node's storage directory
/// * `paced` - Whether its loopback is a link its scans' answers are paced on
async fn start(temp_dir: &tempfile::TempDir, paced: bool) -> Result<(Shoal<PaceDbClient>, ShoalPool<PaceDb>), TestError> {
    // the fault is read as the node reads its links, at its start
    faults::pace_loopback(paced);
    let conf: Conf = utils::build_config(temp_dir).scans(
        Scans::default()
            .link_share(Some(Share::parse(SHARE).expect("a share")))
            .link_speed(Some(LinkSpeed::parse(SPEED).expect("a speed"))),
    );
    let started = utils::start_with_conf::<PaceDb>(conf).await;
    faults::pace_loopback(false);
    let (client, pool) = started?;
    // the rows, resident once written
    let rows: Vec<Reel> = (0..ROWS).map(|id| Reel { id, body: "r".repeat(BODY) }).collect();
    for chunk in rows.chunks(200) {
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    Ok((client, pool))
}

/// Scan every row once, saying how many bytes of bodies came and how long it took
///
/// # Arguments
///
/// * `client` - The client
async fn scan_all(client: &Shoal<PaceDbClient>) -> Result<(u64, Duration), TestError> {
    let began = Instant::now();
    let mut scan = client.scan(ReelScan::new()).start().await?;
    let mut ids = BTreeSet::new();
    while let Some(row) = scan.next().await {
        assert!(ids.insert(row?.id), "a row was handed out twice");
    }
    let took = began.elapsed();
    assert_eq!(ids, (0..ROWS).collect::<BTreeSet<u64>>(), "a row was missed");
    Ok((scan.stats().bytes, took))
}

/// A node's scan figures, every shard's
///
/// # Arguments
///
/// * `pool` - The node
fn figures(pool: &ShoalPool<PaceDb>) -> ScanFigures {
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

/// A scan of resident rows leaves at no more than its link's share: a quarter more than the share
/// allowed for, never less time than that, and the node says it paced its connections at the rate
/// and holds none streaming once the scan is done (F147)
#[tokio::test(flavor = "multi_thread")]
async fn a_resident_scan_is_paced_to_its_links_share() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = start(&temp_dir, true).await?;
    let (bytes, took) = scan_all(&client).await?;
    assert!(bytes > 4_000_000, "only {bytes} bytes came, too few to be paced over");
    // it cannot have gone faster than its share, a quarter more allowed for the windows the
    // kernel lets through before a pace binds
    let fastest = Duration::from_secs_f64(bytes as f64 / (RATE as f64 * 1.3));
    assert!(took >= fastest, "{bytes} bytes came in {took:?}, faster than a share of {RATE} bytes a second allows");
    // and the node paced it at the share, and holds nothing streaming once its answers are written
    let figures = figures(&pool);
    assert_eq!(figures.link_rate, RATE);
    assert!(figures.link_paced >= 1, "{figures:?}");
    assert!(figures.link_rates_set >= 1, "{figures:?}");
    assert_eq!(figures.link_streaming, 0, "{figures:?}");
    // a scan's pages go on connections of their own, never those set apart for objects
    assert!(client.scan_connections() >= 1);
    assert_eq!(client.connections().1, 0, "a scan's page went on a connection set apart for objects");
    drop(pool);
    Ok(())
}

/// Two scans on one link share its pace: together they leave at no more than its share, each
/// connection told its part as the other comes and goes (F147)
#[tokio::test(flavor = "multi_thread")]
async fn two_scans_on_one_link_share_its_pace() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = start(&temp_dir, true).await?;
    // a second client, so the scans are on connections of their own
    let other = Shoal::<PaceDbClient>::new(pool.bound_addr().to_string()).await?;
    let began = Instant::now();
    let (one, two) = tokio::join!(scan_all(&client), scan_all(&other));
    let took = began.elapsed();
    let bytes = one?.0 + two?.0;
    // both together at no more than the link's share
    let fastest = Duration::from_secs_f64(bytes as f64 / (RATE as f64 * 1.3));
    assert!(took >= fastest, "{bytes} bytes came in {took:?}, faster than one share of {RATE} bytes a second allows");
    let figures = figures(&pool);
    assert!(figures.link_paced >= 2, "{figures:?}");
    assert_eq!(figures.link_streaming, 0, "{figures:?}");
    drop(pool);
    Ok(())
}

/// A standalone node's shards say what their clients were answered and how long each waited on
/// the node, by kind, so a lab run can tell a wait on the node from one on the way to it
/// ([item 391](../../docs/src/appendix/known-issues.md))
#[tokio::test(flavor = "multi_thread")]
async fn a_nodes_answers_and_their_waits_are_read_from_its_shards() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = start(&temp_dir, false).await?;
    // some gets, each a bundle of its own
    for id in 0..20u64 {
        let answer = client.send_one(ReelGet::new(vec![id])).await?;
        assert!(answer.error().is_none(), "a get failed");
    }
    // every shard's counters, summed by kind
    let (mut answers, mut timed) = ([0u64; 7], [0u64; 7]);
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Queries)
        .expect("the shards answered")
    {
        let shard: shoal::server::replication::QueryCounters =
            serde_json::from_value(answer.expect("a shard's counters")).expect("counters read back");
        for kind in 0..7 {
            answers[kind] += shard.answers[kind];
            timed[kind] += shard.latency[kind].iter().sum::<u64>();
        }
    }
    // the loads' inserts and the twenty gets, each timed on the node
    let (get, insert) = (0, 2);
    assert_eq!(answers[get], 20, "{answers:?}");
    assert_eq!(timed[get], 20, "{timed:?}");
    assert!(answers[insert] >= ROWS, "{answers:?}");
    drop(pool);
    Ok(())
}

/// A scan over loopback is never paced: it shares no wire, so the node paces no connection and
/// sets no rate (F147)
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_over_loopback_is_not_paced() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = start(&temp_dir, false).await?;
    let (bytes, _) = scan_all(&client).await?;
    assert!(bytes > 4_000_000);
    let figures = figures(&pool);
    assert_eq!((figures.link_rate, figures.link_paced, figures.link_rates_set), (0, 0, 0), "{figures:?}");
    drop(pool);
    Ok(())
}
