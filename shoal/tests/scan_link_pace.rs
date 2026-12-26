//! Integration tests for a scan's answers paced by a share of their link (F147)
//!
//! A scan of resident rows is read from memory, and before F147 nothing paced it, so it went as
//! fast as its client's link carried it and every other answer on that link waited behind it
//! ([item 390](../../docs/src/appendix/resolved/resident-scan-fills-the-link.md)). A node now paces
//! every connection writing a scan's answer to its part of its link's share
//! ([F147](../../docs/src/features/scan-link-pace.md)). A node and its client in process meet on
//! loopback, which a node never paces, so these ask it to take loopback for a link of the speed
//! their config names: a process wide fault, so this binary is its own and every test takes a
//! turn. Since [F177](../../docs/src/features/latency-levels-at-a-link.md) only a Bulk scan's answers
//! are paced, a Standard scan's never.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::{BulkLevel, Conf, Levels, LinkSpeed, Share};
use shoal::server::faults;
use shoal::shared::levels::LatencyLevel;
use shoal::shared::protocol::stats::ScanFigures;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::collections::BTreeSet;
use std::net::{IpAddr, UdpSocket};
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
    start_at(temp_dir, paced, None).await
}

/// A node of two executors listening on an address, loopback's unless one is named, its loopback
/// paced or not, and the rows written to it through a client that reaches it there
///
/// # Arguments
///
/// * `temp_dir` - The node's storage directory
/// * `paced` - Whether its loopback is a link its scans' answers are paced on
/// * `address` - The address it listens on, if not loopback's
async fn start_at(
    temp_dir: &tempfile::TempDir,
    paced: bool,
    address: Option<IpAddr>,
) -> Result<(Shoal<PaceDbClient>, ShoalPool<PaceDb>), TestError> {
    // the fault is read as the node reads its links, at its start
    faults::pace_loopback(paced);
    // the link's share under levels.bulk since F175, and its speed under networking since F177
    let mut conf: Conf = utils::build_config(temp_dir)
        .levels(Levels::default().bulk(BulkLevel::default().link_share(Some(Share::parse(SHARE).expect("a share")))));
    conf.networking = conf.networking.link_speed(Some(LinkSpeed::parse(SPEED).expect("a speed")));
    // a node listening on another of the host's addresses, which its client reaches it at
    if let Some(address) = address {
        conf.networking = conf.networking.interface(address.to_string());
    }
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
    scan_all_at(client, None).await
}

/// Scan every row once at a latency level, or a whole scan's default of Bulk, saying how many bytes of
/// bodies came and how long it took (F177)
///
/// # Arguments
///
/// * `client` - The client
/// * `level` - The level its pages ask for, if any
async fn scan_all_at(client: &Shoal<PaceDbClient>, level: Option<LatencyLevel>) -> Result<(u64, Duration), TestError> {
    let began = Instant::now();
    // the level named on the scan's builder, when one is
    let mut builder = client.scan(ReelScan::new());
    if let Some(level) = level {
        builder = builder.latency(level);
    }
    let mut scan = builder.start().await?;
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

/// A Standard scan's answers are never paced on their link, alone or beside a Bulk scan's, which are
/// held to the link's share as before; and one client's two scans take connections of their own by
/// level, so the Standard scan's pages share no connection the Bulk scan's pace holds
/// ([F177](../../docs/src/features/latency-levels-at-a-link.md))
#[tokio::test(flavor = "multi_thread")]
async fn a_standard_scan_beside_a_bulk_one_is_not_paced() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = start(&temp_dir, true).await?;
    // alone, a Standard scan comes in faster than a share of its link would let it, and sets no rate
    let (bytes, took) = scan_all_at(&client, Some(LatencyLevel::Standard)).await?;
    assert!(bytes > 4_000_000, "only {bytes} bytes came, too few to tell a pace by");
    let share_time = Duration::from_secs_f64(bytes as f64 / RATE as f64);
    assert!(took < share_time, "a Standard scan's {bytes} bytes took {took:?}, as long as a share of {RATE} bytes a second takes");
    let alone = figures(&pool);
    assert_eq!((alone.link_paced, alone.link_rates_set, alone.link_streaming), (0, 0, 0), "{alone:?}");
    // its pages went on the client's connections for Standard and Critical pages, none of the Bulk pages'
    assert!(client.foreground_scan_connections() >= 1, "a Standard page went on no connection of its level's");
    assert_eq!(client.scan_connections(), client.foreground_scan_connections(), "a Standard page went on a Bulk page's connection");
    // beside it, a Bulk scan from the same client is held to the share, and the Standard one is not
    let (bulk, standard) = tokio::join!(
        scan_all_at(&client, Some(LatencyLevel::Bulk)),
        scan_all_at(&client, Some(LatencyLevel::Standard))
    );
    let ((bulk_bytes, bulk_took), (standard_bytes, standard_took)) = (bulk?, standard?);
    let fastest = Duration::from_secs_f64(bulk_bytes as f64 / (RATE as f64 * 1.3));
    assert!(bulk_took >= fastest, "a Bulk scan's {bulk_bytes} bytes came in {bulk_took:?}, faster than a share of {RATE} bytes a second allows");
    let share_time = Duration::from_secs_f64(standard_bytes as f64 / RATE as f64);
    assert!(
        standard_took < share_time,
        "a Standard scan's {standard_bytes} bytes beside a Bulk scan took {standard_took:?}, as long as a share of {RATE} bytes a second takes"
    );
    // the Bulk scan's connections are the only ones the node paced, and none streams once it is done
    let bulk_connections = client.scan_connections() - client.foreground_scan_connections();
    assert!(bulk_connections >= 1, "a Bulk page went on no connection of its level's");
    let beside = figures(&pool);
    assert!(beside.link_paced >= 1, "{beside:?}");
    assert!(beside.link_paced <= u64::from(bulk_connections), "a connection carrying no Bulk page was paced: {beside:?}");
    assert_eq!(beside.link_streaming, 0, "{beside:?}");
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

/// An address of this host's that is not loopback's: the one its packets would leave from toward
/// a documentation address, none on a host with no route off it
fn a_network_address() -> Option<IpAddr> {
    // connecting a datagram socket sends nothing: the kernel only chooses the address it would
    // leave from
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("192.0.2.1:9").ok()?;
    let address = socket.local_addr().ok()?.ip();
    (!address.is_loopback() && !address.is_unspecified()).then_some(address)
}

/// A client on its node's own host that reaches it at one of the host's network addresses meets
/// it over loopback all the same, which shares no wire: the node paces no connection and sets no
/// rate, as over 127.0.0.1. F147 judged a connection's link by its local address alone, so it
/// paced such a client's scans as the network's link they never used
/// ([item 423](../../docs/src/appendix/resolved/own-host-scans-unpaced.md))
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_from_its_own_host_at_a_network_address_is_not_paced() -> Result<(), TestError> {
    let _turn = turn();
    // a host with no route off it has no network address to reach its node at
    let Some(address) = a_network_address() else {
        eprintln!("skipped: this host has no network address to reach its node at");
        return Ok(());
    };
    let temp_dir = utils::test_dir();
    let (client, pool) = start_at(&temp_dir, false, Some(address)).await?;
    // the node listens there, so its client's connections reach it there
    assert_eq!(pool.bound_addr().ip(), address);
    let (bytes, _) = scan_all(&client).await?;
    assert!(bytes > 4_000_000, "only {bytes} bytes came");
    // and its answers were paced on no link
    let figures = figures(&pool);
    assert_eq!((figures.link_rate, figures.link_paced, figures.link_rates_set), (0, 0, 0), "{figures:?}");
    drop(pool);
    Ok(())
}
