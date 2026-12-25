//! Integration tests for listing what a node is running, and stopping it from another client (F176)
//!
//! `client.running()` names every scan a node is reading pages of and every read split over its shards
//! that is still owed an answer, and `client.stop(..)` ends one, its own client told `Stopped`
//! ([F176](../../docs/src/features/running-operations.md)). A page is held at its reads, and a read's
//! shares before they are sent, so each is in flight for as long as a test needs it.
//!
//! The holds are the process's, so every test takes a turn.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::running::ClusterOp;
use shoal::client::{Errors, Shoal};
use shoal::server::conf::Auth;
use shoal::server::faults;
use shoal::server::replication::ReadVerb;
use shoal::shared::auth::Credentials;
use shoal::shared::grants::Privileges;
use shoal::shared::identity::TableId;
use shoal::shared::protocol::admin::WalkClass;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::running::{RunningId, RunningKind, RunningProgress};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, MutexGuard};
use tokio::task::JoinHandle;
use uuid::Uuid;

mod utils;

use utils::TestError;

/// The rows the tests scan
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "RunDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A schema of one table
#[db]
pub struct RunDb {
    /// The table
    pub films: PersistentUnsortedTable<Film, FileSystem>,
}

/// How many films a node is given
const FILMS: u64 = 400;

/// The lock every test takes a turn by
static SERIAL: Mutex<()> = Mutex::const_new(());

/// Holds every scan page of films at its reads until it is dropped, whichever way its test ends
struct Held;

impl Held {
    /// Hold them
    fn pages() -> Self {
        faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, true);
        Held
    }
}

impl Drop for Held {
    /// Let them go
    fn drop(&mut self) {
        faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    }
}

/// A node of two shards with its films, two clients of it, and the turn held
struct Node {
    /// The first client
    one: Arc<Shoal<RunDbClient>>,
    /// The second
    two: Arc<Shoal<RunDbClient>>,
    /// The node
    pool: ShoalPool<RunDb>,
    /// Where it answers
    addr: String,
    /// Where it keeps its files
    _dir: tempfile::TempDir,
    /// The turn
    _turn: MutexGuard<'static, ()>,
}

/// Start a node and give it its films
async fn start() -> Result<Node, TestError> {
    let turn = SERIAL.lock().await;
    let dir = utils::test_dir();
    let (one, pool) = utils::start_with_conf::<RunDb>(utils::build_config(&dir)).await?;
    load(&one).await?;
    let addr = pool.bound_addr().to_string();
    let two = Arc::new(Shoal::<RunDbClient>::new(&addr).await?);
    Ok(Node {
        one: Arc::new(one),
        two,
        pool,
        addr,
        _dir: dir,
        _turn: turn,
    })
}

/// Write the films
///
/// # Arguments
///
/// * `client` - The client
async fn load(client: &Shoal<RunDbClient>) -> Result<(), TestError> {
    let mut bundle = client.query();
    for id in 0..FILMS {
        bundle = bundle.add(Film { id, body: "b".repeat(200) });
    }
    let mut answers = client.send(bundle).await?;
    while let Some(answer) = answers.next().await? {
        assert!(answer.error().is_none(), "a write failed");
    }
    Ok(())
}

/// Scan every film on a task of its own, returning how many there were
///
/// # Arguments
///
/// * `client` - The client
fn scan_whole(client: &Arc<Shoal<RunDbClient>>) -> JoinHandle<Result<u64, Errors>> {
    let client = client.clone();
    tokio::spawn(async move {
        let mut scan = client.scan(FilmScan::new()).start().await?;
        let mut films = 0;
        while let Some(film) = scan.next().await {
            film?;
            films += 1;
        }
        Ok(films)
    })
}

/// List what a client sees running until it is as a test wants it
///
/// # Arguments
///
/// * `client` - The client that asks
/// * `until` - What it is to see
async fn seen(client: &Shoal<RunDbClient>, until: impl Fn(&[ClusterOp]) -> bool) -> Vec<ClusterOp> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let running = client.running().await.expect("the node lists what it runs");
        assert!(running.unreached.is_empty() && running.silent_shards.is_empty(), "{running:?}");
        if until(&running.operations) {
            return running.operations;
        }
        assert!(Instant::now() < deadline, "never saw it: {:?}", running.operations);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Hold an error to being a stop, returning what it says
///
/// # Arguments
///
/// * `error` - The error, if there was one
fn told_stopped(error: Option<Errors>) -> String {
    match error {
        Some(Errors::Server { code: ErrorCode::Stopped, msg, .. }) => msg,
        other => panic!("the client was not told it was stopped: {other:?}"),
    }
}

/// A scan in flight is listed to another client and stopped by it: its own client is told, and no other
/// scan ends
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_is_listed_and_stopped_as_its_page_is_read() -> Result<(), TestError> {
    let node = start().await?;
    let held = Held::pages();
    let doomed = scan_whole(&node.one);
    let first = seen(&node.two, |ops| ops.len() == 1).await.remove(0).op;
    assert_eq!((first.kind, first.on.as_str(), first.principal), (RunningKind::Scan, "Film", None));
    assert_eq!(first.idle_ms, 0);
    let RunningProgress::Pages { answered, reading, rows, tablets_left, tablets_asked, .. } = first.progress else {
        panic!("a scan has no pages: {:?}", first.progress);
    };
    assert_eq!((answered, rows, tablets_left), (0, 0, tablets_asked));
    assert!(reading > 0 && tablets_asked > 0);
    // a second scan, which the stop of the first leaves alone
    let spared = scan_whole(&node.one);
    seen(&node.two, |ops| ops.len() == 2).await;
    let stopped = node.two.stop(first.id).await?;
    assert!(stopped.found && stopped.ended > 0 && stopped.unreached.is_empty(), "{stopped:?}");
    // told while the reads are held still, so it is the stop that ended it
    let error = tokio::time::timeout(Duration::from_secs(5), doomed)
        .await
        .expect("the stopped scan's client was told nothing")
        .expect("the scan's task")
        .err();
    assert!(told_stopped(error).contains("another client"));
    let left = seen(&node.two, |ops| ops.len() == 1).await;
    assert_ne!(left[0].op.id, first.id);
    drop(held);
    assert_eq!(spared.await.expect("the scan's task")?, FILMS);
    // a scan that read everything is listed no more
    seen(&node.two, <[ClusterOp]>::is_empty).await;
    node.pool.exit()?;
    Ok(())
}

/// A scan waiting for its client is listed idle and stopped, and neither its next page nor its token, on
/// another connection, goes on
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_between_pages_is_stopped_and_so_is_its_token() -> Result<(), TestError> {
    let node = start().await?;
    // pages of a few rows, so the scan has most of the table left when its reader pauses
    let mut scan = node.one.scan(FilmScan::new()).page(4, 1 << 16, 1 << 20).start().await?;
    scan.next().await.expect("a first film")?;
    let idle = |ops: &[ClusterOp]| ops.len() == 1 && ops[0].op.idle_ms > 0;
    let waiting = seen(&node.two, idle).await.remove(0).op;
    let RunningProgress::Pages { answered, reading, rows, bytes, .. } = waiting.progress else {
        panic!("a scan has no pages: {:?}", waiting.progress);
    };
    assert_eq!(reading, 0);
    assert!(answered > 0 && rows > 0 && bytes > 0, "{waiting:?}");
    let stopped = node.two.stop(waiting.id).await?;
    assert_eq!((stopped.found, stopped.ended), (true, 0));
    let token = scan.checkpoint();
    let mut handed = 1;
    let error = loop {
        match scan.next().await {
            Some(Ok(_)) => handed += 1,
            Some(Err(error)) => break Some(error),
            None => break None,
        }
    };
    told_stopped(error);
    assert!(handed < FILMS, "a stopped scan read the table whole");
    drop(scan);
    let mut resumed = node.two.resume(&token, FilmScan::new())?.start().await?;
    told_stopped(resumed.next().await.and_then(Result::err));
    // a scan of its own is not held to it
    assert_eq!(scan_whole(&node.one).await.expect("the scan's task")?, FILMS);
    drop(resumed);
    node.pool.exit()?;
    Ok(())
}

/// A read split over the shards is listed while it is owed an answer, and stopped before its deadline
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_read_is_listed_and_stopped() -> Result<(), TestError> {
    let node = start().await?;
    // the shares held longer than the test waits for the answer
    for answer in node.pool.read_verb(None, ReadVerb::HoldShares { ms: 4000, dup: false })? {
        answer.expect("a shard holds its shares");
    }
    let reading = {
        let one = node.one.clone();
        tokio::spawn(async move { one.send_one(FilmGet::new((0..64).collect())).await.map(|_| ()) })
    };
    let read = seen(&node.two, |ops| ops.len() == 1).await.remove(0).op;
    assert_eq!((read.kind, read.on.as_str()), (RunningKind::Read, "Film"));
    let RunningProgress::Shares { arrived, owed } = read.progress else {
        panic!("a split read has no shares: {:?}", read.progress);
    };
    assert!(owed > 1 && arrived < owed, "{read:?}");
    // the same bundle of another connection is not this one
    let RunningId::Read { bundle, .. } = read.id else {
        panic!("a read is not named by its bundle: {:?}", read.id);
    };
    let elsewhere = RunningId::Read { client: Uuid::new_v4(), bundle };
    assert!(!node.two.stop(elsewhere).await?.found);
    let stopped = node.two.stop(read.id).await?;
    assert_eq!((stopped.found, stopped.ended), (true, 1));
    let error = tokio::time::timeout(Duration::from_secs(2), reading)
        .await
        .expect("the stopped read's client was told nothing")
        .expect("the read's task")
        .err();
    told_stopped(error);
    seen(&node.two, <[ClusterOp]>::is_empty).await;
    // its shares come late and are dropped, and the connection reads on
    tokio::time::sleep(Duration::from_millis(4500)).await;
    let whole = node.one.send_one(FilmGet::new((0..64).collect())).await?;
    assert_eq!(whole.access::<Film>()?.map_or(0, |films| films.len()), 64);
    node.pool.exit()?;
    Ok(())
}

/// A scan whose client went away is listed no more, and nothing is found of one that never was
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_goes_takes_its_scans() -> Result<(), TestError> {
    let node = start().await?;
    let gone = Shoal::<RunDbClient>::new(&node.addr).await?;
    let mut scan = gone.scan(FilmScan::new()).page(4, 1 << 16, 1 << 20).start().await?;
    scan.next().await.expect("a first film")?;
    seen(&node.two, |ops| ops.len() == 1).await;
    drop(scan);
    drop(gone);
    seen(&node.two, <[ClusterOp]>::is_empty).await;
    let nothing = node.two.stop(RunningId::Scan(Uuid::now_v7())).await?;
    assert_eq!((nothing.found, nothing.ended), (false, 0));
    node.pool.exit()?;
    Ok(())
}

/// A principal that is no admin lists and stops its own alone, another's answered as one that is not there
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_principal_sees_and_stops_its_own_alone() -> Result<(), TestError> {
    let _turn = SERIAL.lock().await;
    let dir = utils::test_dir();
    let password = "correct horse battery staple";
    let mut auth = Auth::default().required(true);
    for user in ["alice", "bob"] {
        auth = auth.user(user, password).grant(user, "Film", Privileges::ALL);
    }
    let mut pool = ShoalPool::<RunDb>::start(utils::build_config(&dir).auth(auth))?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let connect = |user: &'static str| {
        let addr = addr.clone();
        async move { Shoal::<RunDbClient>::with_credentials(&addr, Credentials::scram(user, password)).await }
    };
    let (alice, bob) = (Arc::new(connect("alice").await?), Arc::new(connect("bob").await?));
    load(&alice).await?;
    let held = Held::pages();
    let (hers, his) = (scan_whole(&alice), scan_whole(&bob));
    let of_alice = seen(&alice, |ops| ops.len() == 1).await.remove(0).op;
    let of_bob = seen(&bob, |ops| ops.len() == 1).await.remove(0).op;
    assert_eq!(of_alice.principal.as_deref(), Some("alice"));
    assert_eq!(of_bob.principal.as_deref(), Some("bob"));
    // another's is not found, and goes on
    assert!(!bob.stop(of_alice.id).await?.found);
    assert!(bob.stop(of_bob.id).await?.found);
    assert!(told_stopped(his.await.expect("bob's scan").err()).contains("by bob"));
    drop(held);
    assert_eq!(hers.await.expect("alice's scan")?, FILMS);
    pool.exit()?;
    Ok(())
}
