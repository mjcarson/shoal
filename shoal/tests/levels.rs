//! Integration tests for a shard's loop and its tasks by level
//! ([F174](../../docs/src/features/latency-levels-in-the-shard.md))
//!
//! A shard drains its mesh into an inbox of four levels at each turn and takes the highest level holding a
//! message, a lower level being given one within its bound. These hold what only a running node can: that a
//! Critical get is answered ahead of a held shard's queue of Standard ones while the same get named at no level
//! waits its turn, that a Bulk get under a steady higher level is answered within its bound and still behind a
//! Standard get sent after it, and that a principal who may not name Critical is ordered as Standard and refused by
//! name. Whether a message may name Critical is judged where the shard drains it, against its own table's grant as
//! the grants stand then: a principal granted `critical` on one table is ordered as Standard on another, a grant or
//! revoke made after a connection's hello is seen at its next message, and a revoke ends a connection opened for
//! Critical bundles at its next frame (item 538). Each holds one shard with the test hooks, so this is a binary of
//! its own.
//!
//! `levels_timing` is X43's leg 1 ported, a timing printed and judged by nobody, run on its own in release:
//!
//! `SHOAL_LEVELS_DIR=/optane/shoal-target/m40/levels LEVELS_OUT=<jsonl> reef test --release -p shoal --test levels -- levels_timing --ignored --nocapture`
//!
//! Its `main` side times a Critical get with its read kept on glommio's main ring (`faults::keep_critical_reads_on_main_ring`,
//! process wide, so the timing runs alone), against the `critical` side's latency ring
//! ([F181](../../docs/src/features/latency-levels-latency-ring.md)): `LEVELS_SIDES="control main critical"`.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::{Errors, LatencyLevel, PoolConfig, Routing, Shoal, StreamConfig};
use shoal::server::conf::{Auth, Conf};
use shoal::server::faults;
use shoal::server::ShoalPool;
use shoal::shared::auth::Credentials;
use shoal::shared::grants::Privileges;
use shoal::shared::identity::TableId;
use shoal::shared::protocol::error::ErrorCode;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

mod utils;

use utils::TestError;

/// A row a get reads, resident once read
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "LevelsDb")]
pub struct Warm {
    /// The row's key
    #[shoal(partition)]
    pub id: u64,
    /// What it holds
    #[shoal(update)]
    pub body: String,
}

/// A small partition the timing's Critical gets read from disk
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "LevelsDb")]
pub struct Cold {
    /// The partition's key
    #[shoal(partition)]
    pub id: u64,
    /// What it holds
    #[shoal(update)]
    pub body: String,
}

/// A line of a document the timing's Bulk scan pages through
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "LevelsDb")]
pub struct Line {
    /// The document
    #[shoal(partition)]
    pub doc: String,
    /// Where the line falls, zero padded so it sorts as its number
    #[shoal(sort)]
    pub seq: String,
    /// What it holds
    #[shoal(update)]
    pub body: String,
}

/// The schema: the rows gets read, the timing's cold partitions and the Bulk scan's documents
#[db]
pub struct LevelsDb {
    /// The rows every get reads
    pub warm: PersistentUnsortedTable<Warm, FileSystem>,
    /// The timing's Critical gets' partitions
    pub cold: PersistentUnsortedTable<Cold, FileSystem>,
    /// The timing's Bulk scan's documents
    pub lines: PersistentSortedTable<Line, FileSystem>,
}

/// The client this database is spoken to with
type Client = Shoal<LevelsDbClient>;

/// The password every user in these tests authenticates with
const PASSWORD: &str = "hunter2";

/// How many rows the tests' gets read
const ROWS: u64 = 64;

/// How many Standard get bundles a held shard's queue holds before a Critical one joins it
const QUEUED: usize = 2_000;

/// How long a shard is held while its queue fills, long past the time every bundle takes to reach it
const HOLD_MS: u64 = 3_000;

/// A body of about 400 bytes
///
/// # Arguments
///
/// * `tag` - What the body says it is
fn body(tag: &str) -> String {
    format!("{tag}:{}", "b".repeat(400))
}

/// Write every row the tests read, then read each once so every get after finds it resident
///
/// # Arguments
///
/// * `client` - A client that may write and read the rows
async fn warm_rows(client: &Client) -> Result<(), TestError> {
    // every row written, a bundle of them
    let mut query = client.query();
    for id in 0..ROWS {
        query = query.add(Warm { id, body: body("warm") });
    }
    let mut stream = client.send(query).await?;
    while stream.next().await?.is_some() {}
    // and read back once, so each is resident
    let mut stream = client.send(client.query().add(WarmGet::new((0..ROWS).collect()))).await?;
    while stream.next().await?.is_some() {}
    Ok(())
}

/// A client of one shared connection, so the answers to every bundle but a Critical one come back in the order the
/// node gave them, never reordered between connections' relays
///
/// # Arguments
///
/// * `addr` - The node
/// * `credentials` - What the client proves itself with, if the node asks
/// * `apart` - Whether its Critical bundles go on connections of their own, or on the one connection with the rest
async fn one_connection(addr: &str, credentials: Option<Credentials>, apart: bool) -> Result<Arc<Client>, TestError> {
    // the node alone, one connection every bundle that is not Critical shares, and Critical's apart or not
    let critical_connections = if apart { StreamConfig::default().critical_connections } else { 0 };
    let mut builder = Client::builder()
        .endpoint(addr)
        .routing(Routing::Endpoints)
        .pool(PoolConfig {
            min_idle: 1,
            max_size: 1,
            ..PoolConfig::default()
        })
        .streams(StreamConfig {
            critical_connections,
            ..StreamConfig::default()
        });
    // proving itself where the node asks
    if let Some(credentials) = credentials {
        builder = builder.credentials(credentials);
    }
    Ok(Arc::new(builder.build().await?))
}

/// Which get a rank was taken by
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// One of the Standard bundles the held shard's queue holds
    Queued,
    /// The get at Critical
    Critical,
    /// The same get named at no level
    Unnamed,
    /// A get at Critical its principal may not name
    Refused,
    /// A write of a row at Critical
    Write,
    /// A get of a cold partition at Critical, a table its principal holds every privilege on but `critical`
    Cold,
    /// A get of the rows at Critical naming so many keys that its bundle is past what the drain judges by table
    Wide,
}

/// How many keys a wide get names: enough that its bundle is past the 4 KiB a Critical bundle of a principal holding
/// `critical` on some tables and not others is read within at the drain (item 538)
const WIDE_KEYS: u64 = 1_024;

/// Send one get and take the rank its answer arrived at
///
/// # Arguments
///
/// * `client` - The client to send through
/// * `level` - The level the get names, if any
/// * `key` - The row it reads
/// * `cold` - Whether it reads the cold partitions in place of the rows
/// * `answered` - The count every answer takes its rank from
async fn ranked(
    client: Arc<Client>,
    level: Option<LatencyLevel>,
    key: u64,
    cold: bool,
    answered: Arc<AtomicUsize>,
) -> (usize, Result<(), Errors>) {
    // the get, of whichever table, at its level or none
    let get: LevelsDbQueryKinds = if cold {
        ColdGet::new(vec![key]).into()
    } else {
        WarmGet::new(vec![key]).into()
    };
    ranked_query(client, level, get, answered).await
}

/// Send one query and take the rank its answer arrived at
///
/// # Arguments
///
/// * `client` - The client to send through
/// * `level` - The level the query names, if any
/// * `get` - The query
/// * `answered` - The count every answer takes its rank from
async fn ranked_query(
    client: Arc<Client>,
    level: Option<LatencyLevel>,
    get: LevelsDbQueryKinds,
    answered: Arc<AtomicUsize>,
) -> (usize, Result<(), Errors>) {
    // the query at its level or none
    let outcome = match level {
        Some(level) => client.at(level).send_one(get).await.map(|_| ()),
        None => client.send_one(get).await.map(|_| ()),
    };
    // and the place its answer came in at
    (answered.fetch_add(1, Ordering::Relaxed), outcome)
}

/// Which table a held queue's Standard gets read
///
/// A get its principal may read is answered by a share its coordinator routes back through the mesh, which waits
/// behind every bundle drained before it, so its answer does not mark its bundle's turn. A get of a table its principal
/// holds nothing on is refused where its bundle is judged, so its answer does: what a test ranking a refusal against
/// the queue queues.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Queued {
    /// The rows
    Rows,
    /// The cold partitions
    Cold,
    /// The documents' lines
    Lines,
}

impl Queued {
    /// The get of one key this queue holds
    ///
    /// # Arguments
    ///
    /// * `key` - The key it reads
    fn get(self, key: u64) -> LevelsDbQueryKinds {
        // a get of the table this queue reads
        match self {
            Queued::Rows => WarmGet::new(vec![key]).into(),
            Queued::Cold => ColdGet::new(vec![key]).into(),
            Queued::Lines => LineGet::new(vec![format!("doc-{key}")]).into(),
        }
    }
}

/// Hold one shard, fill its queue with Standard gets, then send what a test asks ahead of it, and give back every
/// answer's rank
///
/// # Arguments
///
/// * `pool` - The node, of one shard
/// * `queued` - The client the Standard gets go through
/// * `queued_count` - How many Standard gets the held queue holds
/// * `queued_table` - Which table the Standard gets read
/// * `then` - What is sent once the queue is full, each with what it is and its client and level
async fn behind_a_held_queue(
    pool: &ShoalPool<LevelsDb>,
    queued: &Arc<Client>,
    queued_count: usize,
    queued_table: Queued,
    then: Vec<(Sent, Arc<Client>, Option<LatencyLevel>)>,
) -> Result<Vec<(Sent, usize, Result<(), Errors>)>, TestError> {
    // the shard held where it stands, so its queue grows behind it
    pool.hold_shard(0, HOLD_MS)?;
    let held = Instant::now();
    tokio::time::sleep(Duration::from_millis(50)).await;
    // every Standard get at once, each ranked as its answer comes in
    let answered = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();
    for at in 0..queued_count {
        let (client, answered) = (queued.clone(), answered.clone());
        let key = at as u64 % ROWS;
        tasks.spawn(async move {
            let (rank, outcome) = ranked_query(client, None, queued_table.get(key), answered).await;
            (Sent::Queued, rank, outcome)
        });
    }
    // every one of them relayed to the shard long before the hold ends
    tokio::time::sleep_until((held + Duration::from_millis(HOLD_MS / 2)).into()).await;
    // then each get the test sends ahead of them, in its order, or a write of the row they read
    for (sent, client, level) in then {
        let answered = answered.clone();
        tasks.spawn(async move {
            let (rank, outcome) = match sent {
                // a write of the row the queue reads
                Sent::Write => {
                    let write = Warm { id: 7, body: body("written") }.into();
                    ranked_query(client, level, write, answered).await
                }
                // a get of a cold partition
                Sent::Cold => ranked(client, level, 7, true, answered).await,
                // a get of the rows naming more keys than the drain reads a bundle for
                Sent::Wide => {
                    let get = WarmGet::new((0..WIDE_KEYS).collect()).into();
                    ranked_query(client, level, get, answered).await
                }
                // a get of a row
                _ => ranked(client, level, 7, false, answered).await,
            };
            (sent, rank, outcome)
        });
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        held.elapsed() < Duration::from_millis(HOLD_MS - 500),
        "the gets were sent {:?} into a hold of {HOLD_MS} ms",
        held.elapsed()
    );
    // every answer, with its rank
    let mut ranks = Vec::with_capacity(queued_count + 2);
    while let Some(done) = tasks.join_next().await {
        ranks.push(done.expect("a get's task panicked"));
    }
    Ok(ranks)
}

/// The rank of the one get a test sent as `sent`, and its outcome
///
/// # Arguments
///
/// * `ranks` - Every get's rank
/// * `sent` - Which get
fn rank_of(ranks: &[(Sent, usize, Result<(), Errors>)], sent: Sent) -> (usize, &Result<(), Errors>) {
    // the one get sent so
    let (_, rank, outcome) = ranks
        .iter()
        .find(|(kind, _, _)| *kind == sent)
        .expect("the get was ranked");
    (*rank, outcome)
}

/// On a shard saturated by Standard gets, a Critical get is answered ahead of the queue (m40-shard's first
/// criterion)
///
/// One shard held for three seconds while two thousand Standard get bundles queue behind it, then one get at
/// Critical and the same get named at no level. Once the hold ends the Critical get is answered ahead of nearly every
/// Standard one, on a connection of the client's set apart for Critical bundles, and the unnamed get behind nearly
/// all of them. Against the tree before the inbox by level the shard takes its messages in arrival order, and the
/// Critical get comes in behind the queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_critical_get_is_answered_ahead_of_a_saturated_shards_queue() -> Result<(), TestError> {
    // one shard, so every get waits in its one queue
    let temp_dir = utils::test_dir();
    let mut pool = ShoalPool::<LevelsDb>::start(utils::build_single_shard_config(&temp_dir))?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let client = one_connection(&addr, None, true).await?;
    warm_rows(&client).await?;
    assert_eq!(client.critical_connections(), 0, "a connection for Critical bundles opened before one was sent");
    // the queue filled, then a Critical get and the same get named at no level
    let then = vec![
        (Sent::Critical, client.clone(), Some(LatencyLevel::Critical)),
        (Sent::Unnamed, client.clone(), None),
    ];
    let ranks = behind_a_held_queue(&pool, &client, QUEUED, Queued::Rows, then).await?;
    // every get answered
    for (sent, rank, outcome) in &ranks {
        assert!(outcome.is_ok(), "the {sent:?} get ranked {rank} failed: {outcome:?}");
    }
    let (critical, _) = rank_of(&ranks, Sent::Critical);
    let (unnamed, _) = rank_of(&ranks, Sent::Unnamed);
    eprintln!("the Critical get was answered {critical} of {}, the unnamed one {unnamed}", ranks.len());
    // the Critical get ahead of nearly the whole queue, the unnamed one behind nearly all of it
    assert!(critical < QUEUED / 20, "the Critical get was answered {critical} of {}", ranks.len());
    assert!(unnamed >= QUEUED * 9 / 10, "the unnamed get was answered {unnamed} of {}", ranks.len());
    // and the Critical get went on a connection set apart for Critical bundles
    assert_eq!(client.critical_connections(), 1, "the Critical get did not open a connection of its own");
    pool.exit()?;
    Ok(())
}

/// Under a steady higher level a Bulk message is handled within its bound (m40-shard's second criterion)
///
/// One shard kept busy for four seconds by a Standard message that queues itself again behind whatever arrives, so
/// its Standard level never empties. Five times, a Bulk get and two milliseconds later a Standard get: each Bulk get
/// is answered within half a second, never the four seconds a level taken only once the higher ones are empty would
/// wait, and after the Standard get sent behind it, since it waited its bound. Against the tree before the inbox by
/// level the Bulk get is taken in arrival order, ahead of the Standard one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bulk_message_is_handled_within_its_bound() -> Result<(), TestError> {
    // one shard, so the steady level and the Bulk get share its one queue
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<LevelsDb>(utils::build_single_shard_config(&temp_dir)).await?;
    let client = Arc::new(client);
    warm_rows(&client).await?;
    // the shard kept busy at Standard, its level never empty
    pool.busy_shard(0, 4_000)?;
    let busy = Instant::now();
    tokio::time::sleep(Duration::from_millis(100)).await;
    for round in 0..5 {
        // a Bulk get, timed to its answer
        let bulk = {
            let client = client.clone();
            tokio::spawn(async move {
                let sent = Instant::now();
                let outcome = client.at(LatencyLevel::Bulk).send_one(WarmGet::new(vec![3])).await.map(|_| ());
                (sent.elapsed(), Instant::now(), outcome)
            })
        };
        // and a moment later a Standard get
        tokio::time::sleep(Duration::from_millis(2)).await;
        let standard = {
            let client = client.clone();
            tokio::spawn(async move {
                let outcome = client.at(LatencyLevel::Standard).send_one(WarmGet::new(vec![5])).await.map(|_| ());
                (Instant::now(), outcome)
            })
        };
        let (bulk_took, bulk_done, bulk_outcome) = bulk.await.expect("the Bulk get's task panicked");
        let (standard_done, standard_outcome) = standard.await.expect("the Standard get's task panicked");
        assert!(bulk_outcome.is_ok(), "round {round}: the Bulk get failed: {bulk_outcome:?}");
        assert!(standard_outcome.is_ok(), "round {round}: the Standard get failed: {standard_outcome:?}");
        eprintln!("round {round}: the Bulk get answered in {bulk_took:?}");
        // the Bulk get within its bound, and behind the Standard one sent after it
        assert!(bulk_took < Duration::from_millis(500), "round {round}: the Bulk get took {bulk_took:?}");
        assert!(standard_done < bulk_done, "round {round}: the Bulk get was answered ahead of the Standard one");
    }
    // every round ran while the shard was still busy
    assert!(busy.elapsed() < Duration::from_secs(4), "the rounds outlasted the busy shard: {:?}", busy.elapsed());
    pool.exit()?;
    Ok(())
}

/// A principal who may not name Critical is given no Critical place in the shard's queue, and its Critical get is
/// refused by name once its turn comes, while one granted `critical` is answered ahead
///
/// `reader` holds every privilege but `critical` on the rows and nothing on the cold partitions, and `pager` that
/// and `critical` on the rows. One shard held while a thousand of the reader's gets of the cold partitions queue,
/// each refused where its bundle is judged, so its answer marks the bundle's turn; then the reader's get of a row at
/// Critical, on the same one connection so nothing but the node orders their answers, and the pager's on its
/// client's connection for Critical bundles. The pager's is answered ahead of nearly every refusal. The reader's waits behind nearly
/// all of them, as Standard, and is refused `Unauthorized` naming `critical`. Against the tree before the inbox by
/// level both wait their turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_critical_get_without_its_grant_waits_its_turn_and_is_refused() -> Result<(), TestError> {
    // one shard that asks every client to prove itself, and holds each to its grants
    let temp_dir = utils::test_dir();
    let auth = Auth::default()
        .required(true)
        .user("reader", PASSWORD)
        .user("pager", PASSWORD)
        .grant("reader", "Warm", Privileges::ALL)
        .grant("pager", "Warm", Privileges::ALL.union(Privileges::CRITICAL));
    let conf = utils::build_single_shard_config(&temp_dir).auth(auth);
    let mut pool = ShoalPool::<LevelsDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    // the reader's Critical get on its one connection, behind its refusals, so its answer's rank is the node's order
    let reader = one_connection(&addr, Some(Credentials::scram("reader", PASSWORD)), false).await?;
    let pager = one_connection(&addr, Some(Credentials::scram("pager", PASSWORD)), true).await?;
    warm_rows(&reader).await?;
    // the reader's refusals queued, then the reader's get at Critical and the pager's
    let then = vec![
        (Sent::Refused, reader.clone(), Some(LatencyLevel::Critical)),
        (Sent::Critical, pager.clone(), Some(LatencyLevel::Critical)),
    ];
    let queued = QUEUED / 2;
    let ranks = behind_a_held_queue(&pool, &reader, queued, Queued::Cold, then).await?;
    // every queued get refused, since the reader holds nothing on the cold partitions
    for (sent, rank, outcome) in ranks.iter().filter(|(sent, _, _)| *sent == Sent::Queued) {
        assert!(
            matches!(outcome, Err(Errors::Server { code: ErrorCode::Unauthorized, .. })),
            "the {sent:?} get ranked {rank} was not refused: {outcome:?}"
        );
    }
    let (paged, paged_outcome) = rank_of(&ranks, Sent::Critical);
    let (refused, refused_outcome) = rank_of(&ranks, Sent::Refused);
    eprintln!("the pager's Critical get was answered {paged} of {}, the reader's {refused}", ranks.len());
    // the pager's answered, ahead of nearly the whole queue
    assert!(paged_outcome.is_ok(), "the pager's Critical get failed: {paged_outcome:?}");
    assert!(paged < queued / 20, "the pager's Critical get was answered {paged} of {}", ranks.len());
    // the reader's refused by name, behind nearly all of it
    match refused_outcome {
        Err(Errors::Server { code, msg, .. }) => {
            assert_eq!(*code, ErrorCode::Unauthorized, "{msg}");
            assert!(msg.contains("reader") && msg.contains("critical"), "{msg}");
        }
        other => panic!("the reader's Critical get was not refused: {other:?}"),
    }
    assert!(refused >= queued * 9 / 10, "the reader's Critical get was answered {refused} of {}", ranks.len());
    pool.exit()?;
    Ok(())
}

/// A Critical get of a table its principal holds no `critical` on waits as Standard, whatever it holds on another, and
/// a Critical bundle past the bound the drain reads one within waits as Standard unread (item 538)
///
/// `pager` holds every privilege and `critical` on the rows, every privilege but `critical` on the cold partitions,
/// and nothing on the lines. One shard held while a thousand of the pager's gets of the lines queue, each refused where
/// its bundle is judged so its answer marks the bundle's turn, then, on the same one connection so nothing but the
/// node orders their answers, a Critical get of a cold partition, a Critical get of a row, and a
/// Critical get of the rows naming 1,024 keys, past the 4 KiB a Critical bundle of a principal holding `critical` on
/// some tables and not others is read within at the drain. The row's get is answered ahead of nearly the whole queue.
/// The cold partition's waits behind nearly all of it, as Standard, and is refused `Unauthorized` naming `critical`.
/// The wide get is answered, and behind nearly all of the queue, since it waited as Standard unread. Before item 538
/// a principal granted `critical` on any table had every Critical message of its connections taken at Critical, and
/// both came in near the front.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_critical_get_of_a_table_without_its_grant_waits_as_standard() -> Result<(), TestError> {
    // one shard that asks every client to prove itself, and holds each to its grants
    let temp_dir = utils::test_dir();
    let auth = Auth::default()
        .required(true)
        .user("pager", PASSWORD)
        .grant("pager", "Warm", Privileges::ALL.union(Privileges::CRITICAL))
        .grant("pager", "Cold", Privileges::ALL);
    let conf = utils::build_single_shard_config(&temp_dir).auth(auth);
    let mut pool = ShoalPool::<LevelsDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    // every get on the pager's one connection, so each answer's rank is the node's order
    let pager = one_connection(&addr, Some(Credentials::scram("pager", PASSWORD)), false).await?;
    warm_rows(&pager).await?;
    // the pager's gets of the lines queued, then its Critical get of a cold partition, of a row, and of many rows
    let then = vec![
        (Sent::Cold, pager.clone(), Some(LatencyLevel::Critical)),
        (Sent::Critical, pager.clone(), Some(LatencyLevel::Critical)),
        (Sent::Wide, pager.clone(), Some(LatencyLevel::Critical)),
    ];
    let queued = QUEUED / 2;
    let ranks = behind_a_held_queue(&pool, &pager, queued, Queued::Lines, then).await?;
    // every queued get refused, since the pager holds nothing on the lines
    queued_refused(&ranks, "the held queue");
    let (paged, paged_outcome) = rank_of(&ranks, Sent::Critical);
    let (cold, cold_outcome) = rank_of(&ranks, Sent::Cold);
    let (wide, wide_outcome) = rank_of(&ranks, Sent::Wide);
    eprintln!(
        "the row's Critical get was answered {paged} of {}, the cold partition's {cold}, the wide one {wide}",
        ranks.len()
    );
    // the row's answered, ahead of nearly the whole queue
    assert!(paged_outcome.is_ok(), "the row's Critical get failed: {paged_outcome:?}");
    assert!(paged < queued / 20, "the row's Critical get was answered {paged} of {}", ranks.len());
    // the cold partition's refused by name, behind nearly all of it
    match cold_outcome {
        Err(Errors::Server { code, msg, .. }) => {
            assert_eq!(*code, ErrorCode::Unauthorized, "{msg}");
            assert!(msg.contains("pager") && msg.contains("critical"), "{msg}");
        }
        other => panic!("the cold partition's Critical get was not refused: {other:?}"),
    }
    assert!(cold >= queued * 9 / 10, "the cold partition's Critical get was answered {cold} of {}", ranks.len());
    // and the wide get answered, behind nearly all of it, since it waited as Standard unread
    assert!(wide_outcome.is_ok(), "the wide Critical get failed: {wide_outcome:?}");
    assert!(wide >= queued * 9 / 10, "the wide Critical get was answered {wide} of {}", ranks.len());
    pool.exit()?;
    Ok(())
}

/// The log's completions wait at System in a shard's inbox, never behind the requests whose answers wait on them
/// (item 515)
///
/// A standalone write is answered once its log's flush lands, which the loop learns of by a `DataFlushed`; a cluster's
/// sealed segment, a compacted one and a written checkpoint resolve what waits on them the same way. Before item 515
/// each waited at Standard, the default of a message no request names, behind every Standard request queued before it.
#[test]
fn the_logs_completions_wait_at_system() {
    use shoal::server::messages::ServerMsg;
    // where each is placed, as its Debug form, whatever its principal may name
    let placed = |msg: ServerMsg<LevelsDb>| format!("{:?}", msg.placement(|_| false));
    assert_eq!(placed(ServerMsg::DataFlushed), "At(System)");
    assert_eq!(placed(ServerMsg::WalSealed { generation: 1 }), "At(System)");
    assert_eq!(
        placed(ServerMsg::SegmentCompacted { table: LevelsDbTableNames::Warm, generation: 1 }),
        "At(System)"
    );
}

/// A scan's page naming Standard above its kind's default of Bulk waits as Standard only where its grant admits it, and
/// as Bulk otherwise, to be refused where it is handled; one at its kind's default asks nothing
/// ([Resolved #537](../../docs/src/appendix/resolved/standard-scans-granted.md))
///
/// A whole scan's, an aggregate's and a listing's page at Standard ask the shard's judge, and wait as Bulk when it does
/// not admit them, as a page at Critical not admitted waits as Standard (item 538); an ordered page at Standard, its
/// default, and a page naming no level never ask it.
#[test]
fn an_ungranted_standard_scan_page_waits_at_bulk() {
    use shoal::server::messages::ServerMsg;
    use shoal::shared::partitions::PARTITION_LAYOUT;
    use shoal::shared::protocol::scan::{ScanBody, ScanPage, ScanTarget};
    // a page of a kind, a body and a level
    let page = |kind: ScanTarget, body: ScanBody, latency: Option<LatencyLevel>| ServerMsg::<LevelsDb>::ScanFrame {
        client: uuid::Uuid::new_v4(),
        span: tracing::Span::none(),
        page: Box::new(ScanPage {
            page: uuid::Uuid::now_v7(),
            scan: uuid::Uuid::now_v7(),
            target: 1,
            fingerprint: 2,
            layout: PARTITION_LAYOUT,
            kind,
            level: None,
            latency,
            body,
            tablet_bits: 12,
            groups: false,
            rows: 100,
            answer_bytes: 1 << 20,
            work: 1 << 20,
            deadline_ms: 250,
            tablets: [0u16].into_iter().collect(),
            cursors: Vec::new(),
            floors: Vec::new(),
            terms: Vec::new(),
            spec: Default::default(),
        }),
    };
    // where each is placed, as its Debug form, and the level the judge was asked of, if it was
    let placed = |msg: ServerMsg<LevelsDb>, admitted: bool| {
        let mut asked = None;
        let placement = format!("{:?}", msg.placement(|level| {
            asked = Some(level);
            admitted
        }));
        (placement, asked)
    };
    let standard = Some(LatencyLevel::Standard);
    // a whole scan's, an aggregate's and a listing's page at Standard ask, waiting as Bulk unless admitted
    for (kind, body) in [
        (ScanTarget::Table, ScanBody::Partitions),
        (ScanTarget::Table, ScanBody::Aggregate),
        (ScanTarget::Listing, ScanBody::Partitions),
    ] {
        let refused = placed(page(kind, body, standard), false);
        assert_eq!(refused, ("At(Bulk)".to_string(), standard), "{kind:?} {body:?}");
        let admitted = placed(page(kind, body, standard), true);
        assert_eq!(admitted, ("At(Standard)".to_string(), standard), "{kind:?} {body:?}");
        // and one naming no level waits at its default of Bulk, asking nothing
        assert_eq!(placed(page(kind, body, None), false), ("At(Bulk)".to_string(), None), "{kind:?} {body:?}");
    }
    // an ordered page at Standard, its default, asks nothing
    let ordered = placed(page(ScanTarget::Ordered, ScanBody::Partitions, standard), false);
    assert_eq!(ordered, ("At(Standard)".to_string(), None));
    // and a page at Critical not admitted waits as Standard, as item 538 left it
    let critical = Some(LatencyLevel::Critical);
    let refused = placed(page(ScanTarget::Table, ScanBody::Partitions, critical), false);
    assert_eq!(refused, ("At(Standard)".to_string(), critical));
}

/// A Critical write's answer comes ahead of a held shard's queue of Standard gets on a standalone node
/// ([Resolved #547](../../docs/src/appendix/resolved/log-io-held-by-a-burst.md))
///
/// One shard held while two thousand Standard gets queue behind it, then a write at Critical. The write is handled at
/// Critical, written out after its message, and its answer waits for its log's write and sync, tasks of the shard's
/// executor whose completion the loop takes at System since item 515. The loop lets them run once its poll budget has
/// passed since the executor last polled its rings, so the write is answered ahead of nearly every get. Before item
/// 547 the loop let them run only at its queue's preempt timer, 100 ms, which never fired before the queue was empty:
/// the write was answered last, 2,000th of 2,001, and with twenty thousand gets its completion was the 40,080th
/// message of 40,080.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_critical_writes_answer_is_not_held_behind_the_standard_queue() -> Result<(), TestError> {
    // one shard, so every get waits in its one queue
    let temp_dir = utils::test_dir();
    let mut pool = ShoalPool::<LevelsDb>::start(utils::build_single_shard_config(&temp_dir))?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let client = one_connection(&addr, None, true).await?;
    warm_rows(&client).await?;
    // the queue filled, then a write at Critical
    let then = vec![(Sent::Write, client.clone(), Some(LatencyLevel::Critical))];
    let ranks = behind_a_held_queue(&pool, &client, QUEUED, Queued::Rows, then).await?;
    for (sent, rank, outcome) in &ranks {
        assert!(outcome.is_ok(), "the {sent:?} query ranked {rank} failed: {outcome:?}");
    }
    let (written, _) = rank_of(&ranks, Sent::Write);
    eprintln!("the Critical write was answered {written} of {}", ranks.len());
    // ahead of nearly the whole queue
    assert!(written < QUEUED / 20, "the Critical write was answered {written} of {}", ranks.len());
    pool.exit()?;
    Ok(())
}

/// A write handled ahead of a held shard's burst is answered ahead of most of it, whatever its level (item 547)
///
/// One shard held, a write naming no level sent first and two thousand Standard gets behind it, all on one connection,
/// so its answers come back in the order the loop gave them. The write's share is the first of the burst's shares the
/// loop takes, and its log's write and sync are tasks of the shard's executor, which the loop lets run once its poll
/// budget has passed since the executor last polled its rings: the write is answered while most of the gets still wait.
/// Before item 547 the loop let them run only at its queue's preempt timer, 100 ms, and the write was answered last.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writes_answer_is_not_held_behind_the_burst_it_came_before() -> Result<(), TestError> {
    // one shard, so the write and every get wait in its one queue
    let temp_dir = utils::test_dir();
    let mut pool = ShoalPool::<LevelsDb>::start(utils::build_single_shard_config(&temp_dir))?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let client = one_connection(&addr, None, true).await?;
    warm_rows(&client).await?;
    // the shard held where it stands, so its queue grows behind it
    pool.hold_shard(0, HOLD_MS)?;
    let held = Instant::now();
    tokio::time::sleep(Duration::from_millis(50)).await;
    // the write first, ranked as its answer comes in
    let answered = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();
    {
        let (client, answered) = (client.clone(), answered.clone());
        tasks.spawn(async move {
            let write = Warm { id: 7, body: body("written") }.into();
            let (rank, outcome) = ranked_query(client, None, write, answered).await;
            (Sent::Write, rank, outcome)
        });
    }
    // relayed to the shard before any get
    tokio::time::sleep(Duration::from_millis(50)).await;
    // then every Standard get, each ranked as its answer comes in
    for at in 0..QUEUED {
        let (client, answered) = (client.clone(), answered.clone());
        let key = at as u64 % ROWS;
        tasks.spawn(async move {
            let (rank, outcome) = ranked_query(client, None, Queued::Rows.get(key), answered).await;
            (Sent::Queued, rank, outcome)
        });
    }
    // every one of them relayed to the shard long before the hold ends
    tokio::time::sleep_until((held + Duration::from_millis(HOLD_MS / 2)).into()).await;
    assert!(
        held.elapsed() < Duration::from_millis(HOLD_MS - 500),
        "the queries were sent {:?} into a hold of {HOLD_MS} ms",
        held.elapsed()
    );
    // every answer, with its rank
    let mut ranks = Vec::with_capacity(QUEUED + 1);
    while let Some(done) = tasks.join_next().await {
        ranks.push(done.expect("a query's task panicked"));
    }
    for (sent, rank, outcome) in &ranks {
        assert!(outcome.is_ok(), "the {sent:?} query ranked {rank} failed: {outcome:?}");
    }
    let (written, _) = rank_of(&ranks, Sent::Write);
    eprintln!("the write sent ahead of the burst was answered {written} of {}", ranks.len());
    // ahead of most of the burst
    assert!(written < QUEUED / 2, "the write sent ahead of the burst was answered {written} of {}", ranks.len());
    pool.exit()?;
    Ok(())
}

/// The lock every test that holds a table's partition reads takes, since a hold is process wide
static READS_HELD: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// How many Bulk gets wait behind a busy shard's Standard level while a held read's answer is raised past them
const BULK_BACKLOG: usize = 300;

/// The ports of the cluster of one [`an_apply_parked_on_a_bulk_read_is_answered_at_system`] starts, under 32768
const APPLY_PORTS: (u16, u16) = (24_831, 24_832);

/// Hold the cold partitions' reads, send a Bulk get of one so it parks on its read, keep the shard busy at Standard,
/// and queue a Bulk backlog behind it, giving back the cold get, the backlog and how many of the backlog were answered
///
/// # Arguments
///
/// * `pool` - The node, of one shard
/// * `client` - The client every get goes through
/// * `busy_ms` - How long the shard is kept busy
async fn bulk_read_held_behind_a_backlog(
    pool: &ShoalPool<LevelsDb>,
    client: &Arc<Client>,
    busy_ms: u64,
) -> Result<(tokio::task::JoinHandle<Result<(), Errors>>, JoinSet<Result<(), Errors>>, Arc<AtomicUsize>), TestError> {
    // nothing held by an earlier test in this binary, so the count below is this test's alone
    assert_eq!(faults::partition_reads_waiting(), 0, "a partition read is held already");
    // the cold partitions' reads held, and a Bulk get of one parked on its read, asked again while the partition is
    // still resident, until the loop's eviction has let it go
    faults::hold_partition_reads(TableId::of("Cold").0, true);
    let deadline = Instant::now() + Duration::from_secs(30);
    let cold = loop {
        let cold = {
            let client = client.clone();
            tokio::spawn(async move { client.at(LatencyLevel::Bulk).send_one(ColdGet::new(vec![7])).await.map(|_| ()) })
        };
        // held on its read, or answered from memory
        while faults::partition_reads_waiting() < 1 && !cold.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if faults::partition_reads_waiting() >= 1 {
            break cold;
        }
        cold.await.expect("the Bulk get's task")?;
        assert!(Instant::now() < deadline, "the cold partition never left memory");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    // the shard kept busy at Standard, so Bulk is given a message only within its bound
    pool.busy_shard(0, busy_ms)?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    // and a Bulk backlog behind it, each get counted as it is answered
    let answered = Arc::new(AtomicUsize::new(0));
    let mut backlog = JoinSet::new();
    for at in 0..BULK_BACKLOG {
        let (client, answered) = (client.clone(), answered.clone());
        let key = at as u64 % ROWS;
        backlog.spawn(async move {
            let outcome = client.at(LatencyLevel::Bulk).send_one(WarmGet::new(vec![key])).await.map(|_| ());
            answered.fetch_add(1, Ordering::Relaxed);
            outcome
        });
    }
    // every one of them relayed to the shard
    tokio::time::sleep(Duration::from_millis(300)).await;
    Ok((cold, backlog, answered))
}

/// A Critical get parked on a Bulk get's partition read is answered at Critical, never behind the Bulk backlog
/// (item 514)
///
/// A cold partition's read held while a Bulk get waits on it, the shard kept busy at Standard and three hundred Bulk
/// gets queued behind it, then a Critical get of the same partition, which parks on the Bulk get's read. Once the read
/// is let go its answer, raised to Critical by the get that parked on it, is taken at once: the Critical get is
/// answered within a second, with most of the Bulk backlog still waiting. Before item 514 the answer waited at Bulk,
/// behind the backlog, a message every ten milliseconds, seconds in all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_critical_get_parked_on_a_bulk_read_is_answered_at_critical() -> Result<(), TestError> {
    // the cold partitions' reads are held process wide, so no other test holds them meanwhile
    let _held = READS_HELD.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    // every loop evicting what it compacted, so after a start a partition is read from its archive
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.memory = 1;
    // a cold partition written, and the node started again, so it is read from its archive
    let (client, pool) = utils::start_with_conf::<LevelsDb>(conf.clone()).await?;
    client.send_one(Cold { id: 7, body: body("cold") }).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<LevelsDb>(conf).await?;
    let client = Arc::new(client);
    warm_rows(&client).await?;
    // its read held behind a Bulk get, the shard busy and a Bulk backlog queued
    let (cold, mut backlog, answered) = bulk_read_held_behind_a_backlog(&pool, &client, 8_000).await?;
    let busy = Instant::now();
    // a Critical get of the same partition, which parks on the read in flight
    let critical = {
        let client = client.clone();
        tokio::spawn(async move { client.at(LatencyLevel::Critical).send_one(ColdGet::new(vec![7])).await.map(|_| ()) })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    // the read let go, and the Critical get timed from then
    faults::hold_partition_reads(TableId::of("Cold").0, false);
    let released = Instant::now();
    let outcome = critical.await.expect("the Critical get's task");
    let took = released.elapsed();
    let behind = answered.load(Ordering::Relaxed);
    eprintln!("the Critical get was answered {took:?} after the read, {behind} of {BULK_BACKLOG} Bulk gets before it");
    assert!(outcome.is_ok(), "the Critical get failed: {outcome:?}");
    // at once, never behind the Bulk backlog
    assert!(took < Duration::from_secs(1), "the Critical get waited {took:?} behind the Bulk backlog");
    assert!(behind < BULK_BACKLOG / 2, "the Bulk backlog was answered first: {behind} of {BULK_BACKLOG}");
    assert!(busy.elapsed() < Duration::from_secs(8), "the get outlasted the busy shard");
    // and the Bulk get and the backlog answered too
    cold.await.expect("the Bulk get's task")?;
    while let Some(done) = backlog.join_next().await {
        done.expect("a Bulk get's task")?;
    }
    pool.exit()?;
    Ok(())
}

/// A Bulk get of a cold partition is answered while its shard is over its memory budget (item 546)
///
/// Every loop of a shard over its budget evicts what is listed as evictable. A landed read sends the queries it
/// released back through the inbox, at their levels, and then the marking that lists its partition as evictable once
/// they are done. Before item 546 the marking waited at Standard and a Bulk get's replay at Bulk, so the marking was
/// taken first, the partition evicted before the get replayed, and the get asked for the same read again, forever:
/// its shard spun on the one partition and the get was never answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bulk_get_of_a_cold_partition_is_answered_over_the_memory_budget() -> Result<(), TestError> {
    // no other test holds the cold partitions' reads meanwhile
    let _held = READS_HELD.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    // every loop over its budget, so every loop evicts what is listed
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.resources.memory = 1;
    // a cold partition written, and the node started again, so it is read from its archive
    let (client, pool) = utils::start_with_conf::<LevelsDb>(conf.clone()).await?;
    client.send_one(Cold { id: 7, body: body("cold") }).await?;
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<LevelsDb>(conf).await?;
    // a Bulk get of it, and one at Standard beside it for comparison, each given ten seconds
    for level in [LatencyLevel::Standard, LatencyLevel::Bulk] {
        let started = Instant::now();
        let answer = tokio::time::timeout(
            Duration::from_secs(10),
            client.at(level).send_one(ColdGet::new(vec![7])),
        )
        .await;
        assert!(answer.is_ok(), "the {level:?} get was never answered over the memory budget");
        answer.expect("an answer")?;
        eprintln!("the {level:?} get was answered in {:?}", started.elapsed());
    }
    pool.exit()?;
    Ok(())
}

/// A cluster of one's conf: a single shard, its control thread sharing cpu 0
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
/// * `ports` - Its replication and control ports, a test's own, since this binary's tests run at once
fn cluster_conf(temp_dir: &tempfile::TempDir, ports: (u16, u16)) -> Conf {
    use shoal::server::conf::Cluster as ClusterConf;
    // a cluster of one on its own ports
    let cluster = ClusterConf::default()
        .bootstrap(true)
        .control_core(0)
        .control_core_shared(true)
        .replication_factor(1)
        .port(ports.0)
        .control_port(ports.1);
    utils::build_single_shard_config(temp_dir).cluster(cluster)
}

/// Ask a cluster node for an admin change until it is applied
///
/// # Arguments
///
/// * `pool` - The node
/// * `kind` - The change
fn admin(pool: &ShoalPool<LevelsDb>, kind: shoal::server::AdminKind) {
    use shoal::shared::protocol::admin::AdminOutcome;
    let op = shoal::uuid::Uuid::new_v4();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // asked at the version the node holds now, until it is applied or found applied already
        let version = pool.topology().expect("a topology").version;
        let response = pool
            .admin(shoal::server::AdminRequest { op, expected_version: version, kind: kind.clone() })
            .expect("an admin answer");
        match response.outcome {
            Ok(AdminOutcome::Applied { .. } | AdminOutcome::Repeated { .. }) => return,
            other => {
                assert!(Instant::now() < deadline, "{kind:?} was never applied: {other:?}");
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

/// Write a row until the node admits writes, as a cluster's does once its groups lead
///
/// # Arguments
///
/// * `client` - The client
/// * `row` - The row
async fn write_once_admitted<Q: Into<LevelsDbQueryKinds> + Clone>(client: &Client, row: Q) -> Result<(), TestError> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // written, or refused while the node is not yet serving
        match client.send_one(row.clone()).await {
            Ok(_) => return Ok(()),
            Err(error) => {
                assert!(Instant::now() < deadline, "a write was never admitted: {error:?}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// A replicated apply parked on a Bulk get's partition read goes on at System, never behind the Bulk backlog
/// (item 513)
///
/// A cluster of one. A cold partition's read held while a Bulk get waits on it, the shard kept busy at Standard and
/// three hundred Bulk gets queued behind it, then an update of the same partition, whose apply waits on the Bulk get's
/// read. Once the read is let go its answer, raised to System by the apply, is taken at once, and the update is
/// answered within a second with most of the Bulk backlog still waiting. Before item 513 the answer waited at Bulk, so
/// the apply, and every write behind it in its group, waited behind the backlog.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_apply_parked_on_a_bulk_read_is_answered_at_system() -> Result<(), TestError> {
    // the cold partitions' reads are held process wide, so no other test holds them meanwhile
    let _held = READS_HELD.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    use shoal::server::replication::ReplicationVerb;
    let temp_dir = utils::test_dir();
    let conf = cluster_conf(&temp_dir, APPLY_PORTS);
    // a cold partition written once the cluster admits writes
    let (client, pool) = utils::start_with_conf::<LevelsDb>(conf.clone()).await?;
    admin(&pool, shoal::server::AdminKind::Initialize { nodes: vec![pool.identity().node] });
    write_once_admitted(&client, Cold { id: 7, body: body("cold") }).await?;
    // the log folded into archives, and the node started again, so it is read from its archive
    tokio::task::block_in_place(|| -> Result<(), TestError> {
        pool.replication_verb(ReplicationVerb::Rotate)?;
        pool.replication_verb(ReplicationVerb::Compact)?;
        std::thread::sleep(Duration::from_millis(500));
        Ok(())
    })?;
    drop(client);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<LevelsDb>(conf).await?;
    let client = Arc::new(client);
    write_once_admitted(&client, Warm { id: 0, body: body("warm") }).await?;
    warm_rows(&client).await?;
    // its read held behind a Bulk get, the shard busy and a Bulk backlog queued
    let (cold, mut backlog, answered) = bulk_read_held_behind_a_backlog(&pool, &client, 8_000).await?;
    let busy = Instant::now();
    // an update of the same partition, whose apply waits on the read in flight
    let update = {
        let client = client.clone();
        tokio::spawn(async move {
            let update = ColdUpdate {
                partition_key: 7,
                body: Some(body("updated")),
            };
            client.send_one(update).await.map(|_| ())
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!update.is_finished(), "the update did not wait on the read: {:?}", update.await);
    // the read let go, and the update timed from then
    faults::hold_partition_reads(TableId::of("Cold").0, false);
    let released = Instant::now();
    let outcome = update.await.expect("the update's task");
    let took = released.elapsed();
    let behind = answered.load(Ordering::Relaxed);
    eprintln!("the update was answered {took:?} after the read, {behind} of {BULK_BACKLOG} Bulk gets before it");
    assert!(outcome.is_ok(), "the update failed: {outcome:?}");
    // at once, never behind the Bulk backlog
    assert!(took < Duration::from_secs(1), "the apply waited {took:?} behind the Bulk backlog");
    assert!(behind < BULK_BACKLOG / 2, "the Bulk backlog was answered first: {behind} of {BULK_BACKLOG}");
    assert!(busy.elapsed() < Duration::from_secs(8), "the update outlasted the busy shard");
    // and the Bulk get and the backlog answered too
    cold.await.expect("the Bulk get's task")?;
    while let Some(done) = backlog.join_next().await {
        done.expect("a Bulk get's task")?;
    }
    pool.exit()?;
    Ok(())
}

/// The ports the test of a grant after a connection's hello runs its cluster of one on
const GRANT_PORTS: (u16, u16) = (24_833, 24_834);

/// The ports the test of a revoke ending a connection opened for Critical runs its cluster of one on
const REVOKE_PORTS: (u16, u16) = (24_835, 24_836);

/// Start a cluster of one that asks every client to prove itself, placed over itself with every wire the build speaks
/// activated, so a grant may name `critical`, and give back the address its clients connect to
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
/// * `ports` - Its replication and control ports
/// * `auth` - Its users, and the grants its bootstrap seeds
async fn authenticated_cluster(
    temp_dir: &tempfile::TempDir,
    ports: (u16, u16),
    auth: Auth,
) -> Result<(ShoalPool<LevelsDb>, String), TestError> {
    use shoal::server::AdminKind;
    use shoal::shared::protocol::PROTOCOL_VERSION;
    // a cluster of one holding every client to its grants
    let mut pool = ShoalPool::<LevelsDb>::start(cluster_conf(temp_dir, ports).auth(auth))?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    // placed over itself, every wire the build speaks taken up, as a bootstrap does
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    admin(&pool, AdminKind::Activate { wire: PROTOCOL_VERSION });
    let deadline = Instant::now() + Duration::from_secs(60);
    while pool.map()?.activated_wire < PROTOCOL_VERSION {
        assert!(Instant::now() < deadline, "the wire was never activated");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok((pool, addr))
}

/// Grant or revoke `critical` on the rows to the pager, until the control plane has applied it
///
/// # Arguments
///
/// * `pool` - The node
/// * `grant` - Whether to grant it, or revoke it
fn pager_critical(pool: &ShoalPool<LevelsDb>, grant: bool) {
    use shoal::server::AdminKind;
    use shoal::shared::grants::GrantOn;
    // `critical` on the rows alone, granted or taken back
    let (principal, name) = ("pager".to_string(), "Warm".to_string());
    let kind = if grant {
        AdminKind::Grant { principal, on: GrantOn::Table, name, privileges: Privileges::CRITICAL }
    } else {
        AdminKind::Revoke { principal, on: GrantOn::Table, name, privileges: Privileges::CRITICAL }
    };
    admin(pool, kind);
}

/// Send a Critical get of a row until it is answered, or until it is refused, as the node's shard takes up the grants
/// a map carries a moment after the control plane applies them
///
/// `authorize` judges a bundle by the grants its shard holds, so an answer here says the shard holds the new ones.
///
/// # Arguments
///
/// * `client` - The client to send through, on a connection not opened for Critical bundles
/// * `granted` - Whether to wait for the get to be answered, or to be refused
async fn until_critical_is(client: &Client, granted: bool) -> Result<(), TestError> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // a Critical get of a row, answered or refused by name
        let outcome = client.at(LatencyLevel::Critical).send_one(WarmGet::new(vec![7])).await.map(|_| ());
        let seen = match &outcome {
            Ok(()) => granted,
            Err(Errors::Server { code: ErrorCode::Unauthorized, .. }) => !granted,
            Err(_) => false,
        };
        if seen {
            return Ok(());
        }
        assert!(Instant::now() < deadline, "the shard never took up the grant (granted: {granted}): {outcome:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Hold a held queue's gets to having each been refused where its bundle was judged, so each answer marks its turn
///
/// # Arguments
///
/// * `ranks` - Every get's rank
/// * `when` - Which of the test's rounds this is, for its messages
fn queued_refused(ranks: &[(Sent, usize, Result<(), Errors>)], when: &str) {
    // every queued get refused by name
    for (sent, rank, outcome) in ranks.iter().filter(|(sent, _, _)| *sent == Sent::Queued) {
        assert!(
            matches!(outcome, Err(Errors::Server { code: ErrorCode::Unauthorized, .. })),
            "{when}: the {sent:?} get ranked {rank} was not refused: {outcome:?}"
        );
    }
}

/// Hold a test to the one get it sent at Critical without the grant having waited as Standard and been refused by name
///
/// # Arguments
///
/// * `ranks` - Every get's rank
/// * `behind` - The least rank its refusal may come in at: nine tenths of the queue for a get on the queue's own
///   connection, whose answers come back in the node's order, and half of it for one on a connection of its own, whose
///   answer the client reads apart from the queue's and may take ahead of many of them; one taken as Critical comes in
///   within the first twentieth either way
/// * `when` - Which of the test's rounds this is, for its messages
fn refused_as_standard(ranks: &[(Sent, usize, Result<(), Errors>)], behind: usize, when: &str) {
    // every queued get refused, each marking its bundle's turn
    queued_refused(ranks, when);
    // the Critical get refused by name, behind nearly the whole queue
    let (refused, outcome) = rank_of(ranks, Sent::Refused);
    eprintln!("{when}: the Critical get was refused {refused} of {}", ranks.len());
    match outcome {
        Err(Errors::Server { code, msg, .. }) => {
            assert_eq!(*code, ErrorCode::Unauthorized, "{when}: {msg}");
            assert!(msg.contains("pager") && msg.contains("critical"), "{when}: {msg}");
        }
        other => panic!("{when}: the Critical get was not refused: {other:?}"),
    }
    assert!(refused >= behind, "{when}: the Critical get was answered {refused} of {}", ranks.len());
}

/// A grant of `critical` made after a connection's hello is seen at the connection's next message, and a revoke too
/// (item 538)
///
/// A cluster of one holding its clients to its grants, `pager` holding every privilege on the rows and `critical` on
/// nothing. Three rounds on one connection, each one shard held while a thousand of the pager's gets of the cold
/// partitions queue, each refused where its bundle is judged so its answer marks the bundle's turn, then its Critical
/// get of a row. Before any grant of `critical` the get waits behind nearly the whole queue,
/// as Standard, and is refused. Once `critical` on the rows is granted and the shard holds it, the same connection's
/// get is answered ahead of nearly the whole queue. Once it is revoked, the get waits as Standard again and is
/// refused. Before item 538 whether a connection's messages may wait as Critical was judged once at its hello, so
/// the second round's get waited behind the queue too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_critical_grant_made_after_the_hello_is_seen_at_the_next_message() -> Result<(), TestError> {
    // a cluster of one, the pager holding every privilege on the rows and `critical` nowhere
    let temp_dir = utils::test_dir();
    let auth = Auth::default().required(true).user("pager", PASSWORD).grant("pager", "Warm", Privileges::ALL);
    let (pool, addr) = authenticated_cluster(&temp_dir, GRANT_PORTS, auth).await?;
    // every get on the pager's one connection, opened before any grant of `critical`
    let pager = one_connection(&addr, Some(Credentials::scram("pager", PASSWORD)), false).await?;
    write_once_admitted(&pager, Warm { id: 0, body: body("warm") }).await?;
    warm_rows(&pager).await?;
    let queued = QUEUED / 2;
    let critical_get = || vec![(Sent::Refused, pager.clone(), Some(LatencyLevel::Critical))];
    // before the grant: waited as Standard and refused
    let ranks = behind_a_held_queue(&pool, &pager, queued, Queued::Cold, critical_get()).await?;
    refused_as_standard(&ranks, queued * 9 / 10, "before the grant");
    // granted, and held by the shard
    pager_critical(&pool, true);
    until_critical_is(&pager, true).await?;
    // the same connection's Critical get answered ahead of the queue
    let then = vec![(Sent::Critical, pager.clone(), Some(LatencyLevel::Critical))];
    let ranks = behind_a_held_queue(&pool, &pager, queued, Queued::Cold, then).await?;
    queued_refused(&ranks, "after the grant");
    let (paged, paged_outcome) = rank_of(&ranks, Sent::Critical);
    assert!(paged_outcome.is_ok(), "after the grant: the Critical get failed: {paged_outcome:?}");
    eprintln!("after the grant: the Critical get was answered {paged} of {}", ranks.len());
    assert!(paged < queued / 20, "after the grant: the Critical get was answered {paged} of {}", ranks.len());
    // revoked, and dropped by the shard
    pager_critical(&pool, false);
    until_critical_is(&pager, false).await?;
    // waited as Standard and refused again
    let ranks = behind_a_held_queue(&pool, &pager, queued, Queued::Cold, critical_get()).await?;
    refused_as_standard(&ranks, queued * 9 / 10, "after the revoke");
    pool.exit()?;
    Ok(())
}

/// A revoke of the last `critical` its principal held ends a connection opened for Critical bundles at its next frame,
/// and its client's next connection is an ordinary one (item 538)
///
/// A cluster of one, `pager` holding every privilege on the rows and `critical` on them too. A client of the pager's
/// that sets its Critical bundles apart opens its connection for them with a Critical get, answered. Then `critical`
/// is revoked, and once the shard holds the revoke, the client's next Critical get goes on that connection, whose
/// relay sees the grants changed and the principal holding `critical` nowhere, and ends the connection before
/// reading the frame's body: the client is told `ConnectionLost`, the socket reset since its body was never read.
/// Its Critical get after that opens a connection afresh, which is not taken as Critical: behind a held queue it waits
/// as Standard and is refused, behind at least half of the queue, since its answer comes back on a connection the
/// client reads apart from the queue's. Before item 538 a Critical connection's relays kept Critical's queue for its
/// life, and the get was answered `Unauthorized` on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoke_ends_a_critical_connection_at_its_next_frame() -> Result<(), TestError> {
    // a cluster of one, the pager holding every privilege on the rows and then `critical` on them
    let temp_dir = utils::test_dir();
    let auth = Auth::default().required(true).user("pager", PASSWORD).grant("pager", "Warm", Privileges::ALL);
    let (pool, addr) = authenticated_cluster(&temp_dir, REVOKE_PORTS, auth).await?;
    // a client of the pager's with no connection for Critical bundles, which waits on the grants and queues gets of the
    // cold partitions, refused where each is judged
    let probe = one_connection(&addr, Some(Credentials::scram("pager", PASSWORD)), false).await?;
    write_once_admitted(&probe, Warm { id: 0, body: body("warm") }).await?;
    warm_rows(&probe).await?;
    pager_critical(&pool, true);
    until_critical_is(&probe, true).await?;
    // and one that sets them apart, whose Critical get opens its connection for them while it holds the grant
    let paged = one_connection(&addr, Some(Credentials::scram("pager", PASSWORD)), true).await?;
    paged.at(LatencyLevel::Critical).send_one(WarmGet::new(vec![7])).await?;
    assert_eq!(paged.critical_connections(), 1, "the Critical get did not open a connection of its own");
    // the grant revoked, and dropped by the shard
    pager_critical(&pool, false);
    until_critical_is(&probe, false).await?;
    // its next Critical get ends the connection it went on, unread
    let ended = paged.at(LatencyLevel::Critical).send_one(WarmGet::new(vec![7])).await.map(|_| ());
    eprintln!("the Critical get after the revoke: {ended:?}");
    match &ended {
        Err(Errors::Server { code: ErrorCode::ConnectionLost, .. }) => {}
        other => panic!("the Critical get after the revoke did not end its connection: {other:?}"),
    }
    // and the one after it, on a connection opened afresh, waits as Standard and is refused; its answer comes back on
    // a connection apart from the queue's, so it is held to half the queue rather than nine tenths
    let queued = QUEUED / 2;
    let then = vec![(Sent::Refused, paged.clone(), Some(LatencyLevel::Critical))];
    let ranks = behind_a_held_queue(&pool, &probe, queued, Queued::Cold, then).await?;
    refused_as_standard(&ranks, queued / 2, "after the revoke");
    assert_eq!(paged.critical_connections(), 1, "the ended connection was not replaced by one");
    pool.exit()?;
    Ok(())
}

/// How many partitions the timing's Critical gets read
const COLD: u64 = 100_000;

/// How many rows the timing's Standard gets read
const WARM: u64 = 10_000;

/// How many documents the timing's Bulk scan pages through
const DOCS: usize = 8;

/// How many lines each document holds, about 16 MiB of them
const LINES: usize = 40_000;

/// How many tasks send the timing's Standard gets, each a bundle at a time
const STANDARD_TASKS: usize = 16;

/// How many gets a timing's Standard bundle carries
const STANDARD_BUNDLE: u64 = 16;

/// Nanoseconds on the monotonic clock
fn now_ns() -> u64 {
    let mut spec = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: the clock is one every Linux has, and the call writes the struct it is handed alone
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut spec) };
    // a monotonic clock is never negative
    u64::try_from(spec.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(spec.tv_nsec).unwrap_or(0)
}

/// The timing's node: one shard placed for a timing, room for every row, and storage where `SHOAL_LEVELS_DIR` names
///
/// # Arguments
///
/// * `temp_dir` - The node's storage directory
fn timing_conf(temp_dir: &tempfile::TempDir) -> Conf {
    // a single shard, so every get and every page is on it
    let mut conf = utils::build_single_shard_config(temp_dir);
    // room for every row read in an arm, so no eviction runs beside the gets
    conf.resources.memory = 2usize << 30;
    // the cores nothing else pins (item 472)
    utils::place_timing(&mut conf);
    conf
}

/// A directory for the timing's storage, under `SHOAL_LEVELS_DIR` or cargo's own
fn storage_dir() -> Result<tempfile::TempDir, TestError> {
    // a filesystem that reads directly, as a node's roots are, where one is named
    match std::env::var("SHOAL_LEVELS_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            Ok(tempfile::TempDir::new_in(dir)?)
        }
        Err(_) => Ok(utils::test_dir()),
    }
}

/// Stop a node and let its port go
///
/// # Arguments
///
/// * `pool` - The node
async fn stop(pool: ShoalPool<LevelsDb>) -> Result<(), TestError> {
    // its shards stopped, then a moment for the port
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// A row of any of the timing's three tables, so its load writes them in one pass
#[derive(Clone)]
enum AnyRow {
    /// A Standard row
    Warm(Warm),
    /// A Critical partition
    Cold(Cold),
    /// A document's line
    Line(Line),
}

/// Write every one of the timing's rows, a hundred to a bundle
///
/// # Arguments
///
/// * `client` - The client to write through
async fn load(client: &Client) -> Result<(), TestError> {
    // the Standard rows, the Critical partitions, then the documents
    let warm = (0..WARM).map(|id| AnyRow::Warm(Warm { id, body: body("warm") }));
    let cold = (0..COLD).map(|id| AnyRow::Cold(Cold { id, body: body("cold") }));
    let lines = (0..DOCS).flat_map(|doc| {
        (0..LINES).map(move |seq| {
            AnyRow::Line(Line {
                doc: format!("doc{doc}"),
                seq: format!("{seq:06}"),
                body: body("line"),
            })
        })
    });
    let rows: Vec<AnyRow> = warm.chain(cold).chain(lines).collect();
    for chunk in rows.chunks(100) {
        // each bundle a hundred rows of whichever tables
        let mut query = client.query();
        for row in chunk {
            query = match row.clone() {
                AnyRow::Warm(row) => query.add(row),
                AnyRow::Cold(row) => query.add(row),
                AnyRow::Line(row) => query.add(row),
            };
        }
        let mut stream = client.send(query).await?;
        while stream.next().await?.is_some() {}
    }
    Ok(())
}

/// The latencies' figures, in microseconds
///
/// # Arguments
///
/// * `latencies` - Each latency, in nanoseconds
fn figures(latencies: &mut [u64]) -> serde_json::Value {
    // sorted, so a quantile is a rank
    latencies.sort_unstable();
    let n = latencies.len();
    #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let at = |quantile: f64| -> f64 {
        if n == 0 {
            return 0.0;
        }
        latencies[((n as f64 * quantile).ceil() as usize).clamp(1, n) - 1] as f64 / 1000.0
    };
    #[allow(clippy::cast_precision_loss)]
    let mean = if n == 0 { 0.0 } else { latencies.iter().sum::<u64>() as f64 / n as f64 / 1000.0 };
    serde_json::json!({"n": n, "p50_us": at(0.5), "p90_us": at(0.9), "p99_us": at(0.99), "p999_us": at(0.999), "max_us": at(1.0), "mean_us": mean})
}

/// Run one arm of the timing: a node started afresh, its Standard rows made resident, its load started, then gets of
/// cold partitions at the rate for the arm's length, one JSON line
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
/// * `side` - `control`, the gets named at no level; `critical`, the gets at Critical, their reads on the latency ring;
///   or `main`, the gets at Critical, their reads kept on the main ring (F181)
/// * `load` - `alone`, `standard`, `bulk` or `both`
/// * `first_key` - The first `Cold` key this arm reads
/// * `secs` - How long its gets run
/// * `rate` - Their rate a second
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
async fn arm(
    temp_dir: &tempfile::TempDir,
    side: &str,
    load: &str,
    first_key: u64,
    secs: u64,
    rate: f64,
) -> Result<serde_json::Value, TestError> {
    // Critical's reads kept on their device's ring for the main side alone, read as the node names its queues (F181)
    shoal::server::faults::keep_critical_reads_on_main_ring(side == "main");
    // a node afresh, so every cold partition starts on disk, and where its shard ran
    let (client, pool) = utils::start_with_conf::<LevelsDb>(timing_conf(temp_dir)).await?;
    utils::report_placement(pool.shard_cpus());
    let client = Arc::new(client);
    // every Standard row read once, so each Standard get after finds it resident
    for chunk in (0..WARM).collect::<Vec<_>>().chunks(500) {
        let mut stream = client.send(client.query().add(WarmGet::new(chunk.to_vec()))).await?;
        while stream.next().await?.is_some() {}
    }
    let stop_load = Arc::new(AtomicBool::new(false));
    let standard_gets = Arc::new(AtomicU64::new(0));
    let bulk_pages = Arc::new(AtomicU64::new(0));
    let mut loads = Vec::new();
    // Standard gets at saturation: tasks each sending a bundle of gets as the last is answered
    if load == "standard" || load == "both" {
        for task in 0..STANDARD_TASKS {
            let (client, stop_load, standard_gets) = (client.clone(), stop_load.clone(), standard_gets.clone());
            loads.push(tokio::spawn(async move {
                let mut next = task as u64 * 997;
                while !stop_load.load(Ordering::Relaxed) {
                    // a bundle over keys spread across the rows
                    let ids: Vec<u64> = (0..STANDARD_BUNDLE).map(|at| (next + at * 7919) % WARM).collect();
                    next = next.wrapping_add(131);
                    let mut stream = client.send(client.query().add(WarmGet::new(ids))).await?;
                    while stream.next().await?.is_some() {}
                    standard_gets.fetch_add(STANDARD_BUNDLE, Ordering::Relaxed);
                }
                Ok::<(), TestError>(())
            }));
        }
    }
    // the Bulk scan: the documents paged through back to back
    if load == "bulk" || load == "both" {
        let (client, stop_load, bulk_pages) = (client.clone(), stop_load.clone(), bulk_pages.clone());
        loads.push(tokio::spawn(async move {
            while !stop_load.load(Ordering::Relaxed) {
                let mut scan = client.scan(LineScan::new()).latency(LatencyLevel::Bulk).start().await?;
                while let Some(page) = scan.next_page().await {
                    page?;
                    bulk_pages.fetch_add(1, Ordering::Relaxed);
                    if stop_load.load(Ordering::Relaxed) {
                        break;
                    }
                }
            }
            Ok::<(), TestError>(())
        }));
    }
    // the load a moment to settle
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (standard_before, pages_before, from) =
        (standard_gets.load(Ordering::Relaxed), bulk_pages.load(Ordering::Relaxed), now_ns());
    // the gets, open loop, each a task of its own timed from its send, each a fresh key
    let level = (side == "critical" || side == "main").then_some(LatencyLevel::Critical);
    let count = (secs as f64 * rate) as u64;
    let mut gets = Vec::with_capacity(count as usize);
    let start = now_ns();
    for at in 0..count {
        // its time, waited for unless it is due already
        let due = start + (at as f64 * 1e9 / rate) as u64;
        let now = now_ns();
        if due > now {
            tokio::time::sleep(Duration::from_nanos(due - now)).await;
        }
        let key = (first_key + at) % COLD;
        let client = client.clone();
        gets.push(tokio::spawn(async move {
            let sent = now_ns();
            match level {
                Some(level) => client.at(level).send_one(ColdGet::new(vec![key])).await?,
                None => client.send_one(ColdGet::new(vec![key])).await?,
            };
            Ok::<u64, TestError>(now_ns() - sent)
        }));
    }
    let mut latencies = Vec::with_capacity(gets.len());
    for get in gets {
        latencies.push(get.await.expect("a get's task")?);
    }
    let window = (now_ns() - from) as f64 / 1e9;
    let (standard_after, pages_after) = (standard_gets.load(Ordering::Relaxed), bulk_pages.load(Ordering::Relaxed));
    // the load stopped and its tasks joined, then the node
    stop_load.store(true, Ordering::Relaxed);
    for task in loads {
        task.await.expect("a load's task")?;
    }
    let critical_connections = client.critical_connections();
    drop(client);
    stop(pool).await?;
    // and the next node's Critical reads on the latency ring again
    shoal::server::faults::keep_critical_reads_on_main_ring(false);
    Ok(serde_json::json!({
        "side": side,
        "load": load,
        "rate": rate,
        "secs": secs,
        "gets": figures(&mut latencies),
        "standard_gets_per_s": (standard_after - standard_before) as f64 / window,
        "bulk_pages_per_s": (pages_after - pages_before) as f64 / window,
        "critical_connections": critical_connections,
    }))
}

/// X43's leg 1 ported: a get of a cold partition at Critical beside every load, against the same get named at no
/// level, in each run's order (m40-shard's third criterion)
///
/// One shard, placed by `utils::place_timing`. `Warm` is the rows the Standard gets read, resident before each arm;
/// `Cold` a hundred thousand small partitions, archived, each get a key its node has not read; `Line` documents a
/// Bulk scan pages through back to back. Each side runs beside each load: none, Standard gets at saturation, the
/// Bulk scan, and both. `LEVELS_SIDES` (`control critical`) names the sides, `main` among them for a Critical get
/// whose read stays on the main ring (F181); `LEVELS_ORDER` (`A B B A`) names the runs, `A` the sides in
/// `LEVELS_SIDES`'s order and `B` reversed; `LEVELS_SECS` (`20`) is how long each arm's gets run, `LEVELS_RATE`
/// (`200`) their rate, and `LEVELS_LOADS` the loads (every one).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "a timing, run by hand in release"]
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
async fn levels_timing() -> Result<(), TestError> {
    // the run's settings
    let order = std::env::var("LEVELS_ORDER").unwrap_or_else(|_| "A B B A".to_owned());
    let secs: u64 = std::env::var("LEVELS_SECS").ok().and_then(|secs| secs.parse().ok()).unwrap_or(20);
    let rate: f64 = std::env::var("LEVELS_RATE").ok().and_then(|rate| rate.parse().ok()).unwrap_or(200.0);
    let loads = std::env::var("LEVELS_LOADS").unwrap_or_else(|_| "alone standard bulk both".to_owned());
    let sides_named = std::env::var("LEVELS_SIDES").unwrap_or_else(|_| "control critical".to_owned());
    let in_order: Vec<&str> = sides_named.split_whitespace().collect();
    let mut out = std::env::var("LEVELS_OUT")
        .ok()
        .map(|path| std::fs::OpenOptions::new().create(true).append(true).open(path))
        .transpose()?;
    // the tables written once, then a start and a stop so the start's merge and its passes are done
    let temp_dir = storage_dir()?;
    let (client, pool) = utils::start_with_conf::<LevelsDb>(timing_conf(&temp_dir)).await?;
    load(&client).await?;
    tokio::time::sleep(Duration::from_secs(3)).await;
    drop(client);
    stop(pool).await?;
    let (client, pool) = utils::start_with_conf::<LevelsDb>(timing_conf(&temp_dir)).await?;
    tokio::time::sleep(Duration::from_secs(3)).await;
    drop(client);
    stop(pool).await?;
    // every run's arms, each a fresh node
    let mut first_key = 0;
    for (run, letter) in order.split_whitespace().enumerate() {
        // A runs the sides in the order named, B reversed
        let mut sides = in_order.clone();
        if letter == "B" {
            sides.reverse();
        }
        for load in loads.split_whitespace() {
            for side in sides.iter().copied() {
                let mut line = arm(&temp_dir, side, load, first_key, secs, rate).await?;
                first_key = (first_key + (secs as f64 * rate) as u64) % COLD;
                line["run"] = serde_json::json!(run + 1);
                line["order"] = serde_json::json!(letter);
                println!("{line}");
                if let Some(out) = out.as_mut() {
                    writeln!(out, "{line}")?;
                }
            }
        }
    }
    Ok(())
}
