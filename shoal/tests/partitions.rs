//! Integration tests for a table's largest and busiest partitions (F177)
//!
//! `SHOW LARGEST PARTITIONS OF` sizes what each node holds of a table, in memory and in its archives, and names the
//! largest by their keys. `SHOW BUSIEST PARTITIONS OF` counts the queries the nodes serve from when it is asked
//! ([F177](../../docs/src/features/hot-partitions.md)).

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::partitions::ClusterPartitions;
use shoal::client::{Errors, Shoal};
use shoal::server::conf::Auth;
use shoal::shared::auth::Credentials;
use shoal::shared::grants::{Privileges, EVERY_TABLE};
use shoal::shared::identity::TableId;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::partitions::{PartitionWeight, PartitionsAsk, PartitionsBy};
use shoal::shared::queries::ShqlShow;
use shoal::storage::FileSystem;
use shoal::tables::{EphemeralUnsortedTable, PersistentSortedTable, PersistentUnsortedTable};
use shoal::{Bucket, ShoalPool};
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod utils;

use utils::TestError;

/// One row a partition
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "HotDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// Many rows a partition, its key two fields
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "HotDb")]
pub struct Event {
    /// The first half of the partition key
    #[shoal(partition)]
    pub host: String,
    /// The second
    #[shoal(partition)]
    pub day: u32,
    /// Where a row sorts
    #[shoal(sort)]
    pub at: u64,
    /// Some bytes
    pub body: String,
}

/// Rows kept in memory alone
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "HotDb")]
pub struct Session {
    /// The partition key
    #[shoal(partition)]
    pub user: String,
    /// Some bytes
    pub body: String,
}

/// A bucket's marker
#[derive(Debug, Clone, Copy)]
pub struct Posters;

/// A schema of each kind of table
#[db]
pub struct HotDb {
    /// One row a partition
    pub films: PersistentUnsortedTable<Film, FileSystem>,
    /// Many
    pub events: PersistentSortedTable<Event, FileSystem>,
    /// Nothing stored
    pub sessions: EphemeralUnsortedTable<Session>,
    /// A bucket, for the tables it generates
    pub posters: Bucket<Posters>,
}

/// How long a pass over the tests' tables may take
const WITHIN: Duration = Duration::from_secs(20);

/// The partitions each table is given
const PARTITIONS: u64 = 60;

/// The partition written ten times larger than the rest
const LARGE: u64 = 37;

/// Send a bundle and hold every answer to having worked
///
/// # Arguments
///
/// * `client` - The client
/// * `bundle` - The queries
macro_rules! sent {
    ($client:expr, $bundle:expr) => {{
        let mut answers = $client.send($bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a query failed");
        }
    }};
}

/// Run a `SHOW`, returning its rows as they are drawn beside what the members said
///
/// # Arguments
///
/// * `client` - The client
/// * `statement` - The statement
async fn show(client: &Shoal<HotDbClient>, statement: &str) -> Result<(Vec<Vec<String>>, ClusterPartitions), Errors> {
    let show = ShqlShow::parse::<HotDbClient>(statement).expect("the statement parses");
    let found = client.show_shql(&show, WITHIN).await?;
    assert!(found.unreached.is_empty() && found.silent_shards.is_empty() && found.tablets_left.is_empty(), "{found:?}");
    let rows = found.rows.iter().map(|row| show.row(row, found.window_ms)).collect();
    Ok((rows, found))
}

/// Write the films and the events, one partition of each ten times larger than any other
///
/// # Arguments
///
/// * `client` - The client
async fn load(client: &Shoal<HotDbClient>) -> Result<(), TestError> {
    let mut bundle = client.query();
    for id in 0..PARTITIONS {
        let times = if id == LARGE { 10 } else { 1 };
        bundle = bundle.add(Film { id, body: "f".repeat(1000 * times) });
        bundle = bundle.add(Session { user: format!("u{id}"), body: "s".repeat(1000 * times) });
        for at in 0..(4 * times as u64) {
            bundle = bundle.add(Event { host: format!("h{id}"), day: 7, at, body: "e".repeat(250) });
        }
    }
    sent!(client, bundle);
    Ok(())
}

/// Hold a table's largest partition to being the one written so, and well ahead of the next
///
/// # Arguments
///
/// * `client` - The client
/// * `table` - The table
/// * `key` - The partition's key, as its row prints it
async fn largest_is(client: &Shoal<HotDbClient>, table: &str, key: &[&str]) -> Result<(), TestError> {
    let (rows, found) = show(client, &format!("SHOW LARGEST PARTITIONS OF {table} LIMIT 5")).await?;
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0][..key.len()], *key, "{table}: {rows:?}");
    let bytes: Vec<u64> = found.rows.iter().map(|row| row.weight.rank()).collect();
    assert!(bytes[0] > 10_000 && bytes[0] > 4 * bytes[1], "{table}: {bytes:?}");
    // every one of them is named, and the figure drawn is the one it was ranked by
    assert!(found.rows.iter().all(|row| row.key.is_some()), "{table}: {found:?}");
    assert_eq!(rows[0].last(), Some(&bytes[0].to_string()));
    Ok(())
}

/// A partition written ten times larger than the rest is named first by bytes, whether its rows are in memory,
/// in the archives alone, or read back by a node started again
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_largest_partition_is_named_first() -> Result<(), TestError> {
    for pressured in [false, true] {
        let dir = utils::test_dir();
        // under pressure every partition leaves memory once it is archived
        let conf = || {
            let conf = if pressured { utils::build_pressured_config(&dir) } else { utils::build_config(&dir) };
            utils::bind_buckets(conf, &["Posters"])
        };
        let (client, pool) = utils::start_with_conf::<HotDb>(conf()).await?;
        load(&client).await?;
        largest_is(&client, "Film", &["37"]).await?;
        largest_is(&client, "Event", &["\"h37\"", "7"]).await?;
        largest_is(&client, "Session", &["\"u37\""]).await?;
        drop(client);
        pool.exit()?;
        // from the archives and the log, and what a table in memory held is gone
        let (client, pool) = utils::start_with_conf::<HotDb>(conf()).await?;
        largest_is(&client, "Film", &["37"]).await?;
        largest_is(&client, "Event", &["\"h37\"", "7"]).await?;
        assert!(show(&client, "SHOW LARGEST PARTITIONS OF Session").await?.0.is_empty());
        // rows written over the archived ones are counted with them, and a deleted partition is not shown
        let mut bundle = client.query();
        for at in 100..200 {
            bundle = bundle.add(Event { host: "h5".to_owned(), day: 7, at, body: "e".repeat(2500) });
        }
        bundle = bundle.add(FilmDelete::new(LARGE));
        sent!(client, bundle);
        largest_is(&client, "Event", &["\"h5\"", "7"]).await?;
        let (films, _) = show(&client, "SHOW LARGEST PARTITIONS OF Film LIMIT 1000").await?;
        assert_eq!(films.len() as u64, PARTITIONS - 1);
        assert!(films.iter().all(|film| film[0] != "37"));
        drop(client);
        pool.exit()?;
    }
    Ok(())
}

/// The partition queried most is first, each query counted once however its read was answered: from memory,
/// parked for the archives, or split over the shards; and nothing from before or after the window
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_busiest_partition_is_named_first() -> Result<(), TestError> {
    for pressured in [false, true] {
        let dir = utils::test_dir();
        let conf = if pressured { utils::build_pressured_config(&dir) } else { utils::build_config(&dir) };
        let (client, pool) = utils::start_with_conf::<HotDb>(utils::bind_buckets(conf, &["Posters"])).await?;
        load(&client).await?;
        let client = Arc::new(client);
        let counting = {
            let client = client.clone();
            tokio::spawn(async move { show(&client, "SHOW BUSIEST PARTITIONS OF Film OVER 3s LIMIT 3").await })
        };
        // well within the window, which begins as each shard is asked
        tokio::time::sleep(Duration::from_millis(500)).await;
        for _ in 0..30 {
            sent!(client, client.query().add(FilmGet::new(vec![11])));
        }
        for body in ["a", "b", "c", "d"] {
            sent!(client, client.query().add(Film { id: 11, body: body.repeat(10) }));
        }
        // one get of many partitions is split over the shards, and is one read of each
        for _ in 0..10 {
            sent!(client, client.query().add(FilmGet::new(vec![11, 12, 13, 14])));
        }
        // another table's are another table's
        sent!(client, client.query().add(Session { user: "u1".to_owned(), body: String::new() }));
        let (rows, found) = counting.await.expect("the count's task")?;
        assert_eq!(found.rows[0].weight, PartitionWeight::Queries { reads: 40, writes: 4 }, "{found:?}");
        assert_eq!(rows[0][..4], ["11", "44", "40", "4"]);
        assert_eq!(rows.len(), 3);
        assert!(found.rows[1..].iter().all(|row| row.weight == PartitionWeight::Queries { reads: 10, writes: 0 }), "{found:?}");
        assert_eq!(found.undercount, 0);
        assert!((3000..4500).contains(&found.window_ms), "{}", found.window_ms);
        // a count begun after them has none of them
        let (rows, _) = show(&client, "SHOW BUSIEST PARTITIONS OF Film OVER 1s").await?;
        assert!(rows.is_empty(), "{rows:?}");
        drop(client);
        pool.exit()?;
    }
    Ok(())
}

/// A partition queried that holds no row is shown by its identity, since nothing kept says its key
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_with_no_row_has_no_key() -> Result<(), TestError> {
    let dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<HotDb>(utils::bind_buckets(utils::build_config(&dir), &["Posters"])).await?;
    let client = Arc::new(client);
    let counting = {
        let client = client.clone();
        tokio::spawn(async move { show(&client, "SHOW BUSIEST PARTITIONS OF Film OVER 1s").await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    // read, and never written
    sent!(client, client.query().add(FilmGet::new(vec![404])));
    let (_, found) = counting.await.expect("the count's task")?;
    assert_eq!(found.rows.len(), 1);
    assert_eq!((found.rows[0].key.as_ref(), found.rows[0].weight.rank()), (None, 1));
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A count ends once its client is gone, so four given up on leave room for the next, and a fifth at once is
/// refused
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_goes_takes_its_counts() -> Result<(), TestError> {
    let dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<HotDb>(utils::bind_buckets(utils::build_config(&dir), &["Posters"])).await?;
    let gone = Arc::new(Shoal::<HotDbClient>::new(&pool.bound_addr().to_string()).await?);
    let counts: Vec<_> = (0..4)
        .map(|_| {
            let gone = gone.clone();
            tokio::spawn(async move { show(&gone, "SHOW BUSIEST PARTITIONS OF Film OVER 60s").await.map(|_| ()) })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let refused = show(&client, "SHOW BUSIEST PARTITIONS OF Film OVER 1s").await.expect_err("a fifth was counted");
    assert!(matches!(refused, Errors::Server { code: ErrorCode::Shedding, .. }), "{refused:?}");
    for count in counts {
        count.abort();
        let _ = count.await;
    }
    drop(gone);
    // the shards look whether anybody waits a few times a second
    let deadline = Instant::now() + Duration::from_secs(10);
    while let Err(error) = show(&client, "SHOW BUSIEST PARTITIONS OF Film OVER 1s").await {
        assert!(matches!(error, Errors::Server { code: ErrorCode::Shedding, .. }), "{error:?}");
        assert!(Instant::now() < deadline, "the counts were never let go of");
    }
    drop(client);
    pool.exit()?;
    Ok(())
}

/// Whoever may read a table and not scan it is told no key of it, and a bucket's generated table is nobody's
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_who_may_scan_is_answered() -> Result<(), TestError> {
    let dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("reader", password)
        .grant("reader", "Film", Privileges::READ)
        .user("root", password)
        .grant("root", EVERY_TABLE, Privileges::ALL);
    let conf = utils::bind_buckets(utils::build_config(&dir), &["Posters"]).auth(auth);
    let mut pool = ShoalPool::<HotDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let reader = Shoal::<HotDbClient>::with_credentials(&addr, Credentials::scram("reader", password)).await?;
    let root = Shoal::<HotDbClient>::with_credentials(&addr, Credentials::scram("root", password)).await?;
    let ask = |table: &str| PartitionsAsk { table: TableId::of(table), by: PartitionsBy::Bytes { within_ms: 5000 }, limit: 5 };
    let code = |answer: Result<ClusterPartitions, Errors>| match answer {
        Err(Errors::Server { code, .. }) => code,
        other => panic!("it was not refused: {other:?}"),
    };
    assert_eq!(code(reader.partitions(ask("Film")).await), ErrorCode::Unauthorized);
    assert!(root.partitions(ask("Film")).await?.rows.is_empty());
    assert_eq!(code(root.partitions(ask("PostersObjectMeta")).await), ErrorCode::GeneratedTable);
    assert_eq!(code(root.partitions(ask("Nothing")).await), ErrorCode::UnknownOperation);
    pool.exit()?;
    Ok(())
}
