//! Integration tests for a standalone node's figures (F182)
//!
//! A standalone node answers the `Stats` read about itself, as the leader of a cluster of one: what each table's
//! archives and each bucket hold, and what its clients were answered
//! ([F182](../../docs/src/features/standalone-stats.md)).

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::Conf;
use shoal::shared::protocol::admin::{AdminError, AdminKind, AdminOutcome, AdminRequest};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::stats::{ClusterStatsView, NodeStats, TableStats};
use shoal::storage::FileSystem;
use shoal::tables::{EphemeralUnsortedTable, PersistentSortedTable, PersistentUnsortedTable};
use shoal::Bucket;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::time::{Duration, Instant};
use uuid::Uuid;

mod utils;

use utils::TestError;

/// One row a partition
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SizedDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// Several rows a partition
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SizedDb")]
pub struct Event {
    /// The partition key
    #[shoal(partition)]
    pub host: u64,
    /// Where a row sorts
    #[shoal(sort)]
    pub at: u64,
    /// Some bytes
    pub body: String,
}

/// Rows kept in memory alone
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SizedDb")]
pub struct Session {
    /// The partition key
    #[shoal(partition)]
    pub user: u64,
}

/// A bucket's marker
#[derive(Debug, Clone, Copy)]
pub struct Posters;

/// A schema of each kind of table
#[db]
pub struct SizedDb {
    /// One row a partition
    pub films: PersistentUnsortedTable<Film, FileSystem>,
    /// Several
    pub events: PersistentSortedTable<Event, FileSystem>,
    /// Nothing stored
    pub sessions: EphemeralUnsortedTable<Session>,
    /// A bucket, which holds objects
    pub posters: Bucket<Posters>,
}

/// The partitions `Film` is given
const FILMS: u64 = 60;

/// The partitions `Event` is given
const HOSTS: u64 = 25;

/// How long the node is given to compact what was written
const COMPACTED_WITHIN: Duration = Duration::from_secs(60);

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

/// The config of a standalone node of two shards that archives what it is given at once
///
/// # Arguments
///
/// * `dir` - The directory its data is under
fn conf(dir: &tempfile::TempDir) -> Conf {
    let mut conf = utils::bind_buckets(utils::build_pressured_config(dir), &["Posters"]);
    // a bucket's objects are counted by its reclamation pass, so one is run often
    conf.storage.object_timings.reclaim_poll = Duration::from_millis(200).into();
    conf
}

/// Make an administrative read, returning what it was answered
///
/// # Arguments
///
/// * `client` - The client
/// * `kind` - What is read
async fn ask(client: &Shoal<SizedDbClient>, kind: AdminKind) -> Result<Result<AdminOutcome, AdminError>, TestError> {
    let request = AdminRequest { op: Uuid::new_v4(), expected_version: 0, kind };
    Ok(client.admin(&request).await?.outcome)
}

/// Read the node's figures, holding their frame to being a cluster of one's
///
/// # Arguments
///
/// * `client` - The client
/// * `table` - The table to narrow them to, if one
async fn figures(client: &Shoal<SizedDbClient>, table: Option<&str>) -> Result<NodeStats, TestError> {
    let answer = ask(client, AdminKind::Stats { table: table.map(str::to_owned) }).await?;
    let Ok(AdminOutcome::Read(value)) = answer else {
        panic!("the figures were not answered: {answer:?}");
    };
    let mut view: ClusterStatsView = serde_json::from_value(value).expect("a view");
    // a client reads it as every member's, and asks no other node
    assert!(view.is_leader_view());
    assert_eq!(view.table.as_deref(), table);
    assert_eq!((view.members.len(), view.leader), (1, Some(view.answered_by)));
    let member = view.members.remove(0);
    assert_eq!((member.role.as_str(), member.state.as_str(), member.stale), ("standalone", "up", false));
    let stats = member.stats.expect("its figures");
    assert_eq!(stats.shards, 2);
    Ok(stats)
}

/// A table's figures
///
/// # Arguments
///
/// * `stats` - The node's
/// * `name` - The table
fn table<'a>(stats: &'a NodeStats, name: &str) -> &'a TableStats {
    stats.tables.iter().find(|table| table.table == name).unwrap_or_else(|| panic!("no {name}: {:?}", stats.tables))
}

/// Hold the figures to every partition written, each counted once
///
/// # Arguments
///
/// * `stats` - The node's figures
fn hold_every_partition(stats: &NodeStats) {
    for (name, partitions) in [("Film", FILMS), ("Event", HOSTS)] {
        let held = table(stats, name);
        assert_eq!(held.partitions, partitions, "{held:?}");
        // its rows' bodies are a thousand bytes a partition at least
        assert!(held.bytes > partitions * 1000, "{held:?}");
        // nobody else holds a copy, so what it holds is what it leads
        assert_eq!((held.partitions_led, held.bytes_led, held.tablets_led), (held.partitions, held.bytes, held.tablets));
        assert_eq!(held.tablets, 4096, "{held:?}");
    }
    // a table with no archives is listed, and nothing is counted of it
    let kept = table(stats, "Session");
    assert_eq!((kept.partitions, kept.bytes), (0, 0));
}

/// A standalone node with rows compacted answers each table's partitions and bytes over both its shards, and so it
/// does started again
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_standalone_node_answers_what_its_tables_hold() -> Result<(), TestError> {
    let dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<SizedDb>(conf(&dir)).await?;
    client.bucket::<Posters>().put("alien.png", &[7; 300]).await?;
    // a partition is archived once its log is turned over, so the same rows are written until every one was
    let deadline = Instant::now() + COMPACTED_WITHIN;
    let stats = loop {
        let mut bundle = client.query();
        for id in 0..FILMS {
            bundle = bundle.add(Film { id, body: "f".repeat(1000) });
            bundle = bundle.add(Session { user: id });
        }
        for host in 0..HOSTS {
            for at in 0..4 {
                bundle = bundle.add(Event { host, at, body: "e".repeat(300) });
            }
        }
        sent!(client, bundle);
        let stats = figures(&client, None).await?;
        let (films, events) = (table(&stats, "Film").partitions, table(&stats, "Event").partitions);
        // one is never counted twice, whichever shard holds it
        assert!(films <= FILMS && events <= HOSTS, "{films} films and {events} events");
        let posters = stats.buckets.get("Posters").map_or(0, |posters| posters.objects);
        if (films, events, posters) == (FILMS, HOSTS, 1) {
            break stats;
        }
        assert!(Instant::now() < deadline, "{films} films, {events} events and {posters} posters");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    hold_every_partition(&stats);
    assert_eq!(stats.buckets["Posters"].bytes, 300);
    // the node's own figures come with them
    assert!(stats.free_bytes > 0 && stats.resident_bytes > 0 && !stats.hostname.is_empty(), "{stats:?}");
    drop(client);
    pool.exit()?;
    // the archives are what is counted, so a start with nothing written answers the same
    let (client, pool) = utils::start_with_conf::<SizedDb>(conf(&dir)).await?;
    hold_every_partition(&figures(&client, None).await?);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// The figures are narrowed to a table that is asked for, one the schema lacks is refused, and a read of the
/// cluster is refused still
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_is_narrowed_to_and_a_cluster_read_is_refused() -> Result<(), TestError> {
    let dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<SizedDb>(conf(&dir)).await?;
    let stats = figures(&client, Some("Film")).await?;
    let names: Vec<&str> = stats.tables.iter().map(|table| table.table.as_str()).collect();
    assert_eq!(names, ["Film"]);
    let refused = ask(&client, AdminKind::Stats { table: Some("Flim".to_owned()) }).await?.expect_err("no such table");
    assert!(refused.msg.contains("no table is named Flim") && refused.msg.contains("Film"), "{refused:?}");
    let refused = ask(&client, AdminKind::Members).await?.expect_err("it is in no cluster");
    assert_eq!(refused.code(), ErrorCode::Unavailable);
    drop(client);
    pool.exit()?;
    Ok(())
}

/// What the node's clients were answered between two reads is a rate, whichever shards the reads reached
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_read_has_rates() -> Result<(), TestError> {
    let dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<SizedDb>(conf(&dir)).await?;
    let first = figures(&client, None).await?;
    assert!(first.queries.ops.is_empty(), "{:?}", first.queries);
    let mut bundle = client.query();
    for user in 0..200 {
        bundle = bundle.add(Session { user });
    }
    sent!(client, bundle);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let second = figures(&client, None).await?;
    let rate: f64 = second.queries.ops.iter().map(|op| op.rate.r10s).sum();
    assert!(rate > 0.0, "{:?}", second.queries);
    drop(client);
    pool.exit()?;
    Ok(())
}
