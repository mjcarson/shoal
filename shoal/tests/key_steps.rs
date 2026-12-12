//! Integration tests for keys a caller names, stepped through as pipelined gets (F149)
//!
//! `client.step_keys::<Film>(ids, |keys| FilmGet::new(keys).into())` hands each key back in the
//! order it was named with the rows a get found for it ([F149](../../docs/src/features/key-steps.md)).
//! These drive it against a standalone node in process: the order, a key named twice and one that
//! found nothing, a sorted table's partitions, a filter and a projection, a step refused part way,
//! and a helper dropped with steps in flight.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::{Errors, Shoal};
use shoal::server::conf::Auth;
use shoal::shared::auth::Credentials;
use shoal::shared::grants::Privileges;
use shoal::shared::protocol::error::ErrorCode;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

mod utils;

use utils::TestError;

/// A row of an unsorted table, with a field a get can filter on
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "StepDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The year it came out, which a get can filter on
    #[shoal(filter)]
    pub year: u32,
    /// Its title
    pub title: String,
}

/// A film's title alone
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Film")]
pub struct FilmTitle {
    /// The film
    #[shoal(partition)]
    pub id: u64,
    /// Its title
    pub title: String,
}

/// A row of a sorted table: a film's reviews, several to a partition
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "StepDb")]
pub struct Review {
    /// The film reviewed
    #[shoal(partition)]
    pub film: String,
    /// Who reviewed it
    #[shoal(sort)]
    pub author: u64,
    /// What they said
    pub body: String,
}

/// A schema of an unsorted and a sorted table
#[db]
pub struct StepDb {
    /// The films
    #[shoal(projections(FilmTitle))]
    pub films: PersistentUnsortedTable<Film, FileSystem>,
    /// Their reviews
    pub reviews: PersistentSortedTable<Review, FileSystem>,
}

/// A film
///
/// # Arguments
///
/// * `id` - The film
fn film(id: u64) -> Film {
    Film {
        id,
        year: 1980 + (id % 40) as u32,
        title: format!("film {id}"),
    }
}

/// The reviews of a film: as many as its number modulo five, so some films have none
///
/// # Arguments
///
/// * `film` - The film's number
fn reviews(film: u64) -> Vec<Review> {
    (0..film % 5)
        .map(|author| Review {
            film: format!("film-{film}"),
            author,
            body: format!("review {author} of film {film}"),
        })
        .collect()
}

/// Write some rows, a bundle of two hundred at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The rows, as queries
async fn load<Q: Into<<StepDbClient as shoal::shared::traits::QuerySupport>::QueryKinds> + Clone>(
    client: &Shoal<StepDbClient>,
    rows: &[Q],
) -> Result<(), TestError> {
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
    Ok(())
}

/// The keys the tests step through: present films out of order, films that were never written,
/// and a film named twice, both times inside one step and once across steps
fn named() -> Vec<u64> {
    let mut keys: Vec<u64> = (0..300).rev().step_by(3).collect();
    // never written
    keys.insert(5, 10_000);
    keys.push(10_001);
    // named twice in a row, which a step of seven holds both of, and again much later
    keys.insert(20, 42);
    keys.insert(21, 42);
    keys.push(42);
    keys
}

/// Every key comes back once, in the order it was named, with its own rows; one never written with
/// none, one named twice twice
#[tokio::test]
async fn keys_come_back_in_the_order_they_were_named_with_their_rows() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, _pool) = utils::start::<StepDb>(&temp_dir).await?;
    let films: Vec<Film> = (0..300).map(film).collect();
    load(&client, &films).await?;
    let keys = named();
    // small steps and a narrow window, so a run crosses many steps and the window moves
    let mut steps = client
        .step_keys::<Film>(keys.clone(), |keys| FilmGet::new(keys).into())
        .chunk(7)
        .window(3);
    let mut handed = Vec::new();
    while let Some(found) = steps.next().await {
        let found = found?;
        let key = *found.key();
        match found.rows() {
            [] => assert!(key >= 300, "film {key} was written and came back with no row"),
            [row] => {
                assert!(key < 300, "film {key} was never written and came back with a row");
                assert_eq!(row.id, key, "film {key} came back with another film's row");
                assert_eq!(row.title.as_str(), format!("film {key}"));
            }
            rows => panic!("film {key} came back with {} rows", rows.len()),
        }
        handed.push(key);
    }
    assert_eq!(handed, keys, "the keys came back in another order than they were named");
    // every step's bundle was given back once it was answered
    assert_eq!(client.tracked(), 0, "a step's bundle was still tracked after the helper ended");
    Ok(())
}

/// A sorted table's partitions come back whole with their keys, a partition of no rows with none
#[tokio::test]
async fn a_sorted_partitions_rows_come_back_with_its_key() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, _pool) = utils::start::<StepDb>(&temp_dir).await?;
    let written: Vec<Review> = (0..120).flat_map(reviews).collect();
    load(&client, &written).await?;
    let keys: Vec<String> = (0..120).rev().map(|film| format!("film-{film}")).collect();
    let mut steps = client
        .step_keys::<Review>(keys.clone(), |keys| ReviewGet::new(keys).into())
        .chunk(16);
    let mut handed = Vec::new();
    while let Some(found) = steps.next().await {
        let found = found?;
        let film: u64 = found.key()["film-".len()..].parse().expect("a film's key");
        let authors: Vec<u64> = found.rows().iter().map(|review| review.author.to_native()).collect();
        assert_eq!(authors, (0..film % 5).collect::<Vec<u64>>(), "film {film}'s reviews");
        assert!(
            found.rows().iter().all(|review| review.film.as_str() == found.key().as_str()),
            "film {film} came back with another film's reviews"
        );
        handed.push(found.into_key());
    }
    assert_eq!(handed, keys);
    Ok(())
}

/// A step's get keeps its filter and its projection: a key the filter drops comes back with no
/// rows, and the rows come back as the projection
#[tokio::test]
async fn a_filter_and_a_projection_are_kept() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, _pool) = utils::start::<StepDb>(&temp_dir).await?;
    let films: Vec<Film> = (0..200).map(film).collect();
    load(&client, &films).await?;
    let keys: Vec<u64> = (0..200).collect();
    let mut steps = client
        .step_keys_as::<Film, FilmTitle>(keys.clone(), |keys| {
            FilmGet::new(keys)
                .filters(FilmFilter {
                    year: Some(vec![1985]),
                    ..Default::default()
                })
                .projection::<FilmTitle>()
                .into()
        })
        .chunk(32);
    let (mut handed, mut kept) = (Vec::new(), 0);
    while let Some(found) = steps.next().await {
        let found = found?;
        let key = *found.key();
        // only the films of 1985 pass the filter
        if film(key).year == 1985 {
            let titles: Vec<&str> = found.rows().iter().map(|title| title.title.as_str()).collect();
            assert_eq!(titles, vec![format!("film {key}").as_str()], "film {key}'s title");
            kept += 1;
        } else {
            assert!(found.is_empty(), "film {key} passed a filter it does not match");
        }
        handed.push(key);
    }
    assert_eq!(handed, keys);
    assert_eq!(kept, 5, "the films of 1985 among the first two hundred");
    Ok(())
}

/// A step refused part way ends the helper by its refusal: every key of the steps before it is handed
/// back, then the refusal once, then nothing
#[tokio::test]
async fn a_refused_step_ends_the_helper_by_its_refusal() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    // a principal who may read films and nothing of reviews
    let auth = Auth::default()
        .required(true)
        .user("owner", password)
        .user("reader", password)
        .grant("owner", "Film", Privileges::ALL)
        .grant("reader", "Film", Privileges::READ);
    let conf = utils::build_config(&temp_dir).auth(auth);
    let mut pool = ShoalPool::<StepDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let owner = Shoal::<StepDbClient>::with_credentials(&addr, Credentials::scram("owner", password)).await?;
    let films: Vec<Film> = (0..100).map(film).collect();
    load(&owner, &films).await?;
    let reader = Shoal::<StepDbClient>::with_credentials(&addr, Credentials::scram("reader", password)).await?;
    // the third step asks the table the reader holds nothing on
    let mut asked = 0;
    let mut steps = reader
        .step_keys::<Film>(0..100u64, move |keys| {
            asked += 1;
            if asked == 3 {
                ReviewGet::new(keys.iter().map(|key| format!("film-{key}")).collect()).into()
            } else {
                FilmGet::new(keys).into()
            }
        })
        .chunk(10)
        .window(4);
    let mut handed = Vec::new();
    let refusal = loop {
        match steps.next().await {
            Some(Ok(found)) => handed.push(*found.key()),
            Some(Err(error)) => break error,
            None => panic!("the helper ended without the refused step's refusal"),
        }
    };
    assert_eq!(handed, (0..20).collect::<Vec<u64>>(), "the keys of the steps before the refusal");
    match refusal {
        Errors::Server { code, msg, .. } => assert_eq!(code, ErrorCode::Unauthorized, "{msg}"),
        other => panic!("the refused step ended the helper by another error: {other:?}"),
    }
    assert!(steps.next().await.is_none(), "the helper went on after a refused step");
    drop(steps);
    // the steps in flight behind the refusal were dropped, and gave their bundles back
    wait_untracked(&reader).await;
    Ok(())
}

/// A forwarder between a client and a node whose answers to the client can be held
struct Gate {
    /// The address a client dials
    addr: String,
    /// Whether the node's bytes are passed on to the client
    open: watch::Sender<bool>,
}

impl Gate {
    /// Start forwarding to a node, its answers passed on until the gate is shut
    ///
    /// # Arguments
    ///
    /// * `node` - The node's address
    async fn start(node: String) -> Result<Self, TestError> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let (open, gate) = watch::channel(true);
        tokio::spawn(async move {
            // every connection the client opens, forwarded to the node
            while let Ok((client, _)) = listener.accept().await {
                let Ok(server) = TcpStream::connect(&node).await else {
                    return;
                };
                let (mut client_rx, mut client_tx) = client.into_split();
                let (mut server_rx, mut server_tx) = server.into_split();
                // what the client sends always reaches the node, its cancels too
                tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut client_rx, &mut server_tx).await;
                });
                // what the node answers waits at the gate
                let mut gate = gate.clone();
                tokio::spawn(async move {
                    let mut buffer = vec![0u8; 64 << 10];
                    loop {
                        let Ok(read) = server_rx.read(&mut buffer).await else {
                            return;
                        };
                        if read == 0 || gate.wait_for(|open| *open).await.is_err() {
                            return;
                        }
                        if client_tx.write_all(&buffer[..read]).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Ok(Gate { addr, open })
    }

    /// Hold every answer the node sends from now on
    fn shut(&self) {
        let _ = self.open.send(false);
    }
}

/// A helper dropped with steps in flight gives every step's bundle back
///
/// The node's answers are held at a forwarder once the client is connected, so every step the
/// helper asks is still in flight when it is dropped.
#[tokio::test]
async fn a_dropped_helper_leaves_nothing_tracked() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (writer, pool) = utils::start::<StepDb>(&temp_dir).await?;
    let films: Vec<Film> = (0..400).map(film).collect();
    load(&writer, &films).await?;
    let gate = Gate::start(pool.bound_addr().to_string()).await?;
    let client = Shoal::<StepDbClient>::new(&gate.addr).await?;
    // a get through the gate while it is open, so the client's connections are made
    let warmed = client.send_one(FilmGet::new(vec![1])).await?;
    assert_eq!(warmed.access::<Film>()?.map(|rows| rows.len()), Some(1));
    gate.shut();
    let mut steps = client
        .step_keys::<Film>(0..400u64, |keys| FilmGet::new(keys).into())
        .chunk(50)
        .window(4);
    // the helper asks its window of steps and waits for the first, which never comes
    let waited = tokio::time::timeout(Duration::from_millis(300), steps.next()).await;
    assert!(waited.is_err(), "a step was answered through a shut gate");
    assert_eq!(client.tracked(), 4, "the helper's window of steps was not in flight");
    drop(steps);
    // the client gives every step's bundle back while the node's answers are still held
    wait_untracked(&client).await;
    Ok(())
}

/// Wait until a client tracks no bundle, failing after five seconds
///
/// # Arguments
///
/// * `client` - The client
async fn wait_untracked(client: &Shoal<StepDbClient>) {
    let started = Instant::now();
    while client.tracked() != 0 {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{} bundles were still tracked five seconds after their helper was dropped",
            client.tracked()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// What stepping through keys costs beside a get a key and a get naming them all, on one node in
/// process: an ignored timing, never a benchmark, run in release
///
/// Ten thousand films asked in a scattered order, five times each way: one get a key awaited in turn,
/// the helper at its defaults, and one get naming every key. Prints keys a second each way. Its shards
/// are placed by `utils::place_timing`, off every core another process pins and off a taskset's, which
/// places only the client ([item 472](../../docs/src/appendix/resolved/timings-placed-off-pinned-cores.md)).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn the_helpers_cost_beside_a_get_a_key() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // the tests' node, on cores nothing else pins, said where
    let mut conf = utils::build_config(&temp_dir);
    utils::place_timing(&mut conf);
    let (client, pool) = utils::start_with_conf::<StepDb>(conf).await?;
    utils::report_placement(pool.shard_cpus());
    let films: Vec<Film> = (0..10_000).map(film).collect();
    load(&client, &films).await?;
    // a scattered order the node sees no run in
    let keys: Vec<u64> = (0..10_000u64).map(|i| (i * 7_919) % 10_000).collect();
    let rate = |took: Duration| keys.len() as f64 / took.as_secs_f64();
    for round in 0..5 {
        // one get a key, each awaited before the next
        let started = Instant::now();
        for key in &keys {
            let found = client.send_one(FilmGet::new(vec![*key])).await?;
            assert_eq!(found.access::<Film>()?.map(|rows| rows.len()), Some(1));
        }
        let one = rate(started.elapsed());
        // the helper at its defaults
        let started = Instant::now();
        let mut steps = client.step_keys::<Film>(keys.clone(), |keys| FilmGet::new(keys).into());
        let mut handed = 0;
        while let Some(found) = steps.next().await {
            assert_eq!(found?.len(), 1);
            handed += 1;
        }
        assert_eq!(handed, keys.len());
        let stepped = rate(started.elapsed());
        // one get naming every key
        let started = Instant::now();
        let found = client.send_one(FilmGet::new(keys.clone())).await?;
        assert_eq!(found.access::<Film>()?.map(|rows| rows.len()), Some(keys.len()));
        let whole = rate(started.elapsed());
        println!("round {round}: a get a key {one:.0} keys/s, stepped {stepped:.0} keys/s, one get {whole:.0} keys/s");
    }
    Ok(())
}
