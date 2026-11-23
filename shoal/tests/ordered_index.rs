//! A declared order's index kept at apply on a standalone node ([F164](../../docs/src/features/order-index-at-apply.md))
//!
//! A table that declares an order keeps, on each shard, an index of its live partitions by their order
//! encodings, changed in the same apply as the rows and committed with the archives. These rows drive a
//! declared table's writes against a model, under a configuration that rotates its logs, evicts its
//! partitions and pages its map as hard as it goes, and hold every shard's index to the table's live
//! partitions with the order check: after the writes, after a clean restart, and after a kill. A key
//! whose identity another key's partition has in its tablet is refused by name, and so is a row whose
//! entry passes its bound.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::{Errors, Shoal};
use shoal::server::replication::{OrderCheck, ReplicationVerb};
use shoal::shared::identity::TableId;
use shoal::shared::queries::ConditionRefusal;
use shoal::shared::traits::{PartitionKeySupport, RkyvSupport};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::collections::BTreeMap;
use std::time::Duration;

mod utils;

use utils::TestError;

/// One sensor's reading a day, in day order under its sensor, its reading covered
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "IndexDb", spread = 1)]
pub struct Reading {
    /// The sensor, which places its partition
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions
    #[shoal(partition, order)]
    pub day: u32,
    /// What the sensor read, covered
    #[shoal(update, cover)]
    pub value: i64,
    /// A note, covered and updatable, whose length an update may move past an entry's bound
    #[shoal(update, cover)]
    pub note: String,
    /// A payload no entry covers
    #[shoal(update)]
    pub payload: String,
}

/// The schema every row here belongs to
#[db]
pub struct IndexDb {
    /// The readings
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
}

/// A client of the schema
type Client = Shoal<IndexDbClient>;

/// A reading of a sensor and a day with a value
///
/// # Arguments
///
/// * `sensor` - The sensor
/// * `day` - The day
/// * `value` - The value
fn reading(sensor: u64, day: u32, value: i64) -> Reading {
    Reading {
        sensor,
        day,
        value,
        note: format!("n{value}"),
        payload: "p".repeat(64),
    }
}

/// Every shard's order check of the readings, summed
///
/// # Arguments
///
/// * `pool` - The node
fn check(pool: &ShoalPool<IndexDb>) -> Result<OrderCheck, TestError> {
    let answers = pool.replication_verb(ReplicationVerb::OrderCheck {
        table: TableId::of("Reading"),
    })?;
    let mut total = OrderCheck::default();
    for answer in answers {
        let answer: OrderCheck = serde_json::from_value(answer.expect("a shard checks its index")).expect("a check");
        total.declared |= answer.declared;
        total.partitions += answer.partitions;
        total.entries += answer.entries;
        total.missing += answer.missing;
        total.extra += answer.extra;
        total.wrong += answer.wrong;
    }
    Ok(total)
}

/// Send one write and return why it was refused, or `None` if it was applied
///
/// # Arguments
///
/// * `client` - The client
/// * `query` - The write
async fn refusal_of<Q: Into<IndexDbQueryKinds>>(client: &Client, query: Q) -> Result<Option<ConditionRefusal>, TestError> {
    match client.send_one(query).await {
        Ok(_) => Ok(None),
        Err(Errors::Refused { reason, .. }) => Ok(Some(reason)),
        Err(error) => Err(error.into()),
    }
}

/// Send one update or delete and say whether it found a row to change; a refusal fails the test
///
/// # Arguments
///
/// * `client` - The client
/// * `query` - The write
async fn found<Q: Into<IndexDbQueryKinds>>(client: &Client, query: Q) -> Result<bool, TestError> {
    match client.send_one(query).await {
        Ok(_) => Ok(true),
        Err(Errors::QueryDidNotSucceed { .. }) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Read a reading back, if one is stored
///
/// # Arguments
///
/// * `client` - The client
/// * `sensor` - The sensor
/// * `day` - The day
async fn get(client: &Client, sensor: u64, day: u32) -> Result<Option<Reading>, TestError> {
    match client.send_one(ReadingGet::new(vec![(sensor, day)])).await {
        Ok(response) => Ok(response
            .access::<Reading>()?
            .and_then(|rows| rows.first())
            .map(|row| <Reading as RkyvSupport>::deserialize(row).expect("a row"))),
        Err(Errors::QueryDidNotSucceed { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// A seeded stream of writes against a model: inserts, overwrites, updates and deletes over a few
/// sensors' days, so partitions are made, rewritten, moved in their covers and removed, many of them
/// after their rows were evicted and archived
///
/// # Arguments
///
/// * `client` - The client
/// * `model` - The rows every write so far leaves, by key
/// * `seed` - The seed
/// * `writes` - How many writes
async fn drive(client: &Client, model: &mut BTreeMap<(u64, u32), Reading>, seed: u64, writes: usize) -> Result<(), TestError> {
    // a small generator of its own, so a failure replays from its seed
    let mut state = seed | 1;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..writes {
        let sensor = next() % 4;
        let day = (next() % 64) as u32;
        let value = (next() % 1000) as i64;
        match next() % 4 {
            // an insert, of a new day or over one
            0 | 1 => {
                let row = reading(sensor, day, value);
                assert_eq!(refusal_of(client, row.clone()).await?, None);
                model.insert((sensor, day), row);
            }
            // an update of the covered value, the uncovered payload, or both
            2 => {
                let update = ReadingUpdate {
                    partition_key: (sensor, day),
                    value: Some(value),
                    note: None,
                    payload: (value % 2 == 0).then(|| format!("q{value}")),
                };
                // it finds a row exactly where the model holds one
                assert_eq!(found(client, update).await?, model.contains_key(&(sensor, day)), "update {sensor} {day}");
                if let Some(row) = model.get_mut(&(sensor, day)) {
                    row.value = value;
                    if value % 2 == 0 {
                        row.payload = format!("q{value}");
                    }
                }
            }
            // a delete
            _ => {
                assert_eq!(found(client, ReadingDelete::new(sensor, day)).await?, model.remove(&(sensor, day)).is_some(), "delete {sensor} {day}");
            }
        }
    }
    Ok(())
}

/// Hold every row of a model to what the node reads back
///
/// # Arguments
///
/// * `client` - The client
/// * `model` - The rows the writes left
async fn holds(client: &Client, model: &BTreeMap<(u64, u32), Reading>) -> Result<(), TestError> {
    for sensor in 0..4 {
        for day in 0..64 {
            assert_eq!(get(client, sensor, day).await?.as_ref(), model.get(&(sensor, day)), "{sensor} {day}");
        }
    }
    Ok(())
}

/// Random inserts, updates and deletes of a declared table leave its index naming exactly its live
/// partitions, resident and archived, after the writes and after a clean restart
#[tokio::test]
async fn writes_keep_the_index_naming_its_live_partitions() -> Result<(), TestError> {
    // logs rotated every few writes, partitions evicted at every turn, the map paged hard
    let temp_dir = utils::test_dir();
    let conf = || utils::build_pressured_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf()).await?;
    let mut model = BTreeMap::new();
    drive(&client, &mut model, 0x0164_0001, 2_000).await?;
    // every shard's index names exactly the live partitions, once the logs are compacted or not
    holds(&client, &model).await?;
    let checked = check(&pool)?;
    assert!(checked.declared, "the readings declare an order");
    assert_eq!(checked.partitions, model.len() as u64, "{checked:?}");
    assert!(checked.agrees(), "{checked:?}");
    // and again after a clean restart, its logs replayed and its runs reopened
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf()).await?;
    holds(&client, &model).await?;
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == model.len() as u64, "{checked:?}");
    // more writes over the reopened index, then a last look
    drive(&client, &mut model, 0x0164_0002, 1_000).await?;
    holds(&client, &model).await?;
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == model.len() as u64, "{checked:?}");
    pool.exit()?;
    Ok(())
}

/// The writes the crash row's child makes
const CRASH_WRITES: usize = 600;

/// The child half of [`the_index_and_its_rows_change_in_one_apply`]: writes against a model on its
/// parent's dir, every write acknowledged, then hangs to be killed
#[tokio::test]
#[ignore]
async fn the_index_and_its_rows_change_in_one_apply_child() -> Result<(), TestError> {
    let dir = std::env::var(utils::CRASH_DIR_VAR).expect("crash test dir not set");
    let mut conf = utils::build_crash_config(std::path::Path::new(&dir), 0);
    // its logs rotate often, so some are compacted and some are not when it dies
    conf.storage.default.filesystem.latency_sensitive.intent_log_size = 4 << 10;
    let (client, _pool) = utils::start_with_conf::<IndexDb>(conf).await?;
    let mut model = BTreeMap::new();
    drive(&client, &mut model, 0x0164_0003, CRASH_WRITES).await?;
    println!("{}", utils::CRASH_READY_LINE);
    use std::io::Write;
    std::io::stdout().flush().unwrap();
    std::future::pending::<()>().await;
    unreachable!()
}

/// A crash between an apply and a flush leaves no entry without its partition and none missing
///
/// The child is killed with every write acknowledged, some of its logs compacted and some not; the
/// start that follows replays them, loading every partition a replayed delete names, and its index
/// names exactly the live partitions the model says, each with its row's cover.
#[tokio::test]
async fn the_index_and_its_rows_change_in_one_apply() -> Result<(), TestError> {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    let temp_dir = utils::test_dir();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "the_index_and_its_rows_change_in_one_apply_child", "--ignored", "--nocapture"])
        .env(utils::CRASH_DIR_VAR, temp_dir.path())
        .stdout(Stdio::piped())
        .spawn()
        .expect("Failed to spawn the child");
    let stdout = child.stdout.take().unwrap();
    let ready = BufReader::new(stdout)
        .lines()
        .map_while(Result::ok)
        .any(|line| line.trim() == utils::CRASH_READY_LINE);
    child.kill().expect("Failed to kill the child");
    child.wait().expect("Failed to reap the child");
    assert!(ready, "the child never acknowledged its writes");
    // the model the child drove, rebuilt from its seed
    let mut model = BTreeMap::new();
    let (client, pool) = utils::start_with_conf::<IndexDb>(utils::build_crash_config(temp_dir.path(), 0)).await?;
    {
        // the same seeded writes, applied to a model alone
        let mut state = 0x0164_0003u64 | 1;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..CRASH_WRITES {
            let sensor = next() % 4;
            let day = (next() % 64) as u32;
            let value = (next() % 1000) as i64;
            match next() % 4 {
                0 | 1 => {
                    model.insert((sensor, day), reading(sensor, day, value));
                }
                2 => {
                    if let Some(row) = model.get_mut(&(sensor, day)) {
                        row.value = value;
                        if value % 2 == 0 {
                            row.payload = format!("q{value}");
                        }
                    }
                }
                _ => {
                    model.remove(&(sensor, day));
                }
            }
        }
    }
    holds(&client, &model).await?;
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == model.len() as u64, "{checked:?}");
    pool.exit()?;
    Ok(())
}

/// Two days of sensor 7 whose identities are equal: one tablet, and the same low bits of their
/// whole keys' hashes, found once by `a_search_for_two_colliding_days` and frozen here
const COLLIDING: (u32, u32) = (25_229_672, 117_100_463);

/// Every order index file under a node's directory, of any shard and table
///
/// # Arguments
///
/// * `dir` - The node's directory
fn order_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    // walked whole, a file named for an order index kept
    let mut files = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("a directory").flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if entry.file_name().to_string_lossy().contains(".order-") {
                files.push(path);
            }
        }
    }
    files
}

/// An index whose files are lost, or whose manifest does not check, is made again from its table's
/// archives at the next start before its logs replay, and agrees with its rows
/// ([F165](../../docs/src/features/order-index-carried.md))
#[tokio::test]
async fn an_index_lost_or_unreadable_is_made_again_from_its_archives() -> Result<(), TestError> {
    // logs rotated every few writes and partitions evicted at every turn, so the archives hold most rows
    let temp_dir = utils::test_dir();
    let conf = || utils::build_pressured_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf()).await?;
    let mut model = BTreeMap::new();
    drive(&client, &mut model, 0x0165_0001, 1_500).await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // every order index file lost: the start makes every index again from its archives
    let files = order_files(temp_dir.path());
    assert!(files.iter().any(|file| file.to_string_lossy().ends_with("order-manifest")), "{files:?}");
    for file in &files {
        std::fs::remove_file(file).expect("removed");
    }
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf()).await?;
    holds(&client, &model).await?;
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == model.len() as u64, "{checked:?}");
    drive(&client, &mut model, 0x0165_0002, 500).await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // a manifest whose byte is flipped: that index is made again, the others opened as they were
    let manifests: Vec<_> =
        order_files(temp_dir.path()).into_iter().filter(|file| file.to_string_lossy().ends_with("order-manifest")).collect();
    assert!(!manifests.is_empty());
    let mut bytes = std::fs::read(&manifests[0]).expect("a manifest");
    bytes[200] ^= 0x40;
    std::fs::write(&manifests[0], bytes).expect("written");
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf()).await?;
    holds(&client, &model).await?;
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == model.len() as u64, "{checked:?}");
    // and it keeps agreeing under more writes
    drive(&client, &mut model, 0x0165_0003, 500).await?;
    holds(&client, &model).await?;
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == model.len() as u64, "{checked:?}");
    pool.exit()?;
    Ok(())
}

/// A rehome to fewer executors, which moves their archives, removes every order index first, and each
/// executor's start makes its index again from the archives it ends with, agreeing with its rows
/// ([F165](../../docs/src/features/order-index-carried.md))
#[tokio::test]
async fn a_rehome_makes_every_index_again_from_the_archives_it_moved() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let at_cores = |cores: usize| {
        let mut conf = utils::build_pressured_config(&temp_dir);
        conf.resources.cores = Some(cores);
        conf
    };
    // writes on four executors, evicted and archived as they go
    let (client, pool) = utils::start_with_conf::<IndexDb>(at_cores(4)).await?;
    let mut model = BTreeMap::new();
    drive(&client, &mut model, 0x0165_0004, 1_500).await?;
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == model.len() as u64, "{checked:?}");
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // a start at two rehomes the vanished executors' records, and every index agrees with its rows
    let (client, pool) = utils::start_with_conf::<IndexDb>(at_cores(2)).await?;
    assert!(pool.rehome().is_some(), "the start at two executors ran no rehome");
    holds(&client, &model).await?;
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == model.len() as u64, "{checked:?}");
    drive(&client, &mut model, 0x0165_0005, 500).await?;
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == model.len() as u64, "{checked:?}");
    pool.exit()?;
    Ok(())
}

/// Two keys with one identity in one tablet: the second is refused `KeyCollision` and changes nothing
#[tokio::test]
async fn a_colliding_key_is_refused_by_name() -> Result<(), TestError> {
    let (first, second) = COLLIDING;
    assert_ne!(first, second, "the colliding pair is frozen");
    assert_eq!(
        Reading::get_partition_key_from_values(&(7, first)),
        Reading::get_partition_key_from_values(&(7, second)),
        "the frozen pair collides"
    );
    let temp_dir = utils::test_dir();
    let conf = || utils::build_pressured_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf()).await?;
    // the first key's row, then the second's, refused by name
    assert_eq!(refusal_of(&client, reading(7, first, 1)).await?, None);
    assert_eq!(refusal_of(&client, reading(7, second, 2)).await?, Some(ConditionRefusal::KeyCollision));
    assert_eq!(get(&client, 7, first).await?, Some(reading(7, first, 1)));
    // again once the first is evicted and archived, read back from disk to be judged
    for day in 100..400u32 {
        client.send_one(reading(9, day, i64::from(day))).await?;
    }
    assert_eq!(refusal_of(&client, reading(7, second, 3)).await?, Some(ConditionRefusal::KeyCollision));
    // and after a restart, nothing of the second key reached the archives or the index
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf()).await?;
    assert_eq!(get(&client, 7, first).await?, Some(reading(7, first, 1)));
    let checked = check(&pool)?;
    assert!(checked.agrees(), "{checked:?}");
    // a delete frees the identity for the other key
    client.send_one(ReadingDelete::new(7, first)).await?;
    assert_eq!(refusal_of(&client, reading(7, second, 4)).await?, None);
    assert_eq!(get(&client, 7, second).await?, Some(reading(7, second, 4)));
    let checked = check(&pool)?;
    assert!(checked.agrees(), "{checked:?}");
    pool.exit()?;
    Ok(())
}

/// What one query of the refused key did, as a person reads it
///
/// # Arguments
///
/// * `client` - The client
/// * `query` - The query
async fn outcome_of<Q: Into<IndexDbQueryKinds>>(client: &Client, query: Q) -> Result<String, TestError> {
    // an applied write, one that found no row, or a refusal by name
    match client.send_one(query).await {
        Ok(_) => Ok("applied".to_owned()),
        Err(Errors::QueryDidNotSucceed { .. }) => Ok("found no row".to_owned()),
        Err(Errors::Refused { reason, .. }) => Ok(format!("refused {reason:?}")),
        Err(error) => Err(error.into()),
    }
}

/// Read every reading a get of several keys answers
///
/// # Arguments
///
/// * `client` - The client
/// * `keys` - The sensors and days the get names, in its order
async fn get_all(client: &Client, keys: Vec<(u64, u32)>) -> Result<Vec<Reading>, TestError> {
    match client.send_one(ReadingGet::new(keys)).await {
        Ok(response) => Ok(response
            .access::<Reading>()?
            .map(|rows| {
                rows.iter()
                    .map(|row| <Reading as RkyvSupport>::deserialize(row).expect("a row"))
                    .collect()
            })
            .unwrap_or_default()),
        Err(Errors::QueryDidNotSucceed { .. }) => Ok(Vec::new()),
        Err(error) => Err(error.into()),
    }
}

/// Send every query a client can name the refused key of the colliding pair by, and say what reached the
/// other key's row: each finding a line, none when every query was held to its own key
///
/// # Arguments
///
/// * `client` - The client
/// * `stored` - The first key's row as it is stored
async fn reaches_of_the_refused_key(client: &Client, stored: &Reading) -> Result<Vec<String>, TestError> {
    use shoal::shared::queries::ConditionalWrite;
    let (first, second) = COLLIDING;
    let mut found = Vec::new();
    // a get of the refused key answers nothing
    if let Some(row) = get(client, 7, second).await? {
        found.push(format!("a get of the refused day {second} answered {row:?}"));
    }
    // a get naming both answers the stored row alone, whichever it names first
    for keys in [vec![(7, second), (7, first)], vec![(7, first), (7, second)]] {
        let rows = get_all(client, keys.clone()).await?;
        if rows != vec![stored.clone()] {
            found.push(format!("a get of {keys:?} answered {rows:?}"));
        }
    }
    // an exists of the refused key answers false
    if client.exists(ReadingExists::new((7, second))).await? {
        found.push("an exists of the refused day answered true".to_owned());
    }
    // an update, a delete, and each made conditional on a row existing, refused by name
    let update = ReadingUpdate {
        partition_key: (7, second),
        value: Some(-5),
        note: None,
        payload: None,
    };
    let refused = format!("refused {:?}", ConditionRefusal::KeyCollision);
    let outcomes = [
        ("an update", outcome_of(client, update.clone()).await?),
        ("a delete", outcome_of(client, ReadingDelete::new(7, second)).await?),
        ("a conditional update", outcome_of(client, update.if_matches(ReadingFilter)).await?),
        (
            "a conditional delete",
            outcome_of(client, ReadingDelete::new(7, second).if_matches(ReadingFilter)).await?,
        ),
    ];
    for (kind, outcome) in outcomes {
        if outcome != refused {
            found.push(format!("{kind} of the refused day was {outcome}"));
        }
    }
    // and the stored row is as it was
    let now = get(client, 7, first).await?;
    if now.as_ref() != Some(stored) {
        found.push(format!("the stored day {first} reads back as {now:?}"));
    }
    Ok(found)
}

/// A key refused as a collision is held to its own key by every other query: a get answers nothing, an exists
/// false, and an update, a delete and each made conditional are refused `KeyCollision`, the other key's row left as
/// it was, resident, archived and after a restart ([item 441](../../docs/src/appendix/resolved/key-named-beside-its-identity.md))
#[tokio::test]
async fn a_key_refused_as_a_collision_reaches_no_other_keys_row() -> Result<(), TestError> {
    let (first, second) = COLLIDING;
    let temp_dir = utils::test_dir();
    let conf = || utils::build_pressured_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf()).await?;
    // the first key's row stored, the second's refused
    let stored = reading(7, first, 1);
    assert_eq!(refusal_of(&client, stored.clone()).await?, None);
    assert_eq!(refusal_of(&client, reading(7, second, 2)).await?, Some(ConditionRefusal::KeyCollision));
    // every query of the second held to its own key while the first is resident
    let mut found = reaches_of_the_refused_key(&client, &stored).await?;
    // again once the first is evicted and archived, read back from disk to be judged
    for day in 100..400u32 {
        client.send_one(reading(9, day, i64::from(day))).await?;
    }
    let archived = reaches_of_the_refused_key(&client, &stored).await?;
    found.extend(archived.into_iter().map(|line| format!("archived: {line}")));
    // and after a restart, nothing of the refused key's writes reached the archives or the index
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf()).await?;
    let restarted = reaches_of_the_refused_key(&client, &stored).await?;
    found.extend(restarted.into_iter().map(|line| format!("restarted: {line}")));
    let checked = check(&pool)?;
    pool.exit()?;
    assert!(found.is_empty(), "the refused key reached the other key's row:\n{}", found.join("\n"));
    assert!(checked.agrees(), "{checked:?}");
    Ok(())
}

/// A row whose entry passes its bound is refused by name, as an insert and as an update, and changes
/// nothing
#[tokio::test]
async fn an_entry_past_its_bound_is_refused_by_name() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<IndexDb>(utils::build_config(&temp_dir)).await?;
    // a note covered past 255 bytes refuses the insert
    let mut long = reading(1, 1, 1);
    long.note = "n".repeat(300);
    assert_eq!(refusal_of(&client, long).await?, Some(ConditionRefusal::OrderEntry));
    assert_eq!(get(&client, 1, 1).await?, None);
    // and an update that would grow it past the bound, the row left as it was
    assert_eq!(refusal_of(&client, reading(1, 2, 2)).await?, None);
    let update = ReadingUpdate {
        partition_key: (1, 2),
        value: None,
        note: Some("n".repeat(300)),
        payload: None,
    };
    assert_eq!(refusal_of(&client, update).await?, Some(ConditionRefusal::OrderEntry));
    assert_eq!(get(&client, 1, 2).await?, Some(reading(1, 2, 2)));
    let checked = check(&pool)?;
    assert!(checked.agrees() && checked.partitions == 1, "{checked:?}");
    pool.exit()?;
    Ok(())
}

/// Find two days of sensor 7 whose identities collide, once, to freeze in [`COLLIDING`]: a birthday
/// search over 2^27 days of the 52 low bits of their whole keys' hashes, on every core
#[test]
#[ignore]
fn a_search_for_two_colliding_days() {
    // the low bits of every day's identity, its tablet the same for one sensor
    const DAYS: u32 = 1 << 27;
    let low = u64::MAX >> shoal::shared::placement::TABLET_BITS;
    let threads = std::thread::available_parallelism().map_or(8, std::num::NonZero::get) as u32;
    let mut lows: Vec<u64> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|thread| {
                scope.spawn(move || {
                    let mut lows = Vec::new();
                    let mut day = thread;
                    while day < DAYS {
                        lows.push(Reading::get_partition_key_from_values(&(7, day)) & low);
                        day += threads;
                    }
                    lows
                })
            })
            .collect();
        handles.into_iter().flat_map(|handle| handle.join().expect("a thread")).collect()
    });
    lows.sort_unstable();
    let twins: Vec<u64> = lows.windows(2).filter(|pair| pair[0] == pair[1]).map(|pair| pair[0]).collect();
    drop(lows);
    assert!(!twins.is_empty(), "no collision among {DAYS} days; search more");
    // the days that make the first twin's bits
    let days: Vec<u32> = (0..DAYS)
        .filter(|day| Reading::get_partition_key_from_values(&(7, *day)) & low == twins[0])
        .collect();
    println!("COLLIDING = ({}, {})", days[0], days[1]);
}

/// The readings the merge crash row writes before its second child deletes them
const MERGE_CRASH_ROWS: u64 = 400;

/// The child half of [`a_merge_that_dies_after_its_archives_leaves_the_index_with_them`]: its first run writes
/// every reading and stops cleanly; its second deletes them one after another until a merge dies past its sync
#[tokio::test]
#[ignore]
async fn a_merge_that_dies_after_its_archives_leaves_the_index_with_them_child() -> Result<(), TestError> {
    let dir = std::env::var(utils::CRASH_DIR_VAR).expect("crash test dir not set");
    let mut conf = utils::build_crash_config(std::path::Path::new(&dir), 0);
    // its logs rotate every few writes, so a merge runs soon after the deletes begin
    conf.storage.default.filesystem.latency_sensitive.intent_log_size = 4 << 10;
    let (client, pool) = utils::start_with_conf::<IndexDb>(conf).await?;
    if std::env::var("ORDER_MERGE_CRASH_DELETES").is_err() {
        // the first run: every reading, then a clean stop that leaves them archived
        for at in 0..MERGE_CRASH_ROWS {
            client.send_one(reading(at % 4, (at / 4) as u32, at as i64)).await?;
        }
        pool.exit()?;
        return Ok(());
    }
    // the second: what its start replays merged first, then the point armed and the readings deleted until
    // a merge dies past its archives' sync
    tokio::time::sleep(Duration::from_secs(2)).await;
    shoal::server::replication::install::crash_point::arm(shoal::server::replication::install::CrashPoint::MergeSynced);
    for at in 0..MERGE_CRASH_ROWS {
        client.send_one(ReadingDelete::new(at % 4, (at / 4) as u32)).await?;
    }
    // a merge that has not died yet dies at the next rotation
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        client.send_one(reading(9, 0, 0)).await?;
        client.send_one(ReadingDelete::new(9, 0)).await?;
    }
}

/// A merge that dies once its archives are synced and its map repointed, before it reports itself done,
/// leaves an index that agrees with the rows its archives hold, every deleted reading's entry gone with it
/// ([Resolved #436](../../docs/src/appendix/resolved/order-index-follows-its-merges.md))
///
/// Before the fix a job committed the index after its archives were seen, so a death between them left the
/// deleted rows' entries behind, and a start's replay, which loads a deleted partition to read its entry
/// from, finds the partition already gone from the archives.
#[tokio::test]
async fn a_merge_that_dies_after_its_archives_leaves_the_index_with_them() -> Result<(), TestError> {
    use std::process::Command;
    let temp_dir = utils::test_dir();
    let run = |deletes: bool| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "a_merge_that_dies_after_its_archives_leaves_the_index_with_them_child", "--ignored", "--nocapture"])
            .env(utils::CRASH_DIR_VAR, temp_dir.path())
            .stdout(std::process::Stdio::null());
        if deletes {
            command.env("ORDER_MERGE_CRASH_DELETES", "1");
        }
        command.status().expect("the child runs")
    };
    assert!(run(false).success(), "the first child did not write its readings");
    let died = run(true);
    assert_eq!(died.code(), Some(137), "the second child did not die at the armed point: {died:?}");
    // started again on what it left, its index agrees with its rows
    let (_client, pool) = utils::start_with_conf::<IndexDb>(utils::build_crash_config(temp_dir.path(), 0)).await?;
    let checked = check(&pool)?;
    assert!(checked.declared && checked.agrees(), "{checked:?}");
    pool.exit()?;
    Ok(())
}
