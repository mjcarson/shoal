//! Integration tests for persistent unsorted tables in Shoal

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::shared::traits::RkyvSupport;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalProjection, ShoalUnsortedTable};
use std::time::Duration;
use tempfile::TempDir;

mod utils;

use utils::TestError;

/// A simple sorted table for testing
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TestDb")]
pub struct TestRecord {
    /// The partition key - groups related records
    #[shoal(partition)]
    pub partition_key: String,
    /// Some data payload
    #[shoal(update)]
    pub data: String,
}

impl TestRecord {
    /// Create a new test record
    ///
    /// # Arguments
    ///
    /// * `partition_key`
    /// * `data`
    pub fn new<T: Into<String>>(partition_key: T, data: T) -> Self {
        TestRecord {
            partition_key: partition_key.into(),
            data: data.into(),
        }
    }
}

/// A projection of a test record that leaves its payload behind
///
/// An unsorted partition holds one row, so a projection of one carries its partition key and
/// nothing else, which lets a test tell which partitions answered. No projection has to carry
/// it: a get's answer says which partition each row came from
/// ([Resolved #365](../../docs/src/appendix/resolved/projection-without-its-partition-key.md)).
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, Eq)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "TestRecord")]
pub struct TestRecordKey {
    /// The partition this row belonged to
    #[shoal(partition)]
    pub partition_key: String,
}

/// A projection of a test record that leaves its partition key behind, its payload alone
///
/// This is item 365's "title alone": it names no `#[shoal(partition)]` field, which the derive
/// refused until [Resolved #365](../../docs/src/appendix/resolved/projection-without-its-partition-key.md).
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, Eq)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "TestRecord")]
pub struct TestRecordData {
    /// The payload of the row this came from
    pub data: String,
}

/// The test database schema
#[db]
pub struct TestDb {
    /// The sorted test table
    #[shoal(projections(TestRecordKey, TestRecordData))]
    pub test_record: PersistentUnsortedTable<TestRecord, FileSystem>,
}

/// Start a server, do nothing, and shut it back down
///
/// Startup replays the intent log into memory and then force compacts it into an
/// archive, so cycling the server twice after a write leaves that partition on
/// disk only: the third session has an empty log and nothing resident. That is
/// the state where updates and deletes have to go to disk to find their row.
///
/// # Arguments
///
/// * `temp_dir` - The storage dir this servers data lives in
async fn cycle_server(temp_dir: &TempDir) -> Result<(), TestError> {
    // start a shoal server on our existing data
    let (_client, pool) = utils::start::<TestDb>(temp_dir).await?;
    // shut it right back down
    pool.exit()?;
    // wait for threads to fully clean up and the port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// Insert a row and leave it on disk with nothing resident in memory
///
/// # Arguments
///
/// * `temp_dir` - The storage dir this servers data lives in
/// * `row` - The row to insert
async fn insert_then_evict_to_disk(temp_dir: &TempDir, row: &TestRecord) -> Result<(), TestError> {
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(temp_dir).await?;
    // insert our row
    client.send_one(row.clone()).await?;
    // shut down so our insert is left in the intent log
    pool.exit()?;
    // wait for threads to fully clean up and the port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    // cycle the server so our insert is compacted out of the log and into an archive
    cycle_server(temp_dir).await
}

/// Test setting up and tearing down a db
#[tokio::test]
async fn setup() {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client
    let (_client, pool) = utils::start::<TestDb>(&temp_dir)
        .await
        .expect("Failed to setup shoal server/client");
    // Shutdown server
    pool.exit().expect("Failed to shutdown server");
}

/// Test inserting and getting rows from shoal
#[tokio::test]
async fn insert() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // build a test partition to insert
    let test_data = TestRecord::new("partition_key", "woot");
    // send this query
    client.send_one(test_data.clone()).await?;
    // send this query
    let response = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    // access our response
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    // deserialize our test record
    let record = TestRecord::deserialize(access).unwrap();
    // make sure this record matches
    assert_eq!(test_data, record);
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// A get answered off disk returns exactly what the same get returns in memory
///
/// The unsorted twin of the sorted tables test of the same name. An unsorted partition read from
/// disk stays the archive it was read from, and the row it answers with is written straight out
/// of that archive rather than materialized first
/// ([F28](../../docs/src/features/rearchived-rows.md)). Which of the two a get takes depends on
/// where the partition happens to be, so the two have to be indistinguishable to a caller.
#[tokio::test]
async fn a_get_off_disk_answers_the_same_row_as_one_in_memory() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // a row whose payload is big enough that copying it would be worth avoiding
    let test_data = TestRecord::new("partition_key", "a payload worth copying");
    // read it once while it is still resident, which is the answer to match
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    client.send_one(test_data.clone()).await?;
    let resident = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    let resident_row =
        TestRecord::deserialize(resident.access::<TestRecord>()?.unwrap().first().unwrap())
            .unwrap();
    pool.exit()?;
    // wait for threads to fully clean up and the port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    // cycle once more so this insert has been compacted into an archive on disk
    cycle_server(&temp_dir).await?;
    // now ask for the same row against a server that has to read it off disk
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    let first = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    let first_row =
        TestRecord::deserialize(first.access::<TestRecord>()?.unwrap().first().unwrap()).unwrap();
    // and again, which is the get that is actually answered out of the archive
    //
    // the first get finds nothing resident, parks on the disk read and is replayed once the
    // partition has been loaded — and a replayed get takes the copying path, because the rows
    // its earlier executions found have to outlive the execution that found them. By the second
    // get the partition is accessible and nothing parks, so the reply is written straight out of
    // the archive. Both are checked here, since a caller cannot tell which it got
    let archived = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    let archived_row =
        TestRecord::deserialize(archived.access::<TestRecord>()?.unwrap().first().unwrap())
            .unwrap();
    // the row came back whole both times, and the two answers agree
    assert_eq!(resident_row, test_data);
    assert_eq!(
        first_row, resident_row,
        "a get replayed after a disk read returned a different row than the same get in memory"
    );
    assert_eq!(
        archived_row, resident_row,
        "a get answered out of an archive returned a different row than the same get in memory"
    );
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// A projected get answered off disk returns exactly what the same projection returns in memory
///
/// A projection is a strict subset of its rows fields, so there is no archived value of it to
/// point at and it is built however the partition is being held. This is the guard on the
/// constant that decides between the two.
#[tokio::test]
async fn a_projected_get_off_disk_answers_what_a_resident_one_does() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // a row whose payload is what the projection leaves behind
    let test_data = TestRecord::new("partition_key", "a payload worth skipping");
    // leave it on disk with nothing resident in memory
    insert_then_evict_to_disk(&temp_dir, &test_data).await?;
    // ask for the projection against a server that has to read it off disk
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    let response = client
        .send_one(
            TestRecordGet::new(vec![test_data.partition_key.clone()]).projection::<TestRecordKey>(),
        )
        .await?;
    let projected = TestRecordKey::deserialize(
        response
            .access::<TestRecordKey>()?
            .unwrap()
            .first()
            .unwrap(),
    )
    .unwrap();
    // the projection came back carrying only the field it named
    assert_eq!(
        projected,
        TestRecordKey {
            partition_key: test_data.partition_key.clone(),
        }
    );
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Test deleting rows from shoal
#[tokio::test]
async fn delete() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // build a test partition to insert
    let test_data = TestRecord::new("partition_key", "woot");
    // send this query
    client.send_one(test_data.clone()).await?;
    // send this query
    let response = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    // access our response
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    // deserialize our test record
    let record = TestRecord::deserialize(access).unwrap();
    // make sure this record matches
    assert_eq!(test_data, record);
    // now delete this record and make sure it was deleted
    client
        .send_one(TestRecordDelete::new("partition_key".into()))
        .await?;
    // check if this row still exists in shoal
    let exists = client
        .exists(TestRecordExists::new(test_data.partition_key.clone()))
        .await?;
    // make sure this row no longer exists
    assert!(!exists);
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Test updating rows in shoal
#[tokio::test]
async fn update() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // build a test partition to insert
    let test_data = TestRecord::new("partition_key", "original");
    // send this query
    client.send_one(test_data.clone()).await?;
    // verify the record was inserted
    let response = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    let record = TestRecord::deserialize(access).unwrap();
    assert_eq!(test_data, record);
    // now update this record
    client
        .send_one(TestRecordUpdate {
            partition_key: "partition_key".into(),
            data: Some("updated".into()),
        })
        .await?;
    // verify the record was updated
    let response = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    let record = TestRecord::deserialize(access).unwrap();
    assert_eq!(record.data, "updated");
    assert_eq!(record.partition_key, "partition_key");
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Test deleting a row whose partition is on disk but not in memory
#[tokio::test]
async fn delete_when_not_resident() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // build a test partition to insert
    let test_data = TestRecord::new("partition_key", "woot");
    // leave this row on disk with nothing resident in memory
    insert_then_evict_to_disk(&temp_dir, &test_data).await?;
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // delete this record, which has to be found on disk first
    //
    // `send_one` fails the query when the server answers Delete(false), so this
    // is also the assertion that our delete actually deleted something
    client
        .send_one(TestRecordDelete::new("partition_key".into()))
        .await?;
    // check if this row still exists in shoal
    let exists = client
        .exists(TestRecordExists::new(test_data.partition_key.clone()))
        .await?;
    // make sure this row no longer exists
    assert!(!exists);
    // Shutdown server
    pool.exit()?;
    // wait for threads to fully clean up and port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    // restart this server 3 times so our delete is replayed, then compacted, then
    // forgotten entirely; only a stale archive map entry could bring the row back
    for _ in 0..3 {
        // start a shoal server and build a client
        let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
        // check if this row has been resurrected
        let exists = client
            .exists(TestRecordExists::new(test_data.partition_key.clone()))
            .await?;
        // make sure this row is still deleted
        assert!(!exists);
        // Shutdown server
        pool.exit()?;
        // wait for threads to fully clean up and port to be released
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Ok(())
}

/// Test that a deleted row stays deleted when its tombstone is evicted
///
/// An unsorted delete replaces the partition with a tombstone, which is the only
/// thing shadowing the pre delete copy in the archive. It may not be evicted until
/// the log holding its delete intent has been compacted, so this runs the shard
/// under constant memory pressure to drop anything the server marks evictable.
#[tokio::test]
async fn delete_survives_eviction() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // build a test partition to insert
    let test_data = TestRecord::new("partition_key", "woot");
    // leave this row on disk with nothing resident in memory
    insert_then_evict_to_disk(&temp_dir, &test_data).await?;
    // start a shoal server that evicts everything it is allowed to evict
    let (client, pool) =
        utils::start_with_conf::<TestDb>(utils::build_pressured_config(&temp_dir)).await?;
    // delete this record, which has to be found on disk first
    client
        .send_one(TestRecordDelete::new("partition_key".into()))
        .await?;
    // give the shard time to evict anything it thinks is durable
    tokio::time::sleep(Duration::from_secs(2)).await;
    // check if this row still exists in shoal
    let exists = client
        .exists(TestRecordExists::new(test_data.partition_key.clone()))
        .await?;
    // make sure evicting the tombstone did not resurrect the row
    assert!(!exists);
    // Shutdown server
    pool.exit()?;
    // wait for threads to fully clean up and port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// Test updating a row whose partition is on disk but not in memory
#[tokio::test]
async fn update_when_not_resident() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // build a test partition to insert
    let test_data = TestRecord::new("partition_key", "original");
    // leave this row on disk with nothing resident in memory
    insert_then_evict_to_disk(&temp_dir, &test_data).await?;
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // update this record, which has to be found on disk first
    //
    // `send_one` fails the query when the server answers Update(false), so this
    // is also the assertion that our update actually updated something
    client
        .send_one(TestRecordUpdate {
            partition_key: "partition_key".into(),
            data: Some("updated".into()),
        })
        .await?;
    // verify the record was updated
    let response = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    let record = TestRecord::deserialize(access).unwrap();
    assert_eq!(record.data, "updated");
    // Shutdown server
    pool.exit()?;
    // wait for threads to fully clean up and port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // make sure our update survived being compacted into an archive
    let response = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    let record = TestRecord::deserialize(access).unwrap();
    assert_eq!(record.data, "updated");
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Test that a delete's tombstone does not shadow a later insert of the same key
#[tokio::test]
async fn insert_after_delete_when_not_resident() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // build a test partition to insert
    let test_data = TestRecord::new("partition_key", "original");
    // leave this row on disk with nothing resident in memory
    insert_then_evict_to_disk(&temp_dir, &test_data).await?;
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // delete this record, which has to be found on disk first
    client
        .send_one(TestRecordDelete::new("partition_key".into()))
        .await?;
    // build the replacement for the row we just deleted
    let replacement = TestRecord::new("partition_key", "replacement");
    // insert it over the tombstone our delete left behind
    client.send_one(replacement.clone()).await?;
    // verify our replacement is what we get back
    let response = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    let record = TestRecord::deserialize(access).unwrap();
    assert_eq!(replacement, record);
    // Shutdown server
    pool.exit()?;
    // wait for threads to fully clean up and port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // make sure our replacement survived the delete being compacted
    let response = client
        .send_one(TestRecordGet::new(vec![test_data.partition_key.clone()]))
        .await?;
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    let record = TestRecord::deserialize(access).unwrap();
    assert_eq!(replacement, record);
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Test that a limit of zero returns nothing at all
///
/// An unsorted partition holds exactly one row, so a limit of zero is the only limit
/// an unsorted get can ever reach. It is honoured so that `LIMIT 0` means the same
/// thing on both kinds of table.
#[tokio::test]
async fn get_with_a_zero_limit_returns_nothing() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // write a row to get back
    client
        .send_one(TestRecord::new("partition_key", "woot"))
        .await?;
    // get it back with a limit of zero
    let result = client
        .send_one(TestRecordGet::new(vec!["partition_key".to_string()]).limit(0))
        .await;
    // a get that asked for nothing gets nothing
    assert!(matches!(
        result,
        Err(shoal::client::Errors::QueryDidNotSucceed {
            kind: shoal::shared::responses::ResponseActionNames::Get,
            ..
        })
    ));
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// How many partitions the multi partition tests spread their rows over
///
/// This has to be enough that the consistent hash ring puts some of them on every shard, since
/// a get that never splits proves nothing about how split gets are put back together.
const SPREAD_PARTITIONS: usize = 20;

/// Write one row into each of `SPREAD_PARTITIONS` partitions
///
/// Returns the partition keys that were written to.
///
/// # Arguments
///
/// * `client` - The client to insert our rows with
async fn insert_spread_rows(
    client: &shoal::client::Shoal<TestDbClient>,
) -> Result<Vec<String>, TestError> {
    // build a partition key per partition we are spreading over
    let partition_keys = (0..SPREAD_PARTITIONS)
        .map(|index| format!("partition_{index}"))
        .collect::<Vec<_>>();
    // write a row into each of those partitions
    for partition_key in &partition_keys {
        client
            .send_one(TestRecord::new(partition_key.as_str(), "woot"))
            .await?;
    }
    Ok(partition_keys)
}

/// Run a get over these partitions and report the partition keys it answered with, in order
///
/// # Arguments
///
/// * `client` - The client to send our get with
/// * `partition_keys` - The partitions to read, in the order to read them
/// * `limit` - The most rows to ask for, if any
async fn get_partition_keys(
    client: &shoal::client::Shoal<TestDbClient>,
    partition_keys: Vec<String>,
    limit: Option<usize>,
) -> Result<Vec<String>, TestError> {
    // build a get over every one of these partitions, with a limit if we were given one
    let mut get = TestRecordGet::new(partition_keys);
    if let Some(limit) = limit {
        get = get.limit(limit);
    }
    // send it and collect the partitions the rows it answered with came from
    let mut stream = client.send(client.query().add(get)).await?;
    let mut found = Vec::new();
    while let Some(response) = stream.next().await? {
        if let Some(rows) = response.access::<TestRecord>()? {
            for row in rows.iter() {
                found.push(row.partition_key.to_string());
            }
        }
    }
    Ok(found)
}

/// Test that an unsorted get can read several partitions at once
///
/// An unsorted get used to name a single partition, so `id = 1 AND id = 2` bound only the first
/// value and the second was dropped without a word.
#[tokio::test]
async fn get_reads_several_partitions() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client, which runs more than one shard
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // write a row into each of our partitions
    let partition_keys = insert_spread_rows(&client).await?;
    // read every one of them back in a single get
    let found = get_partition_keys(&client, partition_keys.clone(), None).await?;
    // each partition should have answered with its own row, exactly once
    assert_eq!(found, partition_keys);
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Test that an unsorted get returns its partitions in the order it named them
#[tokio::test]
async fn get_returns_partitions_in_query_order() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client, which runs more than one shard
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // write a row into each of our partitions
    let partition_keys = insert_spread_rows(&client).await?;
    // naming the partitions backwards should turn the answer round with them
    let reversed = partition_keys.iter().rev().cloned().collect::<Vec<_>>();
    let found = get_partition_keys(&client, reversed.clone(), None).await?;
    assert_eq!(found, reversed);
    // and the same query has to answer the same way every time it runs
    for run in 1..10 {
        let repeated = get_partition_keys(&client, reversed.clone(), None).await?;
        assert_eq!(repeated, found, "run {run} answered in a different order");
    }
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Test that a limit on an unsorted get keeps the partitions it named first
#[tokio::test]
async fn get_limit_takes_the_first_partitions() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client, which runs more than one shard
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // write a row into each of our partitions
    let partition_keys = insert_spread_rows(&client).await?;
    // ask for fewer rows than we have partitions
    let found = get_partition_keys(&client, partition_keys.clone(), Some(3)).await?;
    // the rows we keep have to come from the partitions we named first
    assert_eq!(found, partition_keys[..3].to_vec());
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Run a projected get over these partitions and report the keys it answered with, in order
///
/// This is the twin of `get_partition_keys` and reads the projections own variant of the
/// response, which is what a projected get answers in.
///
/// # Arguments
///
/// * `client` - The client to send our get with
/// * `partition_keys` - The partitions to read, in the order to read them
/// * `limit` - The most rows to ask for, if this get should set a limit
async fn get_projected_keys(
    client: &shoal::client::Shoal<TestDbClient>,
    partition_keys: Vec<String>,
    limit: Option<usize>,
) -> Result<Vec<String>, TestError> {
    // build a projected get over every one of these partitions, with a limit if we have one
    let mut get = TestRecordGet::new(partition_keys).projection::<TestRecordKey>();
    if let Some(limit) = limit {
        get = get.limit(limit);
    }
    // send it and collect the partitions the rows it answered with came from
    let mut stream = client.send(client.query().add(get)).await?;
    let mut found = Vec::new();
    while let Some(response) = stream.next().await? {
        if let Some(rows) = response.access::<TestRecordKey>()? {
            for row in rows.iter() {
                found.push(row.partition_key.to_string());
            }
        }
    }
    Ok(found)
}

/// Test that a projected get on an unsorted table answers with the projection
#[tokio::test]
async fn projection_returns_only_its_own_fields() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // write a row to read back
    client
        .send_one(TestRecord::new("partition_key", "woot"))
        .await?;
    // read it back as the projection instead of as the whole row
    let response = client
        .send_one(
            TestRecordGet::new(vec!["partition_key".to_owned()]).projection::<TestRecordKey>(),
        )
        .await?;
    // the row is in the projections variant, not the tables
    let rows = response.access::<TestRecordKey>()?.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows.first().unwrap().partition_key.as_str(),
        "partition_key"
    );
    // reaching for the row type is the wrong type, not an empty answer
    assert!(response.access::<TestRecord>().is_err());
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Test that a projected get spread over several shards keeps its partition order and its limit
///
/// The shard collecting the shares of a split get puts its rows back in order by the groups its
/// answer carries (F27), and no longer asks a row which partition it came from, so a projection
/// need not name its partition: `a_projection_without_its_partition_key_answers_a_get` is this
/// test's keyless twin.
#[tokio::test]
async fn projection_orders_rows_across_partitions() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client, which runs more than one shard
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // write a row into each of our partitions
    let partition_keys = insert_spread_rows(&client).await?;
    // read them all back as the projection, in the order named here
    let found = get_projected_keys(&client, partition_keys.clone(), None).await?;
    assert_eq!(found, partition_keys);
    // a limit still keeps the partitions this get named first
    let limited = get_projected_keys(&client, partition_keys.clone(), Some(3)).await?;
    assert_eq!(limited, partition_keys[..3].to_vec());
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// Test that a projection reads an unsorted partition that is still an archive on disk
#[tokio::test]
async fn projection_reads_an_archived_partition() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // build a test row to insert
    let test_data = TestRecord::new("partition_key", "woot");
    // leave this row on disk with nothing resident in memory
    insert_then_evict_to_disk(&temp_dir, &test_data).await?;
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // read it back as the projection, which has to find it on disk first
    let response = client
        .send_one(
            TestRecordGet::new(vec!["partition_key".to_owned()]).projection::<TestRecordKey>(),
        )
        .await?;
    // the projection came out of the archive
    let rows = response.access::<TestRecordKey>()?.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows.first().unwrap().partition_key.as_str(),
        "partition_key"
    );
    // Shutdown server
    pool.exit()?;
    // wait for threads to fully clean up and the port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// Write one row into each of `SPREAD_PARTITIONS` partitions, each with a payload of its own
///
/// Returns each partition key beside the payload written under it, in the order written.
///
/// # Arguments
///
/// * `client` - The client to insert our rows with
async fn insert_spread_payloads(
    client: &shoal::client::Shoal<TestDbClient>,
) -> Result<Vec<(String, String)>, TestError> {
    // name a partition and a payload of its own for each partition we spread over
    let written = (0..SPREAD_PARTITIONS)
        .map(|index| (format!("partition_{index}"), format!("payload_{index}")))
        .collect::<Vec<_>>();
    // write each payload into its partition
    for (partition_key, data) in &written {
        client
            .send_one(TestRecord::new(partition_key.as_str(), data.as_str()))
            .await?;
    }
    Ok(written)
}

/// Run a get over these partitions answered with payloads alone, and report them in order
///
/// # Arguments
///
/// * `client` - The client to send our get with
/// * `partition_keys` - The partitions to read, in the order to read them
/// * `limit` - The most rows to ask for, if this get should set a limit
async fn get_projected_payloads(
    client: &shoal::client::Shoal<TestDbClient>,
    partition_keys: Vec<String>,
    limit: Option<usize>,
) -> Result<Vec<String>, TestError> {
    // build a get of payloads alone over every one of these partitions, with a limit if we have one
    let mut get = TestRecordGet::new(partition_keys).projection::<TestRecordData>();
    if let Some(limit) = limit {
        get = get.limit(limit);
    }
    // send it and collect the payloads it answered with, in the order they came
    let mut stream = client.send(client.query().add(get)).await?;
    let mut found = Vec::new();
    while let Some(response) = stream.next().await? {
        // the row type is not what this get answers in
        assert!(response.access::<TestRecord>().is_err());
        if let Some(rows) = response.access::<TestRecordData>()? {
            for row in rows.iter() {
                found.push(row.data.to_string());
            }
        }
    }
    Ok(found)
}

/// A projection that names no partition key answers a get spread over shards in its order
///
/// The derive refused such a projection until
/// [Resolved #365](../../docs/src/appendix/resolved/projection-without-its-partition-key.md),
/// though nothing had asked a returned row for its partition since F27: a split get's answer
/// carries the partitions its rows came from. Its rows come back in the order the get named
/// their partitions in, and a limit keeps the ones named first.
#[tokio::test]
async fn a_projection_without_its_partition_key_answers_a_get() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server and build a client, which runs more than one shard
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // write a payload of its own into each of our partitions
    let written = insert_spread_payloads(&client).await?;
    // name the partitions backwards, so an answer in any other order shows
    let named = written.iter().rev().cloned().collect::<Vec<_>>();
    let keys = named.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
    let payloads = named
        .iter()
        .map(|(_, data)| data.clone())
        .collect::<Vec<_>>();
    // read every one back as its payload alone
    let found = get_projected_payloads(&client, keys.clone(), None).await?;
    assert_eq!(found, payloads);
    // a limit keeps the partitions this get named first
    let limited = get_projected_payloads(&client, keys, Some(3)).await?;
    assert_eq!(limited, payloads[..3].to_vec());
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// A projection that names no partition key reads an unsorted partition still in its archive
///
/// The archived scan builds a projection through `from_archived`, which reads only the fields
/// it names out of the archived row.
#[tokio::test]
async fn a_projection_without_its_partition_key_reads_an_archived_partition(
) -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // build a test row to insert
    let test_data = TestRecord::new("partition_key", "woot");
    // leave this row on disk with nothing resident in memory
    insert_then_evict_to_disk(&temp_dir, &test_data).await?;
    // start a shoal server and build a client
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // read it back as its payload alone, which has to find it on disk first
    let found = get_projected_payloads(&client, vec!["partition_key".to_owned()], None).await?;
    // the payload came out of the archive
    assert_eq!(found, vec!["woot".to_owned()]);
    // Shutdown server
    pool.exit()?;
    // wait for threads to fully clean up and the port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// A get whose partition cannot be read is answered instead of hanging forever
///
/// The unsorted twin of the sorted table's test of the same name. The two tables park and
/// release queries through different code, so a fix applied to one of them and not the other
/// would leave this half hanging - which is what this asserts about.
///
/// Skipped when the archives cannot be made unreadable, which is the case under root.
#[tokio::test]
async fn a_get_whose_partition_cannot_be_read_does_not_hang() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server whose intent log rotates every few writes, so our rows reach an
    // archive rather than sitting in a log that the next startup would replay into memory
    let (client, pool) =
        utils::start_with_conf::<TestDb>(utils::build_pressured_config(&temp_dir)).await?;
    // build a test partition to insert
    let test_data = TestRecord::new("partition_key", "woot");
    // send this query
    client.send_one(test_data.clone()).await?;
    // write enough rows after it to rotate the intent log and compact it into an archive
    for index in 0..64 {
        // build a row in its own partition so this fills the log rather than one partition
        let filler = TestRecord::new(format!("filler_{index}"), "x".repeat(256));
        client.send_one(filler).await?;
    }
    // shut this server down, which flushes and compacts our rows into an archive
    pool.exit()?;
    // wait for threads to fully clean up and port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    // start the server again, so nothing is resident and every get has to read from disk
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // take the permissions off our archives so the read of this partition fails
    let Some(hidden) = utils::UnreadableArchives::new(&temp_dir, "TestRecord") else {
        // we are running as root, so there is no failure to observe
        pool.exit()?;
        return Ok(());
    };
    // get the row we inserted, which cannot be read now
    let get = TestRecordGet::new(vec![test_data.partition_key.clone()]);
    // this has to come back, and what it comes back with matters less than that it does
    let answered = tokio::time::timeout(Duration::from_secs(20), client.send_one(get)).await;
    // an elapsed timeout is the failure this test exists to catch, and it catches a replay
    // that asks for the same failed read again just as well as it catches a hang
    assert!(
        answered.is_ok(),
        "a get whose partition could not be read never came back"
    );
    // this get could not read the only copy of the row, so it says so
    //
    // before the error channel this came back as `QueryDidNotSucceed { kind: Get }`, which is
    // also what an empty partition answers with - the client had no way to tell a row that is
    // not there from a row whose only copy could not be read
    assert!(matches!(
        answered.expect("timed out"),
        Err(shoal::client::Errors::Server {
            code: shoal::shared::protocol::error::ErrorCode::StorageRead,
            ..
        })
    ));
    // put the archives back
    drop(hidden);
    // a later get reads from disk again, since a failed read must not convince this table
    // that what it holds in memory is all there is
    let get = TestRecordGet::new(vec![test_data.partition_key.clone()]);
    let response = client.send_one(get).await?;
    // access our response
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    // deserialize our test record
    let record = TestRecord::deserialize(access).unwrap();
    // the row was readable all along, and is found once its archive can be opened again
    assert_eq!(test_data, record);
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// A get whose archive is not on disk is answered rather than ending its shard
///
/// The unsorted twin of the sorted table's test of the same name. `get_archive` is shared by
/// both tables, but the release path a failed read lands on is not - the two park and release
/// blocked queries through different code - so this is the half that would still hang if only
/// one of them reached `fail_partition`.
#[tokio::test]
async fn a_get_whose_archive_is_missing_does_not_end_its_shard() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // start a shoal server whose intent log rotates every few writes, so our rows reach an
    // archive rather than sitting in a log that the next startup would replay into memory
    let (client, pool) =
        utils::start_with_conf::<TestDb>(utils::build_pressured_config(&temp_dir)).await?;
    // build a test partition to insert
    let test_data = TestRecord::new("partition_key", "woot");
    // send this query
    client.send_one(test_data.clone()).await?;
    // write enough rows after it to rotate the intent log and compact it into an archive
    for index in 0..64 {
        // build a row in its own partition so this fills the log rather than one partition
        let filler = TestRecord::new(format!("filler_{index}"), "x".repeat(256));
        client.send_one(filler).await?;
    }
    // shut this server down, which flushes and compacts our rows into an archive
    pool.exit()?;
    // wait for threads to fully clean up and port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    // start the server again, so nothing is resident and every get has to read from disk
    let (client, pool) = utils::start::<TestDb>(&temp_dir).await?;
    // take our archives off disk while the map still points at them, which is what a read
    // holding an entry from before a compaction re-pointed it sees
    let missing = utils::MissingArchives::new(&temp_dir, "TestRecord");
    // get the row we inserted, whose archive is no longer there
    let get = TestRecordGet::new(vec![test_data.partition_key.clone()]);
    // this has to come back, and what it comes back with matters less than that it does
    let answered = tokio::time::timeout(Duration::from_secs(20), client.send_one(get)).await;
    // an elapsed timeout is the failure this test exists to catch - the shard is gone
    assert!(
        answered.is_ok(),
        "a get whose archive was missing never came back"
    );
    // this get could not read the only copy of the row, so it says so
    //
    // an archive that is not on disk is a different class from one that could not be opened,
    // and the two arrive as different codes rather than as one indistinguishable empty answer
    assert!(matches!(
        answered.expect("timed out"),
        Err(shoal::client::Errors::Server {
            code: shoal::shared::protocol::error::ErrorCode::ArchiveMissing,
            ..
        })
    ));
    // the read must not have made the archive it could not find
    assert!(
        missing.recreated().is_empty(),
        "a missing archive was created empty rather than reported: {:?}",
        missing.recreated()
    );
    // put the archives back
    drop(missing);
    // a later get reads from disk again, since a failed read must not convince this table
    // that what it holds in memory is all there is
    let get = TestRecordGet::new(vec![test_data.partition_key.clone()]);
    let response = client.send_one(get).await?;
    // access our response
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    // deserialize our test record
    let record = TestRecord::deserialize(access).unwrap();
    // the row was there all along, and is found once its archive is back where it belongs
    assert_eq!(test_data, record);
    // Shutdown server
    pool.exit()?;
    Ok(())
}

/// A compaction that meets an unreadable archive is tried again, and the compactor lives
///
/// The compactor's loop ended on its first failed job and nothing restarted it, so a rotation
/// while a table's archives could not be read left every later log uncompacted and the shard's
/// exit carrying the error ([Resolved #91](../../docs/src/appendix/resolved/compaction-retry.md)).
/// That is what the two tests above were failing on about one run in four: not a get answered
/// by a failed load, as [item 107](../../docs/src/appendix/resolved/compaction-retry.md) read it,
/// but the compactor dying on the same fault and `exit` reporting it. This makes the fault meet
/// a compaction on purpose: a partition already archived is written to again while the archives
/// are unreadable, the log rotates, the job fails before writing and is tried again until the
/// permissions come back, after which the rotated log is gone, both rows are read, and the exit
/// is clean.
///
/// The second write is an update of a partition read back first, so its apply reads nothing
/// and its merge has to load the archived copy: since
/// [O150](../../docs/src/appendix/optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole)
/// a merge whose first intent for a partition is a plain insert does not read it, and an
/// insert here would meet the fault only at the archive the job creates.
///
/// Skipped when the archives cannot be made unreadable, which is the case under root.
#[tokio::test]
async fn a_compaction_that_meets_an_unreadable_archive_is_tried_again() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // a server whose intent log rotates every few writes
    let (client, pool) =
        utils::start_with_conf::<TestDb>(utils::build_pressured_config(&temp_dir)).await?;
    // a row, and enough after it to rotate the log and archive its partition
    let first = TestRecord::new("partition_key", "first");
    client.send_one(first.clone()).await?;
    for index in 0..64 {
        let filler = TestRecord::new(format!("filler_{index}"), "x".repeat(256));
        client.send_one(filler).await?;
    }
    // shut down, which compacts every log into the archives, and start again
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) =
        utils::start_with_conf::<TestDb>(utils::build_pressured_config(&temp_dir)).await?;
    // read the archived partition back, so it is resident and an update of it reads nothing
    let get = TestRecordGet::new(vec![first.partition_key.clone()]);
    let response = client.send_one(get).await?;
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    assert_eq!(TestRecord::deserialize(access).unwrap(), first);
    // take the permissions off the archives, so a compaction that loads this partition fails
    let Some(hidden) = utils::UnreadableArchives::new(&temp_dir, "TestRecord") else {
        pool.exit()?;
        return Ok(());
    };
    // update the archived partition and rotate the log behind it: the compaction of that log
    // has to load the partition from the archive it cannot open, since an update's fold needs it
    client
        .send_one(TestRecordUpdate {
            partition_key: first.partition_key.clone(),
            data: Some("second".into()),
        })
        .await?;
    let second = TestRecord::new("partition_key", "second");
    for index in 0..64 {
        let filler = TestRecord::new(format!("later_{index}"), "x".repeat(256));
        client.send_one(filler).await?;
    }
    // give the job time to fail and be scheduled again, more than once
    tokio::time::sleep(Duration::from_secs(1)).await;
    // put the archives back
    drop(hidden);
    // the retried compaction removes every rotated log, once it can read the archives
    let intents = temp_dir.path().join("TestRecord").join("intents");
    let rotated = |dir: &std::path::Path| -> usize {
        std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|entry| entry.file_name().to_string_lossy().contains("-inactive-"))
                    .count()
            })
            .unwrap_or(0)
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while rotated(&intents) > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the rotated logs were never compacted once the archives were readable again: {} left",
            rotated(&intents)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // and the row reads as the retry merged it: the update folded over the archived row,
    // through a load of the archive that failed the first time. The sorted twin of this test
    // is where two rows meet in one partition
    let get = TestRecordGet::new(vec![first.partition_key.clone()]);
    let response = client.send_one(get).await?;
    let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
    let record = TestRecord::deserialize(access).unwrap();
    assert_eq!(record, second);
    // the compactor lived through it, so the exit has nothing to report
    pool.exit()?;
    Ok(())
}

/// Every archive file under a server's storage directory, by path
///
/// # Arguments
///
/// * `root` - The server's storage directory
fn archive_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    // a stack of directories still to read, and the archives found so far
    let mut dirs = vec![root.to_path_buf()];
    let mut found = Vec::new();
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if dir.file_name().is_some_and(|name| name == "archives") {
                found.push(path);
            }
        }
    }
    found
}

/// Write a run of rows through one query bundle per hundred
///
/// # Arguments
///
/// * `client` - The client to write through
/// * `keys` - The rows' partition keys
/// * `data` - What every row holds
async fn write_rows(
    client: &shoal::client::Shoal<TestDbClient>,
    keys: &[String],
    data: &str,
) -> Result<(), TestError> {
    for chunk in keys.chunks(100) {
        // one bundle of a hundred inserts, each answered before the next bundle is sent
        let mut query = client.query();
        for key in chunk {
            query = query.add(TestRecord::new(key.clone(), data.to_string()));
        }
        let mut stream = client.send(query).await?;
        while stream.next().await?.is_some() {}
    }
    Ok(())
}

/// An archive pass that stops at its budget inside an archive loses nothing, and finishes (O74)
///
/// A pass repoints the archive index only when it ends, so one copying a large archive held a
/// snapshot cut for minutes on the lab; it now stops after its budget of copied bytes, inside an
/// archive if it has to, repoints what it copied, and is queued again
/// ([O74](../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)).
/// Twelve megabytes of rows land in archives of about ten; seven in ten are then rewritten, which
/// leaves the largest under half live, and a pass with a 64 KiB budget
/// and no interval copies the rest out of it a piece at a time. Every row reads back as last
/// written, across restarts, and the archive is gone once the passes are through with it.
#[tokio::test]
async fn an_archive_pass_stopped_inside_an_archive_loses_nothing() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // one shard, a budget far under any archive, and no wait between passes
    let conf = || {
        let mut conf = utils::build_single_shard_config(&temp_dir);
        let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
        *throughput = throughput
            .clone()
            .archive_pass_bytes(64 << 10)
            .archive_pass_interval(Duration::ZERO);
        conf
    };
    let keys: Vec<String> = (0..12_000).map(|index| format!("pass-{index:05}")).collect();
    let original = "o".repeat(1000);
    let rewritten = "r".repeat(1000);
    // the rows, then two restarts that compact them into archives and rotate the active one
    let (client, pool) = utils::start_with_conf::<TestDb>(conf()).await?;
    write_rows(&client, &keys, &original).await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    for _ in 0..2 {
        let (_client, pool) = utils::start_with_conf::<TestDb>(conf()).await?;
        tokio::time::sleep(Duration::from_secs(2)).await;
        pool.exit()?;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let loaded = archive_files(temp_dir.path());
    let largest = loaded
        .iter()
        .max_by_key(|path| std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0))
        .cloned()
        .expect("the rows reached no archive");
    let largest_bytes = std::fs::metadata(&largest).map(|meta| meta.len()).unwrap_or(0);
    // many times the budget, so emptying it takes many passes that stop inside it
    assert!(largest_bytes > 4 << 20, "the rows' archive holds only {largest_bytes} bytes");
    // seven in ten rewritten, which leaves that archive under half live
    let rewritten_keys: Vec<String> = keys
        .iter()
        .enumerate()
        .filter(|(index, _)| index % 10 < 7)
        .map(|(_, key)| key.clone())
        .collect();
    let (client, pool) = utils::start_with_conf::<TestDb>(conf()).await?;
    write_rows(&client, &rewritten_keys, &rewritten).await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // restarts until the passes have copied the rest out of it and deleted it
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    while largest.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "the archive under half live was never emptied: {:?}",
            archive_files(temp_dir.path())
        );
        let (_client, pool) = utils::start_with_conf::<TestDb>(conf()).await?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        pool.exit()?;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    // every row reads back as last written, from the archives the passes left
    let (client, pool) = utils::start_with_conf::<TestDb>(conf()).await?;
    for (index, key) in keys.iter().enumerate() {
        let response = client.send_one(TestRecordGet::new(vec![key.clone()])).await?;
        let row = TestRecord::deserialize(
            response
                .access::<TestRecord>()?
                .and_then(|rows| rows.first())
                .unwrap_or_else(|| panic!("row {key} is gone")),
        )
        .unwrap();
        let expected = if index % 10 < 7 { &rewritten } else { &original };
        assert_eq!(&row.data, expected, "row {key}");
    }
    pool.exit()?;
    Ok(())
}

/// The number of rows the replayed-log test writes before its child is killed
const REPLAYED_ROWS: usize = 64;

/// The child half of [`a_replayed_inactive_log_survives_the_next_restart`]
///
/// Starts a server on its parent's dir, inserts rows, waits for every acknowledgement, announces
/// itself and hangs, so its parent kills it with every row in its intent logs and none compacted.
/// Ignored by default since it never returns on its own.
#[tokio::test]
#[ignore]
async fn a_replayed_inactive_log_child() -> Result<(), TestError> {
    // get the dir our parent picked for us
    let dir = std::env::var(utils::CRASH_DIR_VAR).expect("crash test dir not set");
    let conf = utils::build_crash_config(std::path::Path::new(&dir), 0);
    let (client, _pool) = utils::start_with_conf::<TestDb>(conf).await?;
    // every row acknowledged, so it is in an intent log on disk
    for index in 0..REPLAYED_ROWS {
        client
            .send_one(TestRecord::new(format!("replayed_{index}"), "survives two starts".to_owned()))
            .await?;
    }
    // tell our parent so it can kill us before anything is compacted
    println!("{}", utils::CRASH_READY_LINE);
    use std::io::Write;
    std::io::stdout().flush().unwrap();
    std::future::pending::<()>().await;
    unreachable!()
}

/// An intent log a crash left rotated and uncompacted is still durable after the next start
///
/// A start replays every inactive log a crash left behind, a rotation whose compaction never ran, into
/// memory before the log it opens ([item 435](../../docs/src/appendix/known-issues.md)). The rows it
/// replays reach no archive and no log but that inactive one, so the start must not remove it before
/// they are compacted: a second start, clean or not, would find them in neither. The child is killed
/// with every row in its active log, which this renames to an inactive one, the disk a crash between a
/// rotation and its compaction leaves; then a server starts and exits cleanly, and a second must still
/// read every row.
#[tokio::test]
async fn a_replayed_inactive_log_survives_the_next_restart() -> Result<(), TestError> {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    // a child that acknowledges every row and is killed before any is compacted
    let temp_dir = utils::test_dir();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "a_replayed_inactive_log_child", "--ignored", "--nocapture"])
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
    assert!(ready, "the child never acknowledged its rows");
    // every shard's active log becomes the inactive log of a rotation whose compaction never ran
    let intents = temp_dir.path().join("TestRecord").join("intents");
    let mut renamed = 0;
    for entry in std::fs::read_dir(&intents).expect("the table's intent logs").flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(shard) = name.strip_suffix("-active") {
            std::fs::rename(entry.path(), intents.join(format!("{shard}-inactive-5"))).unwrap();
            renamed += 1;
        }
    }
    assert!(renamed > 0, "the child left no active log to rename");
    // a server replays them and exits cleanly, every row read back first
    let read_back = |client: shoal::client::Shoal<TestDbClient>| async move {
        let mut found = 0;
        for index in 0..REPLAYED_ROWS {
            // a get of a row that is not there does not succeed
            match client
                .send_one(TestRecordGet::new(vec![format!("replayed_{index}")]))
                .await
            {
                Ok(response) => {
                    if response.access::<TestRecord>()?.is_some_and(|rows| !rows.is_empty()) {
                        found += 1;
                    }
                }
                Err(shoal::client::Errors::QueryDidNotSucceed { .. }) => (),
                Err(error) => return Err(error.into()),
            }
        }
        Ok::<usize, TestError>(found)
    };
    let conf = || utils::build_crash_config(temp_dir.path(), 0);
    let (client, pool) = utils::start_with_conf::<TestDb>(conf()).await?;
    assert_eq!(read_back(client).await?, REPLAYED_ROWS, "the first start lost rows");
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // and a second start still reads every one of them
    let (client, pool) = utils::start_with_conf::<TestDb>(conf()).await?;
    let found = read_back(client).await?;
    pool.exit()?;
    assert_eq!(found, REPLAYED_ROWS, "rows replayed from an inactive log were lost at the next start");
    Ok(())
}
