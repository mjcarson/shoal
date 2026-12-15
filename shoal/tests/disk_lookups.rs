//! Integration tests for how often a sorted table asks storage about a partition
//!
//! A sorted partition carries a `check_disk` flag saying it might still have rows in an archive
//! nobody has read yet. A get of such a partition asks the storage engine to load it, and if the
//! answer is that there is nothing on disk the get answers out of memory. That answer was thrown
//! away rather than recorded ([Resolved #80](../../docs/src/appendix/resolved/never-flushed-partitions.md)),
//! so a partition that had only ever been written to asked again on every single get.
//!
//! Nothing about the rows that came back said so - both paths answer identically - which is why
//! this is counted rather than asserted about an answer. The count is taken from the tracing span
//! `PersistentTable::block_on_load` opens, one per lookup, so the test measures the lookups the
//! shipping code actually makes rather than a probe added for it.
//!
//! Since O210 a partition written where nothing of its key is on disk starts whole and asks nothing, so the test of
//! Resolved #80 arms `faults::sorted_partitions_over_disk` to start its partitions as every one started before.
//!
//! **This binary's tests run one at a time.** The counter, the subscriber that feeds it and the fault are process
//! wide, and a test running beside another would add its own lookups to the same number.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::server::faults;
use shoal::shared::identity::TableId;
use shoal::storage::FileSystem;
use shoal::tables::{EphemeralSortedTable, PersistentSortedTable};
use shoal_derive::{db, ShoalSortedTable};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, Once, PoisonError};
use tracing::span::Attributes;
use tracing::Id;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::util::SubscriberInitExt;

mod utils;

use utils::TestError;

/// How many times a table has asked its storage engine to load a partition
static DISK_LOOKUPS: AtomicUsize = AtomicUsize::new(0);

/// A tracing layer that counts the lookups a sorted table makes
///
/// `PersistentTable::block_on_load` is the only place either sorted table asks storage whether a
/// partition is on disk, and it is instrumented, so its span is the lookup.
struct CountDiskLookups;

impl<S: tracing::Subscriber> Layer<S> for CountDiskLookups {
    /// Count this span if it is a partition lookup
    ///
    /// # Arguments
    ///
    /// * `attrs` - The attributes of the span being opened
    /// * `_id` - The id assigned to the span
    /// * `_ctx` - The context of the subscriber this layer is part of
    fn on_new_span(&self, attrs: &Attributes<'_>, _id: &Id, _ctx: Context<'_, S>) {
        // only the lookup span counts
        if attrs.metadata().name() == "PersistentTable::block_on_load" {
            // one more question asked of storage
            DISK_LOOKUPS.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// A sorted row in a table that has a storage engine behind it
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TestDb")]
pub struct StoredRecord {
    /// The partition key - groups related records
    #[shoal(partition)]
    pub partition_key: String,
    /// The sort key - orders records within a partition
    #[shoal(sort)]
    pub sort_key: String,
    /// Some data payload
    #[shoal(update)]
    pub data: String,
}

/// A sorted row in a table that has no storage engine at all
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TestDb")]
pub struct MemoryRecord {
    /// The partition key - groups related records
    #[shoal(partition)]
    pub partition_key: String,
    /// The sort key - orders records within a partition
    #[shoal(sort)]
    pub sort_key: String,
    /// Some data payload
    #[shoal(update)]
    pub data: String,
}

/// A schema with one sorted table of each storage kind
#[db]
pub struct TestDb {
    /// The sorted table that keeps its rows on disk
    pub stored: PersistentSortedTable<StoredRecord, FileSystem>,
    /// The sorted table that never writes anything, so nothing is ever on disk
    pub memory: EphemeralSortedTable<MemoryRecord>,
}

/// The tests of this binary, one at a time: the counter, its subscriber and the fault they arm are process wide
static TURN: Mutex<()> = Mutex::new(());

/// Count every partition lookup this process makes, from the first test that asks on
fn count_lookups() {
    // a subscriber is set once a process
    static INIT: Once = Once::new();
    INIT.call_once(|| tracing_subscriber::registry().with(CountDiskLookups).init());
}

/// Write four rows into one new partition of each table, read both back three times, and say how many times the
/// writes and the gets asked storage about a partition
///
/// # Arguments
///
/// * `over_disk` - Whether the partitions start as new rows over an archive not yet read, as every one did before
///   O210, rather than whole where the archive map rules their key out
async fn lookups_of_new_partitions(over_disk: bool) -> Result<usize, TestError> {
    // count every lookup, from here on
    count_lookups();
    // each table's new partitions start over the disk, or whole where nothing of them is on disk
    for table in ["StoredRecord", "MemoryRecord"] {
        faults::sorted_partitions_over_disk(TableId::of(table).0, over_disk);
    }
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // run a single shard so both partitions land on the same one
    let conf = utils::build_single_shard_config(&temp_dir);
    // start a shoal server and build a client
    let (client, pool) = utils::start_with_conf::<TestDb>(conf).await?;
    // the lookups made before this test's writes
    let before = DISK_LOOKUPS.load(Ordering::SeqCst);
    // write several rows into one partition of each table, so neither answer is empty
    for sort_key in ["a", "b", "c", "d"] {
        // the table with a storage engine behind it
        client
            .send_one(StoredRecord {
                partition_key: "partition_key".to_owned(),
                sort_key: sort_key.to_owned(),
                data: "woot".to_owned(),
            })
            .await?;
        // and the one without
        client
            .send_one(MemoryRecord {
                partition_key: "partition_key".to_owned(),
                sort_key: sort_key.to_owned(),
                data: "woot".to_owned(),
            })
            .await?;
    }
    // read both partitions back three times over
    for _ in 0..3 {
        // the rows the persistent table is holding
        let stored = client
            .send_one(StoredRecordGet::new(vec!["partition_key".to_owned()]))
            .await?;
        assert_eq!(
            stored.access::<StoredRecord>()?.unwrap().len(),
            4,
            "the persistent table did not answer with the rows it was given"
        );
        // and the rows the ephemeral one is holding
        let memory = client
            .send_one(MemoryRecordGet::new(vec!["partition_key".to_owned()]))
            .await?;
        assert_eq!(
            memory.access::<MemoryRecord>()?.unwrap().len(),
            4,
            "the ephemeral table did not answer with the rows it was given"
        );
    }
    // the lookups the writes and gets made
    let lookups = DISK_LOOKUPS.load(Ordering::SeqCst) - before;
    // put the tables' new partitions back as they start
    for table in ["StoredRecord", "MemoryRecord"] {
        faults::sorted_partitions_over_disk(TableId::of(table).0, false);
    }
    // Shutdown server
    pool.exit()?;
    Ok(lookups)
}

/// A partition that was only ever written to is asked about once, not on every get
///
/// Both tables here are read three times over a partition that has never been flushed, each started as new rows
/// over an archive not yet read, as every partition was before O210. Each should ask storage exactly once: the first
/// get does not know whether an archive exists, and every get after it does.
#[tokio::test]
async fn a_partition_that_was_never_on_disk_is_looked_up_once() -> Result<(), TestError> {
    // one test of this binary at a time
    let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
    // six gets over two partitions that assume disk asked storage twice - once per partition
    assert_eq!(
        lookups_of_new_partitions(true).await?,
        2,
        "a partition that storage said was not on disk was asked about again"
    );
    Ok(())
}

/// A partition written where nothing of its key is on disk is whole from its first row, so no write or get of it
/// asks storage at all
/// ([O210](../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive))
///
/// The persistent table's archive map rules the key out when the first row is written, and the ephemeral table has
/// no archive at all, so both partitions start whole.
#[tokio::test]
async fn a_partition_written_fresh_is_never_looked_up() -> Result<(), TestError> {
    // one test of this binary at a time
    let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
    // six gets over two partitions started whole asked storage nothing
    assert_eq!(
        lookups_of_new_partitions(false).await?,
        0,
        "a partition that started whole asked storage about itself"
    );
    Ok(())
}
