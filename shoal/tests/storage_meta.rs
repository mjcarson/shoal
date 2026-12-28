//! Integration tests for the identity of a Shoal storage directory
//!
//! A partition is owned by the shard its tablet is assigned to, and that assignment comes
//! from the shard count. ~~These tests hold the server to refusing a directory reopened under a
//! different count rather than starting and quietly finding nothing.~~ Since
//! [F47](../../docs/src/features/local-rehome.md) a changed count is a rehome: the files a
//! vanished executor left are moved onto the live ones before a shard starts, and these tests
//! hold the server to finding every row afterwards, at every count it is moved between.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalUnsortedTable};
use std::time::Duration;
use tempfile::TempDir;

mod utils;

use utils::TestError;

/// A simple unsorted table for testing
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

/// The test database schema
#[db]
pub struct TestDb {
    /// The unsorted test table
    pub test_record: PersistentUnsortedTable<TestRecord, FileSystem>,
}

/// The same schema, with a field added to its table's row
///
/// The table keeps its name, so its `TableId` and its files are the same, and its own fingerprint
/// moves: the build a standalone directory written by [`TestDb`] has to refuse
/// ([item 503](../../docs/src/appendix/resolved/standalone-table-fingerprints.md)). A module of its
/// own, since `#[db]` mints a projection enum named after each of its rows.
mod changed {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::storage::FileSystem;
    use shoal::tables::PersistentUnsortedTable;
    use shoal_derive::{db, ShoalUnsortedTable};

    /// The test row, with a field the base one does not have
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
        /// A field the base row does not have at all
        #[shoal(filter)]
        pub extra: u64,
    }

    /// A schema whose table's row gained a field
    #[db]
    pub struct TestDb {
        /// The unsorted test table, under its old name
        pub test_record: PersistentUnsortedTable<TestRecord, FileSystem>,
    }
}

/// The same schema, with a second persistent table appended
///
/// The first table is declared identically down to its name, so it fingerprints as the base one
/// does, and the second is one a directory written by [`TestDb`] has never served.
mod appended {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::storage::FileSystem;
    use shoal::tables::PersistentUnsortedTable;
    use shoal_derive::{db, ShoalUnsortedTable};

    /// The test row, declared as the base one is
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

    /// The row of a table the base schema does not have
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "TestDb")]
    pub struct AppendedRecord {
        /// The partition key - groups related records
        #[shoal(partition)]
        pub partition_key: String,
        /// Some data payload
        #[shoal(update)]
        pub data: String,
    }

    /// A schema that only appends a table to the base one
    #[db]
    pub struct TestDb {
        /// The unsorted test table, unchanged
        pub test_record: PersistentUnsortedTable<TestRecord, FileSystem>,
        /// A table the base schema does not have
        pub appended_record: PersistentUnsortedTable<AppendedRecord, FileSystem>,
    }
}

/// How many rows the rehome tests write, enough to land on every tablet's executor
const ROWS: usize = 400;

/// The partition key of a row
///
/// # Arguments
///
/// * `at` - The row
fn key(at: usize) -> String {
    format!("partition-{at}")
}

/// Start a server on this dir with a set shard count, then shut it back down
///
/// # Arguments
///
/// * `temp_dir` - The storage dir this servers data lives in
/// * `cores` - The number of cores to run this server with
async fn cycle_server(temp_dir: &TempDir, cores: usize) -> Result<(), TestError> {
    // build a config pinned to this dir
    let mut conf = utils::build_config(temp_dir);
    // run it with the shard count we were asked for
    conf.resources.cores = Some(cores);
    // start a shoal server on our existing data
    let (_client, pool) = utils::start_with_conf::<TestDb>(conf).await?;
    // shut it right back down
    pool.exit()?;
    // wait for threads to fully clean up and the port to be released
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// Start a server on this dir with a set core count, read every row back, and shut it down
///
/// Returns the report of the rehome the start ran, if it ran one.
///
/// # Arguments
///
/// * `temp_dir` - The storage dir this servers data lives in
/// * `cores` - The number of cores to run this server with
/// * `write` - Whether to write the rows first, on the first start
async fn cycle_and_read(
    temp_dir: &TempDir,
    cores: usize,
    write: bool,
) -> Result<Option<shoal::server::RehomeReport>, TestError> {
    // build a config pinned to this dir at this count
    let mut conf = utils::build_config(temp_dir);
    conf.resources.cores = Some(cores);
    let (client, pool) = utils::start_with_conf::<TestDb>(conf).await?;
    // the rows, once
    if write {
        for at in 0..ROWS {
            client
                .send_one(TestRecord {
                    partition_key: key(at),
                    data: format!("data-{at}"),
                })
                .await?;
        }
    }
    // every row reads back, whatever count it was written under
    for at in 0..ROWS {
        let found = client.send_one(TestRecordGet::new(vec![key(at)])).await?;
        let rows = found.access::<TestRecord>()?;
        let rows = rows.unwrap_or_else(|| panic!("row {at} did not read back at {cores} cores"));
        assert_eq!(
            rows.len(),
            1,
            "row {at} read back {} rows at {cores} cores",
            rows.len()
        );
        assert_eq!(
            rows[0].data,
            format!("data-{at}"),
            "row {at} read back wrong at {cores} cores"
        );
    }
    // what the start did to the files, and the hosting it runs under
    let report = pool.rehome().cloned();
    assert_eq!(pool.hosting().physical, cores);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(report)
}

/// A storage dir reopened by the shard count that wrote it has to start
#[tokio::test(flavor = "multi_thread")]
async fn the_same_shard_count_restarts() -> Result<(), TestError> {
    // get a new temp dir for this test
    let temp_dir = utils::test_dir();
    // claim it with some number of shards
    cycle_server(&temp_dir, 2).await?;
    // reopening it with that same count is the ordinary restart
    cycle_server(&temp_dir, 2).await?;
    Ok(())
}

/// A storage dir reopened by a different core count is rehomed, and every row reads back
///
/// ~~A storage dir reopened by a different shard count has to be refused.~~ Written at two
/// cores, the directory is reopened at three - a growth, where two live donors deal tablets to
/// a new executor - and then at one, where two executors vanish and everything they held lands
/// on the survivor. Every row reads back at every count, the start that moved files says so
/// in its report, and one that did not says nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_changed_core_count_rehomes_and_reads_back() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // written and read at two cores, which is no rehome at all
    let report = cycle_and_read(&temp_dir, 2, true).await?;
    assert!(
        report.is_none(),
        "a fresh directory ran a rehome: {report:?}"
    );
    // grown to three: two donors deal a third of their tablets to the new executor
    let report = cycle_and_read(&temp_dir, 3, false)
        .await?
        .expect("a growth ran no rehome");
    assert_eq!((report.from, report.to), (2, 3));
    assert!(
        report.tablets_moved > 0,
        "a growth moved no tablets: {report:?}"
    );
    assert!(report.records > 0, "a growth copied no records: {report:?}");
    assert_eq!(report.steps_redone, 0);
    // the same count again is the ordinary restart
    let report = cycle_and_read(&temp_dir, 3, false).await?;
    assert!(
        report.is_none(),
        "a settled directory ran a rehome: {report:?}"
    );
    // shrunk to one: two executors vanish and the survivor holds every row
    let report = cycle_and_read(&temp_dir, 1, false)
        .await?
        .expect("a shrink ran no rehome");
    assert_eq!((report.from, report.to), (3, 1));
    assert!(report.tablets_moved > 0);
    assert!(report.records > 0, "a shrink copied no records: {report:?}");
    // and only the survivor's files remain
    let conf = utils::build_config(&temp_dir);
    assert_eq!(
        shoal::server::rehome::executors_with_files(&conf, &["TestRecord"], 4),
        vec![0],
        "a vanished executor's files were not reclaimed"
    );
    Ok(())
}

/// A table under its own storage root is marked and guarded like the default root
///
/// Before [Resolved #43](../../docs/src/appendix/resolved/marker-every-root.md) the marker
/// guarded the default latency root alone: a table pointed at a root of its own through
/// `storage.tables` carried no marker, so that root could be handed to another server and
/// nothing would say so. Every distinct root now takes a mirror of the marker at the claim,
/// and a root written by another node is refused before a shard opens it.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_under_its_own_root_is_marked_and_guarded() -> Result<(), TestError> {
    use shoal::server::conf::TableSettings;
    use shoal::server::StorageMeta;
    use shoal::storage::fs::conf::{
        FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
    };
    // two roots: the default, and one the table is pointed at
    let temp_dir = utils::test_dir();
    let table_root = utils::test_dir();
    let own_root = || {
        TableSettings::FS(
            FileSystemTableConf::default()
                .latency_sensitive(FileSystemLatencyWriterConf::default().path(table_root.path()))
                .throughput_sensitive(
                    FileSystemThroughputWriterConf::default().path(table_root.path()),
                ),
        )
    };
    // a server with the table under its own root, written to and shut down
    let mut conf = utils::build_config(&temp_dir);
    conf.storage = conf.storage.table("TestRecord", own_root());
    let (client, pool) = utils::start_with_conf::<TestDb>(conf).await?;
    client
        .send_one(TestRecord {
            partition_key: key(0),
            data: "data-0".to_string(),
        })
        .await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // both roots carry the marker, and they name one node
    let primary = StorageMeta::read(temp_dir.path())?.expect("the default root has no marker");
    let mirror = StorageMeta::read(table_root.path())?.expect("the table's root has no marker");
    assert_eq!(
        mirror.node, primary.node,
        "the table's root names another node"
    );
    assert_eq!(mirror.shards, primary.shards);
    // a restart is the same node on both roots, and the row is there
    let mut conf = utils::build_config(&temp_dir);
    conf.storage = conf.storage.table("TestRecord", own_root());
    let (client, pool) = utils::start_with_conf::<TestDb>(conf).await?;
    let found = client.send_one(TestRecordGet::new(vec![key(0)])).await?;
    assert_eq!(
        found.access::<TestRecord>()?.map(|rows| rows.len()),
        Some(1),
        "the row under the table's own root did not read back"
    );
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let reopened = StorageMeta::read(table_root.path())?.expect("the mirror is gone");
    assert_eq!(reopened.node, primary.node);
    // a root another server claimed is refused as this table's, before anything is served
    let other_server = utils::test_dir();
    let (_client, pool) =
        utils::start_with_conf::<TestDb>(utils::build_config(&other_server)).await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let theirs = StorageMeta::read(other_server.path())?.expect("the other server has no marker");
    assert_ne!(theirs.node, primary.node);
    let borrowed = TableSettings::FS(
        FileSystemTableConf::default()
            .latency_sensitive(FileSystemLatencyWriterConf::default().path(other_server.path()))
            .throughput_sensitive(
                FileSystemThroughputWriterConf::default().path(other_server.path()),
            ),
    );
    let mut conf = utils::build_config(&temp_dir);
    conf.storage = conf.storage.table("TestRecord", borrowed);
    let refused = shoal::ShoalPool::<TestDb>::start(conf);
    match refused {
        Err(error) => {
            let text = format!("{error}");
            assert!(
                text.contains("written by another server"),
                "the borrowed root was refused for another reason: {text}"
            );
        }
        Ok(pool) => {
            pool.exit()?;
            panic!("a root another server claimed was taken as this table's");
        }
    }
    Ok(())
}

/// Point a table at a root of its own, both its latency and its throughput paths
///
/// # Arguments
///
/// * `root` - The root the table is pointed at
fn table_root_settings(root: &std::path::Path) -> shoal::server::conf::TableSettings {
    use shoal::server::conf::TableSettings;
    use shoal::storage::fs::conf::{
        FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
    };
    TableSettings::FS(
        FileSystemTableConf::default()
            .latency_sensitive(FileSystemLatencyWriterConf::default().path(root))
            .throughput_sensitive(FileSystemThroughputWriterConf::default().path(root)),
    )
}

/// Start a server and expect it to be refused, returning what it was refused with
///
/// # Arguments
///
/// * `conf` - The configuration the server is started with
/// * `what` - What the start is, for the panic when it is not refused
fn expect_refused(conf: shoal::server::Conf, what: &str) -> String {
    match shoal::ShoalPool::<TestDb>::start(conf) {
        Err(error) => format!("{error}"),
        Ok(pool) => {
            pool.exit().expect("the pool exits");
            panic!("{what} was started instead of refused");
        }
    }
}

/// Write one row through a server on this configuration, and shut it down
///
/// # Arguments
///
/// * `conf` - The configuration the server is started with
async fn write_one_row(conf: shoal::server::Conf) -> Result<(), TestError> {
    // a server, one row, and a clean exit
    let (client, pool) = utils::start_with_conf::<TestDb>(conf).await?;
    client
        .send_one(TestRecord {
            partition_key: key(0),
            data: "data-0".to_string(),
        })
        .await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// A directory that holds a node's files and no marker is refused, never claimed afresh
///
/// [Item 46](../../docs/src/appendix/resolved/unmarked-directory-refused.md): a missing
/// `shoal-meta.json` was taken to mean a directory nothing had written to, so a directory
/// whose marker was lost - or one written before the marker existed - was claimed under a new
/// node identity and served as though it were empty. A directory holding anything but what a
/// start writes for itself is somebody's data, and the start refuses it by name without
/// writing a marker into it.
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_with_data_and_no_marker_is_refused() -> Result<(), TestError> {
    use shoal::server::StorageMeta;
    let temp_dir = utils::test_dir();
    // a node's files, written and shut down
    write_one_row(utils::build_config(&temp_dir)).await?;
    // the marker alone is lost
    std::fs::remove_file(temp_dir.path().join("shoal-meta.json"))?;
    // the next start refuses the directory, naming it
    let text = expect_refused(
        utils::build_config(&temp_dir),
        "a directory holding data and no marker",
    );
    assert!(
        text.contains("no storage marker") && text.contains(&temp_dir.path().display().to_string()),
        "the unmarked directory was refused for another reason: {text}"
    );
    // and nothing was written into it
    assert_eq!(
        StorageMeta::read(temp_dir.path())?,
        None,
        "the refused directory was given a marker"
    );
    Ok(())
}

/// A table root an established node has written to, found empty, is refused by name
///
/// The replaced disk: the node's marker says the root holds a table's files, and the directory
/// at that path is empty, so the start refuses it rather than serving the table with none of
/// its rows. A root the node has never written to is a new one and is claimed; this one was
/// mirrored at the node's first start, which is what tells the two apart.
#[tokio::test(flavor = "multi_thread")]
async fn a_wiped_table_root_is_refused_once_the_node_is_established() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let table_root = utils::test_dir();
    // a node with the table under its own root, written to
    let configure = || {
        let mut conf = utils::build_config(&temp_dir);
        conf.storage = conf
            .storage
            .clone()
            .table("TestRecord", table_root_settings(table_root.path()));
        conf
    };
    write_one_row(configure()).await?;
    // the table's root is wiped, as a disk replaced by an empty one at the same path would be
    for entry in std::fs::read_dir(table_root.path())? {
        let path = entry?.path();
        if path.is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    // the next start refuses that root, naming it
    let text = expect_refused(configure(), "a node whose table root was wiped");
    assert!(
        text.contains("is empty") && text.contains(&table_root.path().display().to_string()),
        "the wiped root was refused for another reason: {text}"
    );
    Ok(())
}

/// A claim refused at another root writes nothing at the primary
///
/// The primary root's marker used to be written before the other roots were looked at, so a
/// start refused because a table's root belongs to another server had already minted an
/// identity into the primary and left it there. Every root is judged before any is written.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_root_leaves_the_primary_unmarked() -> Result<(), TestError> {
    use shoal::server::StorageMeta;
    // another server's directory
    let other_server = utils::test_dir();
    let (_client, pool) =
        utils::start_with_conf::<TestDb>(utils::build_config(&other_server)).await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // a fresh node whose table is pointed at it
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.storage = conf
        .storage
        .table("TestRecord", table_root_settings(other_server.path()));
    let text = expect_refused(conf, "a node with a table on another server's root");
    assert!(
        text.contains("written by another server"),
        "the borrowed root was refused for another reason: {text}"
    );
    // the fresh node's own directory was left as it was found
    assert_eq!(
        StorageMeta::read(temp_dir.path())?,
        None,
        "a refused claim minted an identity into the primary root"
    );
    Ok(())
}

/// Claiming a node without starting it marks every root it writes under
///
/// A deployment claims a node before its first start (`<node> claim`, which `shoaladm` runs), and
/// that claim marked the primary root alone; the mirrors were written by the first start. Every
/// root is marked by the claim now, so the first start finds each one as the claim left it.
#[tokio::test(flavor = "multi_thread")]
async fn claim_marks_every_root() -> Result<(), TestError> {
    use shoal::server::StorageMeta;
    let temp_dir = utils::test_dir();
    let table_root = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.storage = conf
        .storage
        .table("TestRecord", table_root_settings(table_root.path()));
    // the claim alone
    let identity = shoal::server::claim(&conf)?;
    // both roots name the node it returned
    let primary = StorageMeta::read(temp_dir.path())?.expect("the claim left no primary marker");
    let mirror =
        StorageMeta::read(table_root.path())?.expect("the claim left the table's root unmarked");
    assert_eq!(primary.node, identity.node);
    assert_eq!(mirror.node, identity.node);
    // and the first start is held to them
    let (_client, pool) = utils::start_with_conf::<TestDb>(conf).await?;
    assert_eq!(pool.identity().node, identity.node);
    pool.exit()?;
    Ok(())
}

/// A standalone directory whose table's row changed is refused by a start and an export, by name
///
/// [Item 503](../../docs/src/appendix/resolved/standalone-table-fingerprints.md): a cluster refuses a
/// build that does not hold a table's committed fingerprint, and a standalone node recorded none,
/// so a build whose row struct changed started over the old archives and read them as the new
/// type, unvalidated since a walk trusts a verified checksum (O225). The marker records each
/// persistent table's fingerprint, and a start or an export under a build that serves one at
/// another is refused, naming it, with nothing opened or written; the build that wrote the
/// directory still starts and reads every row.
#[tokio::test(flavor = "multi_thread")]
async fn a_changed_row_is_refused_and_its_writer_starts_again() -> Result<(), TestError> {
    use shoal::server::export::export_standalone;
    use shoal::server::StorageMeta;
    use shoal::shared::traits::QuerySupport;
    let temp_dir = utils::test_dir();
    // the rows, written by the build whose row the archives hold, and folded from its intent logs
    // into its archives by its next start: what a walk reads with no validation (O225)
    cycle_and_read(&temp_dir, 2, true).await?;
    cycle_and_read(&temp_dir, 2, false).await?;
    // the marker records the table at the row it was written as
    let written = <TestDbClient as QuerySupport>::table_fingerprint("TestRecord")
        .expect("the schema has no fingerprint for its table");
    let served = <changed::TestDbClient as QuerySupport>::table_fingerprint("TestRecord")
        .expect("the changed schema has no fingerprint for its table");
    assert_ne!(written, served, "a row that gained a field kept its table's fingerprint");
    let recorded = StorageMeta::read(temp_dir.path())?.expect("the directory has no marker").tables;
    assert_eq!(
        recorded,
        std::collections::BTreeMap::from([("TestRecord".to_string(), written)]),
        "the marker did not record the table as it was written"
    );
    // a build whose row gained a field is refused, naming the table
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(2);
    let text = match shoal::ShoalPool::<changed::TestDb>::start(conf.clone()) {
        Err(error) => format!("{error}"),
        Ok(pool) => {
            let exited = pool.exit();
            panic!("a build whose row changed was started instead of refused, and exited {exited:?}");
        }
    };
    assert!(
        text.contains("table TestRecord was written as")
            && text.contains(&format!("{written:#018x}"))
            && text.contains(&format!("{served:#018x}")),
        "the changed row was refused for another reason: {text}"
    );
    // and the refusal recorded nothing
    assert_eq!(
        StorageMeta::read(temp_dir.path())?.expect("the marker is gone").tables,
        recorded,
        "a refused start moved the marker's record"
    );
    // an export by that build is refused the same way, writing nothing
    let target = utils::test_dir();
    let export = target.path().join("export");
    let text = match export_standalone::<changed::TestDb>(&conf, &export) {
        Err(error) => format!("{error}"),
        Ok(report) => panic!("a build whose row changed exported instead of refusing: {report:?}"),
    };
    assert!(
        text.contains("table TestRecord was written as"),
        "the changed row's export was refused for another reason: {text}"
    );
    assert!(!export.exists(), "a refused export wrote into its target");
    // and the build that wrote the directory starts again and reads every row, its record kept
    cycle_and_read(&temp_dir, 2, false).await?;
    assert_eq!(
        StorageMeta::read(temp_dir.path())?.expect("the marker is gone").tables,
        recorded,
        "the writer's restart moved the marker's record"
    );
    Ok(())
}

/// A standalone directory served by a build that appends a table starts, and records the new one
///
/// [Item 503](../../docs/src/appendix/resolved/standalone-table-fingerprints.md)'s other half: a
/// table's own fingerprint moves with its row alone, so a schema that only appends a table serves
/// the old one's rows, and the marker adds the new table at its fingerprint. The writer started
/// again, which no longer serves the appended table, starts and leaves it recorded, so a build
/// that brings it back at another row would still be refused.
#[tokio::test(flavor = "multi_thread")]
async fn an_appended_table_starts_and_is_recorded() -> Result<(), TestError> {
    use shoal::server::StorageMeta;
    use shoal::shared::traits::QuerySupport;
    let temp_dir = utils::test_dir();
    // the rows, written by the base schema
    cycle_and_read(&temp_dir, 2, true).await?;
    // a schema that appends a table starts over them and serves every old row
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(2);
    let (client, pool) = utils::start_with_conf::<appended::TestDb>(conf).await?;
    for at in 0..ROWS {
        let found = client
            .send_one(appended::TestRecordGet::new(vec![key(at)]))
            .await?;
        let rows = found.access::<appended::TestRecord>()?;
        let rows = rows.unwrap_or_else(|| panic!("row {at} did not read back under the appended schema"));
        assert_eq!(rows.len(), 1, "row {at} read back {} rows", rows.len());
        assert_eq!(rows[0].data, format!("data-{at}"), "row {at} read back wrong");
    }
    // and the new table takes a row
    client
        .send_one(appended::AppendedRecord {
            partition_key: key(0),
            data: "appended".to_string(),
        })
        .await?;
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // the marker records both tables, each at its own fingerprint
    let both = std::collections::BTreeMap::from([
        (
            "TestRecord".to_string(),
            <TestDbClient as QuerySupport>::table_fingerprint("TestRecord")
                .expect("the schema has no fingerprint for its table"),
        ),
        (
            "AppendedRecord".to_string(),
            <appended::TestDbClient as QuerySupport>::table_fingerprint("AppendedRecord")
                .expect("the appended schema has no fingerprint for its new table"),
        ),
    ]);
    assert_eq!(
        StorageMeta::read(temp_dir.path())?.expect("the directory has no marker").tables,
        both,
        "the marker did not record the appended table beside the old one"
    );
    // the base schema starts again, and the table it does not serve stays recorded
    cycle_and_read(&temp_dir, 2, false).await?;
    assert_eq!(
        StorageMeta::read(temp_dir.path())?.expect("the marker is gone").tables,
        both,
        "a build that does not serve a recorded table forgot it"
    );
    Ok(())
}
