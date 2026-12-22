//! Tests for the FileSystem storage engine
//!
//! These verify the corruption mitigation measures work correctly:
//! - Intent log reader handles truncated files gracefully
//! - Checksums detect corrupted intent log entries
//! - Pad regions are skipped rather than mistaken for the end of a log
//! - The archive map's manifest checksum detects corruption, and a map from before F76 is refused
//! - Inactive intent log discovery works correctly
//!
//! Fixtures are written with plain `std::fs` rather than a DMA writer so the exact
//! byte layout under test is explicit, which matters because these tests are all
//! about how the reader reacts to malformed layouts.

use glommio::LocalExecutor;
use gxhash::GxHasher;
use std::hash::Hasher;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

use uuid::Uuid;

use super::compactor::{classify_tail, TailLoss};
use super::conf::{
    FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
};
use super::find_inactive_intent_logs;
use super::loader::{classify, LoadFailure};
use super::map::ArchiveMap;
use super::reader::IntentLogReader;
use super::stream::PAD_SENTINEL;
use crate::server::{ServerError, ShoalError};

/// The errno for running out of file descriptors
///
/// Spelled out rather than pulled from `libc`, which this crate does not depend on.
const EMFILE: i32 = 24;

/// Create a temp dir on a filesystem that supports direct IO
///
/// `TempDir::new` uses `/tmp`, which is usually tmpfs. Glommio silently disables
/// O_DIRECT on tmpfs, so these tests would run against a buffered write path.
fn test_dir() -> TempDir {
    // build a path under cargo's target dir, which is on a real filesystem
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/shoal-test-tmp");
    // make sure our base dir exists
    std::fs::create_dir_all(&base).expect("Failed to create test tmp dir");
    TempDir::new_in(&base).expect("Failed to create temp dir")
}

/// Frame a valid intent log entry of `[8-byte size][8-byte checksum][data]`
///
/// # Arguments
///
/// * `data` - The record payload to frame
fn entry(data: &[u8]) -> Vec<u8> {
    // compute a checksum over our payload
    let mut hasher = GxHasher::default();
    hasher.write(data);
    let checksum = hasher.finish();
    // build our framed record
    let mut framed = Vec::with_capacity(16 + data.len());
    framed.extend_from_slice(&data.len().to_le_bytes());
    framed.extend_from_slice(&checksum.to_le_bytes());
    framed.extend_from_slice(data);
    framed
}

/// Frame an entry with a deliberately wrong checksum
///
/// # Arguments
///
/// * `data` - The record payload to frame
/// * `checksum` - The wrong checksum to write
fn bad_entry(data: &[u8], checksum: u64) -> Vec<u8> {
    let mut framed = Vec::with_capacity(16 + data.len());
    framed.extend_from_slice(&data.len().to_le_bytes());
    framed.extend_from_slice(&checksum.to_le_bytes());
    framed.extend_from_slice(data);
    framed
}

/// Read every record an intent log yields
///
/// # Arguments
///
/// * `path` - The intent log to read
async fn read_all(path: &Path) -> Vec<Vec<u8>> {
    // open this log with our reader
    let mut reader = IntentLogReader::new(&path.to_path_buf())
        .await
        .expect("Failed to open log");
    // read every record it will give us
    let mut records = Vec::new();
    while let Some(read) = reader.next_buff().await.expect("Failed to read log") {
        records.push(read.to_vec());
    }
    reader.close().await.expect("Failed to close reader");
    records
}

// ========================================================================
// IntentLogReader tests
// ========================================================================

#[test]
/// An empty intent log yields no records
fn reader_empty_file() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("empty-log");
        std::fs::write(&path, []).unwrap();
        assert!(read_all(&path).await.is_empty());
    });
}

#[test]
/// Every valid entry is read back in order
fn reader_valid_entries() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("valid-log");
        let entries: Vec<Vec<u8>> = vec![
            b"hello world".to_vec(),
            b"second entry with more data".to_vec(),
            b"third".to_vec(),
        ];
        // write every entry back to back
        let mut log = Vec::new();
        for data in &entries {
            log.extend_from_slice(&entry(data));
        }
        std::fs::write(&path, &log).unwrap();
        assert_eq!(read_all(&path).await, entries);
    });
}

#[test]
/// A partial size header stops the log rather than erroring
fn reader_truncated_size_header() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("truncated-size-log");
        let data = b"valid entry";
        // one good entry followed by 4 bytes of a size header
        let mut log = entry(data);
        log.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        std::fs::write(&path, &log).unwrap();
        // we should get our one good entry and then stop
        assert_eq!(read_all(&path).await, vec![data.to_vec()]);
    });
}

#[test]
/// An entry claiming more data than the file holds stops the log
fn reader_truncated_data() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("truncated-data-log");
        // claim 1000 bytes but only write 10
        let mut log = Vec::new();
        log.extend_from_slice(&1000usize.to_le_bytes());
        log.extend_from_slice(&0u64.to_le_bytes());
        log.extend_from_slice(&[0u8; 10]);
        std::fs::write(&path, &log).unwrap();
        assert!(read_all(&path).await.is_empty());
    });
}

#[test]
/// A size header pointing past EOF stops the log
fn reader_size_exceeds_file() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("oversize-log");
        std::fs::write(&path, 999_999usize.to_le_bytes()).unwrap();
        assert!(read_all(&path).await.is_empty());
    });
}

#[test]
/// A zero size header means the end of the log
///
/// This is what unwritten space in a partly filled log looks like, and it has to
/// stay distinct from a pad region.
fn reader_zero_size() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("zero-size-log");
        std::fs::write(&path, 0usize.to_le_bytes()).unwrap();
        assert!(read_all(&path).await.is_empty());
    });
}

#[test]
/// A pad region is skipped rather than treated as the end of the log
///
/// This is the counterpart to `reader_zero_size`. A partial flush is padded up to a
/// block boundary so it can be written with O_DIRECT, and that padding must not
/// truncate replay.
fn reader_pad_sentinel() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("pad-sentinel-log");
        let first = b"before the pad".to_vec();
        let second = b"after the pad".to_vec();
        // write one entry, pad out to a 512 byte boundary, then write another
        let mut log = entry(&first);
        log.extend_from_slice(&PAD_SENTINEL.to_le_bytes());
        log.resize(512, 0);
        log.extend_from_slice(&entry(&second));
        std::fs::write(&path, &log).unwrap();
        // both entries should survive the pad region between them
        assert_eq!(read_all(&path).await, vec![first, second]);
    });
}

#[test]
/// Several pad regions in a row are all skipped
fn reader_consecutive_pad_regions() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("multi-pad-log");
        let record = b"survives many pads".to_vec();
        // three empty padded flushes followed by a real record
        let mut log = Vec::new();
        for _ in 0..3 {
            let start = log.len();
            log.extend_from_slice(&PAD_SENTINEL.to_le_bytes());
            log.resize(start + 512, 0);
        }
        log.extend_from_slice(&entry(&record));
        std::fs::write(&path, &log).unwrap();
        assert_eq!(read_all(&path).await, vec![record]);
    });
}

#[test]
/// A bad checksum stops the log
fn reader_bad_checksum() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("bad-checksum-log");
        std::fs::write(&path, bad_entry(b"some data here", 0xDEAD_BEEF)).unwrap();
        assert!(read_all(&path).await.is_empty());
    });
}

#[test]
/// A bad checksum discards everything after it, including valid entries
///
/// This is deliberate: a corrupt record means we cannot trust that the records
/// after it are the ones that were actually committed next.
fn reader_good_then_bad_then_good() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let path = temp_dir.path().join("mixed-checksum-log");
        let good = b"good entry".to_vec();
        // one good entry, one with a bad checksum, then another good one
        let mut log = entry(&good);
        log.extend_from_slice(&bad_entry(b"bad entry", 0x0BAD_BAD_BAD));
        log.extend_from_slice(&entry(b"also good"));
        std::fs::write(&path, &log).unwrap();
        // only the entry before the corruption comes back
        assert_eq!(read_all(&path).await, vec![good]);
    });
}

/// Read an intent log and report whether the reader gave up on a damaged entry
///
/// # Arguments
///
/// * `path` - The intent log to read
async fn read_all_truncated(path: &Path) -> bool {
    // open this log with our reader
    let mut reader = IntentLogReader::new(&path.to_path_buf())
        .await
        .expect("Failed to open log");
    // read every record it will give us
    while reader
        .next_buff()
        .await
        .expect("Failed to read log")
        .is_some()
    {}
    // note whether it stopped on damage before closing it
    let truncated = reader.truncated;
    reader.close().await.expect("Failed to close reader");
    truncated
}

#[test]
/// A log that ends in damage is flagged as truncated
///
/// Every one of these stops the read the same way a clean end of log does, so
/// without the flag a caller cannot tell that anything was lost.
fn reader_flags_damaged_tails() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        // a partial size header
        let size_header = temp_dir.path().join("flag-truncated-size");
        let mut log = entry(b"valid entry");
        log.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        std::fs::write(&size_header, &log).unwrap();
        assert!(read_all_truncated(&size_header).await);
        // an entry claiming more data than was written
        let short_data = temp_dir.path().join("flag-truncated-data");
        let mut log = Vec::new();
        log.extend_from_slice(&1000usize.to_le_bytes());
        log.extend_from_slice(&0u64.to_le_bytes());
        log.extend_from_slice(&[0u8; 10]);
        std::fs::write(&short_data, &log).unwrap();
        assert!(read_all_truncated(&short_data).await);
        // a size header pointing past the end of the file
        let oversize = temp_dir.path().join("flag-oversize");
        std::fs::write(&oversize, 999_999usize.to_le_bytes()).unwrap();
        assert!(read_all_truncated(&oversize).await);
        // an entry whose checksum does not match its data
        let checksum = temp_dir.path().join("flag-bad-checksum");
        std::fs::write(&checksum, bad_entry(b"some data here", 0xDEAD_BEEF)).unwrap();
        assert!(read_all_truncated(&checksum).await);
    });
}

#[test]
/// A log that ends the way a healthy log ends is not flagged as truncated
///
/// This is the half that matters. A padded log, an empty log and a partly filled
/// one all stop early by design, and flagging any of them would report data loss
/// on every clean startup.
fn reader_does_not_flag_healthy_tails() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        // a log with nothing in it at all
        let empty = temp_dir.path().join("flag-empty");
        std::fs::write(&empty, []).unwrap();
        assert!(!read_all_truncated(&empty).await);
        // a log read all the way to its end
        let valid = temp_dir.path().join("flag-valid");
        std::fs::write(&valid, entry(b"hello world")).unwrap();
        assert!(!read_all_truncated(&valid).await);
        // unwritten space in a partly filled log
        let zero = temp_dir.path().join("flag-zero-size");
        std::fs::write(&zero, 0usize.to_le_bytes()).unwrap();
        assert!(!read_all_truncated(&zero).await);
        // the padding a partial flush is rounded up with
        let padded = temp_dir.path().join("flag-padded");
        let mut log = entry(b"before the pad");
        log.extend_from_slice(&PAD_SENTINEL.to_le_bytes());
        log.resize(512, 0);
        log.extend_from_slice(&entry(b"after the pad"));
        std::fs::write(&padded, &log).unwrap();
        assert!(!read_all_truncated(&padded).await);
    });
}

// ========================================================================
// Compaction tail loss tests
// ========================================================================

#[test]
/// A log a compaction read to its end costs nothing
fn classify_tail_reports_no_loss_for_a_clean_log() {
    // a log with records in it that was read all the way through
    assert_eq!(classify_tail(false, true), TailLoss::None);
    // and a log that was simply empty, which is what rotating an unwritten table leaves
    assert_eq!(classify_tail(false, false), TailLoss::None);
}

#[test]
/// A damaged log a compaction still read records out of loses only its tail
///
/// This is the case that used to be silent. The compaction deletes the log on every
/// path out, so the records after the damage go with the file, and reporting only the
/// log we could read nothing from meant the larger loss was the quiet one.
fn classify_tail_reports_a_dropped_tail() {
    assert_eq!(classify_tail(true, true), TailLoss::Tail);
}

#[test]
/// A damaged log a compaction read nothing out of is lost whole
fn classify_tail_reports_a_log_dropped_whole() {
    assert_eq!(classify_tail(true, false), TailLoss::Whole);
}

#[test]
/// Every kind of loss has to be distinguishable from a clean read
///
/// `apply_intents` turns this into `truncated_logs`, and folding either damaged case
/// in with a clean one would put a compaction that dropped records back into the
/// silence this came out of.
fn classify_tail_separates_loss_from_a_clean_read() {
    // both damaged shapes have to count as loss
    for read_any in [true, false] {
        assert_ne!(classify_tail(true, read_any), TailLoss::None);
    }
}

// ========================================================================
// Inactive intent log discovery tests
// ========================================================================

#[test]
/// An empty dir holds no inactive logs
fn find_inactive_intent_logs_empty_dir() {
    let temp_dir = test_dir();
    let result = find_inactive_intent_logs(&temp_dir.path().to_path_buf(), "shard-1");
    assert!(result.is_empty());
}

#[test]
/// Inactive logs are found for the right shard and sorted by generation
fn find_inactive_intent_logs_finds_and_sorts() {
    let temp_dir = test_dir();
    // create inactive log files in non-sequential order
    for generation in ["3", "0", "7", "1"] {
        std::fs::write(
            temp_dir
                .path()
                .join(format!("shard-1-inactive-{generation}")),
            "",
        )
        .unwrap();
    }
    // also create some files that should not be picked up
    std::fs::write(temp_dir.path().join("shard-1-active"), "").unwrap();
    std::fs::write(temp_dir.path().join("shard-2-inactive-5"), "").unwrap();
    std::fs::write(temp_dir.path().join("unrelated-file"), "").unwrap();
    let result = find_inactive_intent_logs(&temp_dir.path().to_path_buf(), "shard-1");
    // verify we found exactly our shards logs, sorted by generation ascending
    let generations: Vec<u64> = result.iter().map(|(generation, _)| *generation).collect();
    assert_eq!(generations, vec![0, 1, 3, 7]);
}

#[test]
/// Files with a non numeric generation are ignored
fn find_inactive_intent_logs_ignores_non_numeric_gen() {
    let temp_dir = test_dir();
    for name in [
        "shard-1-inactive-abc",
        "shard-1-inactive-",
        "shard-1-inactive-2",
    ] {
        std::fs::write(temp_dir.path().join(name), "").unwrap();
    }
    let result = find_inactive_intent_logs(&temp_dir.path().to_path_buf(), "shard-1");
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].0, 2);
}

#[test]
/// A missing dir yields no logs rather than an error
fn find_inactive_intent_logs_nonexistent_dir() {
    let path = PathBuf::from("/tmp/nonexistent-shoal-test-dir-12345");
    let result = find_inactive_intent_logs(&path, "shard-1");
    assert!(result.is_empty());
}

// ========================================================================
// Archive map manifest checksum tests
// ========================================================================

#[test]
/// A corrupt archive map manifest is detected by its checksum before rkyv is trusted
fn map_corrupt_hash() {
    use crate::server::errors::ShoalError;
    use crate::server::tables::storage::fs::index::manifest::Manifest;

    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let map_path = temp_dir.path().join("test-map");
        // write a manifest with a hash that does not match its payload
        let mut map = Vec::new();
        map.extend_from_slice(&0x0BAD_BAD_BADu64.to_le_bytes());
        map.extend_from_slice(b"this is not valid rkyv data but hash check comes first");
        std::fs::write(&map_path, &map).unwrap();
        // loading it should fail on the hash rather than on rkyv validation
        match Manifest::load(&map_path).await {
            Err(crate::server::ServerError::Shoal(ShoalError::MapCorruption { .. })) => (),
            Err(other) => panic!("Expected MapCorruption error, got: {other:?}"),
            Ok(_) => panic!("Expected MapCorruption error, got Ok"),
        }
    });
}

#[test]
/// A whole map from before F76 paged it is refused by name, not misread as a manifest
///
/// Its checksum matches, since an old map is a checksum over a serialized index, and what follows
/// the checksum is not a manifest's magic.
fn a_map_from_before_paging_is_refused_by_name() {
    use crate::server::tables::storage::fs::index::manifest::Manifest;
    use gxhash::GxHasher;
    use std::hash::Hasher;

    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let map_path = temp_dir.path().join("test-map");
        // an old map's shape: a checksum over the bytes after it
        let body = b"an rkyv serialized partition index of some length".to_vec();
        let mut hasher = GxHasher::default();
        hasher.write(&body);
        let mut map = hasher.finish().to_le_bytes().to_vec();
        map.extend_from_slice(&body);
        std::fs::write(&map_path, &map).unwrap();
        let error = Manifest::load(&map_path)
            .await
            .expect_err("an old map is refused");
        assert!(
            format!("{error:?}").contains("before F76"),
            "an old map was refused without saying why: {error:?}"
        );
    });
}

/// A partition pruned out from under a read is absent, not an error
///
/// This is the time-of-check-to-time-of-use race `FileSystem::load_partition` allows on
/// purpose. Classifying it as retryable would spin on a partition that no longer exists.
#[test]
fn a_pruned_partition_is_classified_absent() {
    // build the error a read of a pruned partition fails with
    let error = ServerError::Shoal(ShoalError::PartitionNotFound { partition_id: 7 });
    // it names a partition that is in no archive, so there is nothing to read
    assert_eq!(classify(&error), LoadFailure::Absent);
}

/// A table missing from the archive map is never retried
///
/// The map is built once when the loader is spawned, so a name missing from it is missing
/// for the life of the process and retrying it only spins.
#[test]
fn a_missing_table_map_is_not_retried() {
    // build the error a read against an unknown table fails with
    let error = ServerError::Shoal(ShoalError::TableMapMissing);
    // this cannot come good on its own
    assert_eq!(classify(&error), LoadFailure::Fatal);
}

/// An archive that could not be opened is worth trying again
///
/// Every read in flight holds a duplicated file handle and nothing bounds how many there
/// are, so a shortage that other reads will give back is the realistic failure here.
#[test]
fn an_archive_open_failure_is_retryable() {
    // build the error a read whose archive could not be opened fails with
    // EMFILE is the one worth naming: every read in flight holds a duplicated handle
    let error = ServerError::IO(std::io::Error::from_raw_os_error(EMFILE));
    // another read finishing may free the descriptor this one needed
    assert_eq!(classify(&error), LoadFailure::Retryable);
    // the enhanced form glommio reports for a named file classifies the same way
    let enhanced = ServerError::GlommioIO {
        source: std::io::Error::from_raw_os_error(EMFILE),
        op: "Opening",
        path: None,
        fd: None,
    };
    assert_eq!(classify(&enhanced), LoadFailure::Retryable);
}

/// An error nothing recognises is given up on rather than retried forever
///
/// A new error class defaulting to retryable would turn a permanent failure into a loop that
/// never reports anything, which is the failure mode this whole path exists to remove.
#[test]
fn an_unrecognised_error_is_fatal() {
    // build an error that has nothing to do with reading a partition
    let error = ServerError::Shoal(ShoalError::NoShards);
    // an error we cannot reason about is not assumed to be transient
    assert_eq!(classify(&error), LoadFailure::Fatal);
}

/// An archive that is not on disk is never retried
///
/// This has to stay out of the `IO`/`GlommioIO` arm, which is the arm the errno alone would
/// put it in. An archive that is missing is missing for good, and every query parked behind
/// the read would wait out all three attempts to arrive at the same answer.
#[test]
fn a_missing_archive_is_not_retried() {
    // build the error a read whose archive is not on disk fails with
    let error = ServerError::Shoal(ShoalError::ArchiveMissing {
        archive: Uuid::nil(),
        path: PathBuf::from("/does/not/exist"),
    });
    // no amount of trying puts a deleted file back
    assert_eq!(classify(&error), LoadFailure::Fatal);
}

/// A read of an archive that is not on disk is reported rather than creating one
///
/// This used to open with `create(true)`, so the read found an empty file it had just made,
/// came back short, and failed much later as a validation error over bytes nobody wrote -
/// which could not name the archive that had gone missing, and left the empty one behind for
/// every later read of the same partition to find.
#[test]
fn a_missing_archive_is_reported_not_created() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        // build a config that keeps both halves of this tables storage in our temp dir
        let conf = FileSystemTableConf::builder()
            .latency_sensitive(FileSystemLatencyWriterConf::default().path(temp_dir.path()))
            .throughput_sensitive(FileSystemThroughputWriterConf::default().path(temp_dir.path()));
        // make the directories an archive map expects to find
        conf.setup_paths("TestRecord").await.unwrap();
        // load an archive map over them, which is empty since nothing has been written
        let map = ArchiveMap::new("shard-0", "TestRecord", &conf)
            .await
            .unwrap();
        // name an archive that was never written, which is what an entry left behind by a
        // compaction that deleted the archive it re-pointed away from looks like
        let missing = Uuid::new_v4();
        // build the path that archive would live at
        let path = conf
            .get_archive_path("TestRecord")
            .join(missing.to_string());
        // read it, which has to fail
        let error = map
            .get_archive(&missing)
            .await
            .expect_err("a missing archive was opened");
        // the failure names the archive rather than being an errno from somewhere
        match error {
            ServerError::Shoal(ShoalError::ArchiveMissing { archive, .. }) => {
                assert_eq!(archive, missing);
            }
            other => panic!("Expected ArchiveMissing error, got: {other:?}"),
        }
        // and nothing was left behind at the name it looked for
        assert!(
            !path.exists(),
            "a missing archive was created at {}",
            path.display()
        );
    });
}

// ========================================================================
// Archive record checksum tests (F44)
// ========================================================================

/// Build an archive map over a temp dir with its directories in place
///
/// # Arguments
///
/// * `temp_dir` - The directory to keep both halves of the table's storage in
async fn archive_map(temp_dir: &TempDir) -> (FileSystemTableConf, ArchiveMap) {
    // build a config that keeps both halves of this tables storage in our temp dir
    let conf = FileSystemTableConf::builder()
        .latency_sensitive(FileSystemLatencyWriterConf::default().path(temp_dir.path()))
        .throughput_sensitive(FileSystemThroughputWriterConf::default().path(temp_dir.path()));
    // make the directories an archive map expects to find
    conf.setup_paths("TestRecord").await.unwrap();
    // load an archive map over them, which is empty since nothing has been written
    let map = ArchiveMap::new("shard-0", "TestRecord", &conf)
        .await
        .unwrap();
    (conf, map)
}

/// An archive holding one checksummed record written through a map, and the record's entry
///
/// # Arguments
///
/// * `map` - The map the record is written through
/// * `old` - What the map held for the partition before, if anything
async fn one_record(
    map: &ArchiveMap,
    old: Option<&super::map::ChainEntry>,
) -> super::map::ArchiveEntry {
    use super::map::write_record;
    use futures::AsyncWriteExt;
    // the active archive, made with its header, and one record in it
    let mut writer = map.get_active_writer().await.unwrap();
    let archive = *map.active.borrow();
    let payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
    let offset = write_record(&mut writer, &payload).await.unwrap();
    writer.sync().await.unwrap();
    writer.close().await.unwrap();
    let entry = super::map::ArchiveEntry {
        key: 7,
        archive,
        offset,
        size: payload.len(),
    };
    map.set_partition(7, entry, old);
    entry
}

/// Flip one byte in the middle of a record's payload on disk
///
/// # Arguments
///
/// * `conf` - The table's settings, for its archive's path
/// * `entry` - The record
fn flip_a_byte(conf: &FileSystemTableConf, entry: &super::map::ArchiveEntry) {
    use std::io::{Read, Seek, SeekFrom, Write};
    let path = conf
        .get_archive_path("TestRecord")
        .join(entry.archive.to_string());
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    // a byte well inside the payload, read, flipped and written back
    let at = entry.offset + 1000;
    file.seek(SeekFrom::Start(at)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0x40;
    file.seek(SeekFrom::Start(at)).unwrap();
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
}

/// A handle taken before an archive's removal still verifies its records after it
///
/// Item 341: a scrub's canonical cut collects its archives' handles on the loop and reads them
/// later, and an archive pass that removed one between took the archive's format with it, so the
/// cut read its records as unverified: no checksum checked, and each read counted unverified.
#[test]
fn a_held_handle_reads_a_removed_archive_verified() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        let entry = one_record(&map, None).await;
        // a holder takes the archive's handle, as a scrub's cut does on the loop
        let held = map.get_archive(&entry.archive).await.unwrap();
        // an archive pass takes the archive out of the map, the active one moved on first
        *map.active.borrow_mut() = Uuid::new_v4();
        map.remove_archive(&entry.archive).await;
        // and a byte of its record rots on the device
        flip_a_byte(&conf, &entry);
        // the holder's read is verified still: the rotten byte is refused, nothing read unverified
        let error = map
            .read_record_from(&held, &entry)
            .await
            .expect_err("a flipped byte in a removed archive was read as valid");
        assert!(
            matches!(error, ServerError::Shoal(ShoalError::CorruptArchive { .. })),
            "{error:?}"
        );
        assert_eq!(map.integrity.unverified_reads.get(), 0);
        held.release().await.unwrap();
        map.close_all().await.unwrap();
    });
}

/// An archive a reader opens while its removal is under way is not cached again
///
/// Item 342: `remove_archive` takes the archive's handle out and awaits its close before it takes
/// the archive out of the map's set, and a reader with a stale view that missed the cache
/// meanwhile opened the file, there until the pass unlinks it, and cached it again: its
/// descriptor and, once unlinked, its blocks were held until the map closed.
#[test]
fn a_removed_archive_is_never_cached_again() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (_conf, map) = archive_map(&temp_dir).await;
        let entry = one_record(&map, None).await;
        *map.active.borrow_mut() = Uuid::new_v4();
        let map = std::rc::Rc::new(map);
        // the removal begins, and waits on its close
        let removal = glommio::spawn_local({
            let map = map.clone();
            async move { map.remove_archive(&entry.archive).await }
        });
        glommio::executor().yield_now().await;
        assert!(
            !map.loaded_archives.borrow().contains_key(&entry.archive),
            "the removal had not begun"
        );
        // meanwhile a reader with a stale view asks for the archive and reads through it
        let stale = map.get_archive(&entry.archive).await.unwrap();
        let read = map.read_record_from(&stale, &entry).await.unwrap();
        assert_eq!(read.len(), entry.size);
        stale.release().await.unwrap();
        removal.await;
        // the archive the map took out is in no cache, so nothing holds it once it is unlinked
        assert!(
            !map.loaded_archives.borrow().contains_key(&entry.archive),
            "a removed archive was cached again"
        );
        map.close_all().await.unwrap();
    });
}

/// Two reads of one cached archive share its open file, so a read is one operation, its read
///
/// F120 (O15), and W42's `a_walked_record_borrows_its_archive`: every record read duplicated the
/// cached handle with `dup` and closed the copy through the ring, three operations a record where
/// one is the read.
#[test]
fn a_walked_record_borrows_its_archive() {
    use std::os::fd::AsRawFd;
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (_conf, map) = archive_map(&temp_dir).await;
        let entry = one_record(&map, None).await;
        // two reads' handles, the archive cached by its writer
        let first = map.get_archive(&entry.archive).await.unwrap();
        let second = map.get_archive(&entry.archive).await.unwrap();
        // one open file, duplicated for neither
        assert_eq!(
            first.as_raw_fd(),
            second.as_raw_fd(),
            "each read took a descriptor of its own"
        );
        first.release().await.unwrap();
        second.release().await.unwrap();
        map.close_all().await.unwrap();
    });
}

/// The table item 343's rows hold reads of, a name no other test's map uses, since a hold is
/// process wide and keyed by table
const MOVED_TABLE: &str = "MovedRecord";

/// Held by each of item 343's rows for its whole length: they hold one table's reads, and the
/// count of reads waiting is process wide
static MOVED_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Take one of item 343's turns, whichever row before it panicked
fn moved_turn() -> std::sync::MutexGuard<'static, ()> {
    MOVED_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// An archive map for item 343's rows, its partition 7 in a first archive, read held
///
/// Returns the table's settings, the map, the partition's entry and a read of it spawned and held
/// between finding its records and reading them.
async fn a_held_read() -> (
    TempDir,
    FileSystemTableConf,
    std::rc::Rc<ArchiveMap>,
    super::map::ArchiveEntry,
    glommio::Task<Result<crate::server::tables::PartitionBytes, ServerError>>,
) {
    let temp_dir = test_dir();
    // a map of a table of its own, its directories in place
    let conf = FileSystemTableConf::builder()
        .latency_sensitive(FileSystemLatencyWriterConf::default().path(temp_dir.path()))
        .throughput_sensitive(FileSystemThroughputWriterConf::default().path(temp_dir.path()));
    conf.setup_paths(MOVED_TABLE).await.unwrap();
    let map = std::rc::Rc::new(ArchiveMap::new("shard-0", MOVED_TABLE, &conf).await.unwrap());
    let entry = one_record(&map, None).await;
    // a get's read, held once it found where partition 7 is
    crate::server::faults::hold_resolved_reads(
        crate::shared::identity::TableId::of(MOVED_TABLE).0,
        true,
    );
    let before = crate::server::faults::resolved_reads_waiting();
    let reading = glommio::spawn_local({
        let map = map.clone();
        async move { map.read_partition(7).await }
    });
    while crate::server::faults::resolved_reads_waiting() <= before {
        glommio::timer::sleep(std::time::Duration::from_millis(1)).await;
    }
    (temp_dir, conf, map, entry, reading)
}

/// Let item 343's held reads go
fn let_reads_go() {
    crate::server::faults::hold_resolved_reads(
        crate::shared::identity::TableId::of(MOVED_TABLE).0,
        false,
    );
}

/// Remove an archive as an archive pass does once it has repointed what it held: out of the map,
/// then unlinked
///
/// # Arguments
///
/// * `conf` - The table's settings, for the archive's path
/// * `map` - The map
/// * `archive` - The archive
async fn remove_as_a_pass_does(conf: &FileSystemTableConf, map: &ArchiveMap, archive: &Uuid) {
    map.remove_archive(archive).await;
    std::fs::remove_file(conf.get_archive_path(MOVED_TABLE).join(archive.to_string())).unwrap();
}

/// A get whose partition an archive pass moved after the get found it reads it where it moved
///
/// Item 343: the loader's read found a partition's chain, an archive pass copied the record to
/// its active archive, repointed the map and removed and unlinked the old archive, and the read
/// then opened the old archive and failed `ArchiveMissing`, which the loader gives up on, so the
/// get failed for a partition that only moved.
#[test]
fn a_read_follows_a_partition_a_pass_moved_under_it() {
    use super::map::ChainEntry;
    let _turn = moved_turn();
    LocalExecutor::default().run(async {
        let (_temp_dir, conf, map, old, reading) = a_held_read().await;
        // the pass: the record copied into a new active archive and the map repointed over it
        *map.active.borrow_mut() = Uuid::new_v4();
        let chain = ChainEntry {
            base: old,
            pieces: Vec::new(),
            fragments: Vec::new(),
            fields: None,
            rows: None,
        };
        let moved = one_record(&map, Some(&chain)).await;
        assert_ne!(moved.archive, old.archive);
        // then the old archive taken out and unlinked
        remove_as_a_pass_does(&conf, &map, &old.archive).await;
        let_reads_go();
        // the read finds the partition where it moved
        let read = reading
            .await
            .expect("a partition a pass only moved could not be read");
        assert_eq!(read.len(), 4096);
        map.close_all().await.unwrap();
    });
}

/// A get whose partition was pruned after the get found it finds nothing, and is not refused
///
/// Item 343's other half: a pass that drops a dead partition and removes its archive leaves a held
/// read nothing to read, which is `PartitionNotFound`, the class a pruned partition answers as.
#[test]
fn a_read_of_a_partition_pruned_under_it_finds_nothing() {
    use super::map::ChainEntry;
    let _turn = moved_turn();
    LocalExecutor::default().run(async {
        let (_temp_dir, conf, map, old, reading) = a_held_read().await;
        // the partition pruned from the map, then its archive removed and unlinked
        let chain = ChainEntry {
            base: old,
            pieces: Vec::new(),
            fragments: Vec::new(),
            fields: None,
            rows: None,
        };
        map.remove_partition(7, Some(&chain));
        *map.active.borrow_mut() = Uuid::new_v4();
        remove_as_a_pass_does(&conf, &map, &old.archive).await;
        let_reads_go();
        // nothing to read, said as a pruned partition is
        let error = reading.await.expect_err("a pruned partition was read");
        assert_eq!(classify(&error), LoadFailure::Absent, "{error:?}");
        map.close_all().await.unwrap();
    });
}

/// An archive missing under an entry the map still stands by is refused as missing, not looked
/// for again and again
///
/// Looking a moved partition up again must never hide an archive that went missing while the map
/// still names it: that is a lost archive, `Fatal`, as Resolved #57 made it.
#[test]
fn an_archive_missing_under_a_standing_entry_is_refused() {
    let _turn = moved_turn();
    LocalExecutor::default().run(async {
        let (_temp_dir, conf, map, old, reading) = a_held_read().await;
        // the file goes, the map still naming it, and nothing holds it open, as after a restart
        std::fs::remove_file(conf.get_archive_path(MOVED_TABLE).join(old.archive.to_string()))
            .unwrap();
        let cached = map.loaded_archives.borrow_mut().remove(&old.archive);
        if let Some(cached) = cached {
            cached.release().await.unwrap();
        }
        let_reads_go();
        let error = reading
            .await
            .expect_err("a read of a lost archive succeeded");
        assert!(
            matches!(error, ServerError::Shoal(ShoalError::ArchiveMissing { archive, .. }) if archive == old.archive),
            "{error:?}"
        );
        assert_eq!(classify(&error), LoadFailure::Fatal);
        map.close_all().await.unwrap();
    });
}

/// One archive holding a checksummed record of each of two partitions, written through a map
///
/// Returns each record's entry, in the order the keys were given.
///
/// # Arguments
///
/// * `map` - The map the records are written through
/// * `keys` - The two partitions
async fn two_records(map: &ArchiveMap, keys: [u64; 2]) -> [super::map::ArchiveEntry; 2] {
    use super::map::write_record;
    use futures::AsyncWriteExt;
    // the active archive, made with its header, and a record of each partition in it
    let mut writer = map.get_active_writer().await.unwrap();
    let archive = *map.active.borrow();
    let payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
    let mut entries = Vec::with_capacity(2);
    for key in keys {
        let offset = write_record(&mut writer, &payload).await.unwrap();
        entries.push(super::map::ArchiveEntry {
            key,
            archive,
            offset,
            size: payload.len(),
        });
    }
    writer.sync().await.unwrap();
    writer.close().await.unwrap();
    // the map names both, as a merge's repoint would
    for entry in &entries {
        map.set_partition(entry.key, *entry, None);
    }
    [entries[0], entries[1]]
}

/// A table's hasher for the lost archive row: every record and overlay a partition of one row
///
/// # Arguments
///
/// * `key` - The partition key
/// * `archived` - The archived record, if the cut read one
/// * `overlay` - The resident overlay, if the cut took one
fn one_row_a_record(
    key: u64,
    archived: Option<&[u8]>,
    overlay: Option<&[u8]>,
) -> Result<Option<crate::server::replication::PartitionDigest>, ServerError> {
    // whatever was read is one row
    Ok(crate::server::replication::digest::hash_partition(
        key,
        archived.or(overlay).into_iter(),
    ))
}

/// A canonical cut of a copy that lost an archive is taken, and its digest counts every record the
/// lost archive held as a failure, a resident partition's too (item 363)
///
/// A scrub's cut opened a handle for every archive its partitions read from the archives were in,
/// and failed whole on one whose file was gone, three tries over: the copy's report was an error,
/// which a repair's judge leaves out as unreported, so a repair of the copy ended `Clean` and
/// installed nothing. And a partition resident at the cut was never looked for in its archive, so a
/// lost archive whose partitions were all resident digested `Verified` from memory.
#[test]
fn a_cut_of_a_lost_archive_counts_its_records_as_failures() {
    use crate::server::replication::{DigestIntegrity, PendingDigest};
    use std::collections::{BTreeMap, HashSet};
    use std::sync::Arc;
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        // one partition read from its archive at the cut, and one resident at it
        let [archived, resident] = two_records(&map, [7, 8]).await;
        let lost = archived.archive;
        // the archive lost as a start that found its file gone leaves it: out of the map's set and
        // cache, the active archive moved on, while the index still names both records
        *map.active.borrow_mut() = Uuid::new_v4();
        map.remove_archive(&lost).await;
        std::fs::remove_file(conf.get_archive_path("TestRecord").join(lost.to_string())).unwrap();
        // the cut a scrub takes of both partitions' tablets, the resident one hashed from memory
        let map = Arc::new(map);
        let mut tablets: Vec<u16> = [archived.key, resident.key]
            .iter()
            .map(|key| crate::server::ring::Ring::tablet_of(*key) as u16)
            .collect();
        tablets.dedup();
        let in_memory: HashSet<u64> = HashSet::from([resident.key]);
        let cut = super::cut_archived(&map, &tablets, &in_memory)
            .await
            .expect("a cut of a copy that lost an archive failed whole");
        // the resident partition's digest as the loop took it, then the archived half read
        let mut hashed = BTreeMap::new();
        hashed.insert(
            resident.key,
            crate::server::replication::digest::hash_partition(resident.key, [b"row".as_slice()])
                .expect("a live row"),
        );
        let pending = PendingDigest {
            resident: hashed,
            overlays: BTreeMap::new(),
            archived: cut,
            hasher: one_row_a_record,
            order: None,
        };
        let report = pending
            .finish(0xfeed, &tablets, 1)
            .await
            .expect("the cut's read failed whole");
        // both records the lost archive held are failures, so the copy is repaired from its peers
        assert_eq!(
            report.integrity,
            DigestIntegrity::Invalid {
                checksum_failures: 2
            },
            "{report:?}"
        );
        map.close_all().await.unwrap();
    });
}

/// A cut whose last try meets an archive the map's counters no longer name fails, as a race with a
/// pass does, and never takes it for a loss (item 363)
///
/// A pass repoints an archive's records before it removes the archive, so a cut whose view of the
/// index was taken before the repoint names an archive whose file is gone and whose bytes have left
/// the counters. That is a race, cut again, and on the last try still a failure: taken for a loss, it
/// would report a whole copy `Invalid` and have it installed onto for nothing.
#[test]
fn a_cut_never_takes_an_archive_a_pass_removed_for_a_loss() {
    use std::collections::HashSet;
    use std::sync::Arc;
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        let [archived, _] = two_records(&map, [7, 8]).await;
        let removed = archived.archive;
        // the file gone and its bytes off the counters, as after a pass's repoint and removal, while
        // the index still names it, as a view taken before the repoint does
        *map.active.borrow_mut() = Uuid::new_v4();
        map.remove_archive(&removed).await;
        std::fs::remove_file(conf.get_archive_path("TestRecord").join(removed.to_string())).unwrap();
        map.uncount(&removed);
        // every try of the cut, its last among them, fails on it by name
        let map = Arc::new(map);
        let tablets = vec![crate::server::ring::Ring::tablet_of(archived.key) as u16];
        let outcome = super::cut_archived(&map, &tablets, &HashSet::new()).await;
        assert!(
            matches!(&outcome, Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, .. })) if *archive == removed),
            "a removed archive was taken for a loss: {:?}",
            outcome.as_ref().map(|cut| cut.lost().keys().copied().collect::<Vec<_>>())
        );
        map.close_all().await.unwrap();
    });
}

/// A record written by this build round-trips, and a flipped byte in it is refused by name
///
/// This is the M8 integrity row: every record of a format 2 archive carries a checksum over
/// its payload, the one read path verifies it, and a payload that no longer hashes to it is
/// `CorruptArchive` naming the archive and the partition rather than whatever rkyv would
/// have made of the bytes - which, for a flipped byte inside a string, is often nothing at all.
#[test]
fn archive_records_are_checksummed_and_a_flipped_byte_is_refused() {
    use super::map::{write_record, ArchiveFormat, ARCHIVE_HEADER_LEN};
    use futures::AsyncWriteExt;
    use std::io::{Read, Seek, SeekFrom, Write};

    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        // a new active archive begins with the header and its records carry checksums
        let mut writer = map.get_active_writer().await.unwrap();
        let active = *map.active.borrow();
        let opened = map.get_archive(&active).await.unwrap();
        assert_eq!(opened.format(), ArchiveFormat::Checksummed);
        opened.release().await.unwrap();
        // write one record: any bytes will do, since the checksum is over the payload alone
        let payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        let offset = write_record(&mut writer, &payload).await.unwrap();
        writer.sync().await.unwrap();
        writer.close().await.unwrap();
        // the payload sits past the header and the record's own prefix
        assert_eq!(offset as usize, ARCHIVE_HEADER_LEN + 16);
        let entry = super::map::ArchiveEntry {
            key: 7,
            archive: active,
            offset,
            size: payload.len(),
        };
        map.set_partition(7, entry, None);
        // the record reads back as it was written, verified
        let read = map.read_record(&entry).await.unwrap();
        assert_eq!(&read[..], &payload[..]);
        assert_eq!(map.integrity.checksum_failures.get(), 0);
        assert_eq!(map.integrity.unverified_reads.get(), 0);
        // the file begins with the header that says what it is
        let path = conf.get_archive_path("TestRecord").join(active.to_string());
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut head = [0u8; ARCHIVE_HEADER_LEN];
        file.read_exact(&mut head).unwrap();
        assert_eq!(ArchiveFormat::detect(&head), ArchiveFormat::Checksummed);
        // flip one byte in the middle of the payload on disk
        let flipped = offset + 1000;
        file.seek(SeekFrom::Start(flipped)).unwrap();
        let mut byte = [0u8; 1];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 0x40;
        file.seek(SeekFrom::Start(flipped)).unwrap();
        file.write_all(&byte).unwrap();
        file.sync_all().unwrap();
        drop(file);
        // the next read of that record is refused by name, and counted
        let error = map
            .read_record(&entry)
            .await
            .expect_err("a flipped byte was read as valid");
        match error {
            ServerError::Shoal(ShoalError::CorruptArchive {
                archive,
                partition_id,
                expected,
                found,
            }) => {
                assert_eq!(archive, active);
                assert_eq!(partition_id, 7);
                assert_ne!(expected, found);
            }
            other => panic!("Expected CorruptArchive, got: {other:?}"),
        }
        assert_eq!(map.integrity.checksum_failures.get(), 1);
        // and the loader gives up on it rather than retrying bytes that will not change
        assert_eq!(classify(&error), LoadFailure::Fatal);
        map.close_all().await.unwrap();
    });
}

/// Every record of an archive starts at a sixteen byte boundary, whatever came before it (item 228)
///
/// The records were written back to back, so a payload followed one whose end was eight past a
/// boundary and was read back at eight past one, where rkyv refuses a sixteen byte aligned
/// archive. Each record's offset and the pointer it is read back at are both checked.
#[test]
fn archive_records_start_at_a_boundary() {
    use super::map::{record_footprint, write_record, ArchiveEntry, ARCHIVE_RECORD_ALIGN};
    use futures::AsyncWriteExt;

    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (_conf, map) = archive_map(&temp_dir).await;
        let mut writer = map.get_active_writer().await.unwrap();
        let active = *map.active.borrow();
        // payloads of every length mod sixteen, short and long
        let payloads: Vec<Vec<u8>> = [12usize, 8, 24, 1, 40, 16, 7, 4100, 9]
            .iter()
            .enumerate()
            .map(|(index, len)| vec![index as u8 + 1; *len])
            .collect();
        let mut entries = Vec::new();
        for (key, payload) in payloads.iter().enumerate() {
            let offset = write_record(&mut writer, payload).await.unwrap();
            // the payload sits at a boundary of the file
            assert_eq!(offset % ARCHIVE_RECORD_ALIGN, 0, "record {key} at {offset}");
            entries.push(ArchiveEntry {
                key: key as u64,
                archive: active,
                offset,
                size: payload.len(),
            });
        }
        writer.sync().await.unwrap();
        writer.close().await.unwrap();
        // each record reads back verified, at a boundary of the buffer it was read into
        for (entry, payload) in entries.iter().zip(&payloads) {
            map.set_partition(entry.key, *entry, None);
            let read = map.read_record(entry).await.unwrap();
            assert_eq!(&read[..], &payload[..]);
            assert_eq!(read.as_ptr() as usize % ARCHIVE_RECORD_ALIGN as usize, 0);
        }
        // and the bytes counted against the archive are the records' footprints
        let counted = map.archive_bytes_by_pass().await.unwrap();
        let footprints: u64 = payloads.iter().map(|payload| record_footprint(payload.len())).sum();
        assert_eq!(counted.get(&active).copied(), Some(footprints));
        map.close_all().await.unwrap();
    });
}

/// An archive from before checksums reads as it always did, and every read of it is counted
///
/// A format 1 archive has no header and `[size][payload]` records. Nothing in it can be
/// verified, so the read is served as it was before F44 and counted as unverified, which is
/// what the integrity report shows an operator whose archives have not all been rewritten yet.
#[test]
fn a_format_1_archive_reads_unverified_and_is_counted() {
    use super::map::ArchiveFormat;

    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        // lay a format 1 archive down by hand: one record, no header, no checksum
        let old = Uuid::new_v4();
        let payload: Vec<u8> = (0..512u32).map(|i| (i % 13) as u8).collect();
        let mut bytes = payload.len().to_le_bytes().to_vec();
        bytes.extend_from_slice(&payload);
        let path = conf.get_archive_path("TestRecord").join(old.to_string());
        std::fs::write(&path, &bytes).unwrap();
        map.all_archives.borrow_mut().insert(old);
        let entry = super::map::ArchiveEntry {
            key: 3,
            archive: old,
            offset: 8,
            size: payload.len(),
        };
        map.set_partition(3, entry, None);
        // opening it decides its format from its first bytes
        let handle = map.get_archive(&old).await.unwrap();
        assert_eq!(handle.format(), ArchiveFormat::Unverified);
        handle.release().await.unwrap();
        // the record reads as it was written, and the read is counted as one nothing verified
        let read = map.read_record(&entry).await.unwrap();
        assert_eq!(&read[..], &payload[..]);
        assert_eq!(map.integrity.unverified_reads.get(), 1);
        assert_eq!(map.integrity.checksum_failures.get(), 0);
        // a walk's read of it is not verified either, so every look at it validates it (O225)
        let shared = map.read_record_shared(&entry).await.unwrap();
        assert_eq!(&shared[..], &payload[..]);
        assert!(!shared.is_verified());
        assert_eq!(map.integrity.unverified_reads.get(), 2);
        // a flipped byte in it is not caught here, which is the whole reason format 2 exists
        map.close_all().await.unwrap();
    });
}

/// A walk's read of a checksummed record, alone or in a run, hands it back verified, so a look at it
/// reads it with no validation
/// ([O225](../../../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
#[test]
fn a_format_2_shared_read_is_verified() {
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (_conf, map) = archive_map(&temp_dir).await;
        let entry = one_record(&map, None).await;
        // a read of it alone, verified against its checksum
        let alone = map.read_record_shared(&entry).await.unwrap();
        assert!(alone.is_verified());
        // and a read of it in a run
        let archive = map.get_archive(&entry.archive).await.unwrap();
        let run = map.read_run_shared(&archive, &[entry]).await.unwrap();
        archive.release().await.unwrap();
        assert_eq!(run.len(), 1);
        assert!(run.into_iter().all(|read| read.unwrap().is_verified()));
        assert_eq!(map.integrity.unverified_reads.get(), 0);
        map.close_all().await.unwrap();
    });
}

/// A torn record - one the read comes back short on - is corruption too
#[test]
fn a_torn_record_is_refused() {
    use super::map::write_record;
    use futures::AsyncWriteExt;

    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        let mut writer = map.get_active_writer().await.unwrap();
        let active = *map.active.borrow();
        let payload = vec![9u8; 2048];
        let offset = write_record(&mut writer, &payload).await.unwrap();
        writer.sync().await.unwrap();
        writer.close().await.unwrap();
        // point an entry past the end of what was written, which is what a record whose
        // tail was never flushed looks like from the map's side
        let entry = super::map::ArchiveEntry {
            key: 1,
            archive: active,
            offset,
            size: payload.len() + 8192,
        };
        // close the cached handle so the file size is what is on disk
        map.close_all().await.unwrap();
        let _ = conf;
        let error = map
            .read_record(&entry)
            .await
            .expect_err("a short read was served");
        assert!(
            matches!(error, ServerError::Shoal(ShoalError::CorruptArchive { .. })),
            "{error:?}"
        );
        assert_eq!(map.integrity.checksum_failures.get(), 1);
        map.close_all().await.unwrap();
    });
}

// ========================================================================
// Tablet bytes (F46)
// ========================================================================

/// The bytes and partitions per tablet follow the map: an insert counts, a replacement
/// recounts, a removal uncounts, and a map saved and reopened counts the same
///
/// What a shard's report weighs a group by
/// ([F46](../../../../../docs/src/features/capacity-rebalancing.md)).
#[test]
fn tablet_bytes_follow_the_map() {
    use super::map::{ArchiveEntry, ChainEntry};
    use crate::server::ring::Ring;
    use std::collections::HashMap;
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        // what the map holds for each key, which every change names as the chain it replaces
        let mut held: HashMap<u64, ChainEntry> = HashMap::new();
        let chain = |entry: ArchiveEntry| ChainEntry {
            base: entry,
            pieces: Vec::new(),
            fragments: Vec::new(),
            fields: None,
            rows: None,
        };
        let archive = Uuid::new_v4();
        // nothing archived is nothing held
        let empty = map.tablet_bytes();
        assert_eq!(empty.len(), crate::server::ring::TABLET_COUNT);
        assert!(empty.iter().all(|bytes| *bytes == 0));
        // two partitions of one tablet and one of another: a tablet is the key's high bits
        let (a, b) = (7u64, 7u64 + (1 << 20));
        let c = 9u64 | (1 << 63);
        assert_eq!(Ring::tablet_of(a), Ring::tablet_of(b));
        assert_ne!(Ring::tablet_of(a), Ring::tablet_of(c));
        let entry = ArchiveEntry {
            key: a,
            archive,
            offset: 0,
            size: 100,
        };
        map.set_partition(a, entry, held.get(&a));
        held.insert(a, chain(entry));
        let entry = ArchiveEntry {
            key: b,
            archive,
            offset: 100,
            size: 50,
        };
        map.set_partition(b, entry, held.get(&b));
        held.insert(b, chain(entry));
        let entry = ArchiveEntry {
            key: c,
            archive,
            offset: 150,
            size: 30,
        };
        map.set_partition(c, entry, held.get(&c));
        held.insert(c, chain(entry));
        let bytes = map.tablet_bytes();
        assert_eq!(bytes[Ring::tablet_of(a)], 150);
        assert_eq!(bytes[Ring::tablet_of(c)], 30);
        assert_eq!(bytes.iter().sum::<u64>(), 180);
        // and each partition is counted once onto its tablet (F52)
        let usage = map.tablet_usage();
        assert_eq!(usage.bytes, bytes);
        assert_eq!(usage.partitions[Ring::tablet_of(a)], 2);
        assert_eq!(usage.partitions[Ring::tablet_of(c)], 1);
        assert_eq!(usage.partitions.iter().sum::<u64>(), 3);
        // a replacement recounts, a removal uncounts
        let entry = ArchiveEntry {
            key: a,
            archive,
            offset: 200,
            size: 10,
        };
        map.set_partition(a, entry, held.get(&a));
        held.insert(a, chain(entry));
        map.remove_partition(c, held.get(&c));
        held.remove(&c);
        let bytes = map.tablet_bytes();
        assert_eq!(bytes[Ring::tablet_of(a)], 60);
        assert_eq!(bytes[Ring::tablet_of(c)], 0);
        // a replacement is still one partition, and a removal is none
        let usage = map.tablet_usage();
        assert_eq!(usage.partitions[Ring::tablet_of(a)], 2);
        assert_eq!(usage.partitions[Ring::tablet_of(c)], 0);
        // committed and reopened, the count is the map's; a commit is followed by a fresh
        // intent log, which the writer would have opened by now on a live table
        std::fs::write(&map.intent_path, b"").unwrap();
        map.commit().await.unwrap();
        map.close_all().await.unwrap();
        let reopened = ArchiveMap::new("shard-0", "TestRecord", &conf)
            .await
            .unwrap();
        assert_eq!(reopened.tablet_bytes(), bytes);
        assert_eq!(reopened.tablet_usage(), usage);
        // the counters equal a pass over the map through a churn of inserts, replacements of a
        // partition onto another tablet's neighbour, and removals, including of keys never set
        // ([O57](../../../../../../docs/src/appendix/optimizations.md#o57-tablet-bytes-are-rescanned-from-the-whole-archive-map-on-every-report))
        // ... and across the runs the map is paged into, committed every few hundred changes
        for round in 0..2000u64 {
            let key = (round % 97).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            match round % 3 {
                0 | 1 => {
                    let entry = ArchiveEntry {
                        key,
                        archive,
                        offset: round,
                        size: usize::try_from(round % 13 + 1).unwrap(),
                    };
                    reopened.set_partition(key, entry, held.get(&key));
                    held.insert(key, chain(entry));
                }
                _ => {
                    let gone = key ^ (round & 1);
                    reopened.remove_partition(gone, held.get(&gone));
                    held.remove(&gone);
                }
            }
            if round % 300 == 299 {
                reopened.commit().await.unwrap();
            }
        }
        assert_eq!(
            reopened.tablet_usage(),
            reopened.tablet_usage_by_pass().await.unwrap()
        );
        assert_eq!(
            reopened.archive_bytes(),
            reopened.archive_bytes_by_pass().await.unwrap()
        );
        reopened.close_all().await.unwrap();
    });
}

/// A fully live archive of short records is not judged under half live (item 179)
///
/// An archive pass copies every archive whose live bytes are under half its file. The live
/// bytes were counted as the records' payloads alone, and the file holds each record's sixteen
/// byte prefix and the archive's header as well, so an archive of records of sixteen bytes or
/// fewer read as half dead with nothing dead in it and was copied by every pass
/// ([Resolved #179](../../../../../../docs/src/appendix/resolved/archive-usage-prefix.md)).
#[test]
fn a_fully_live_archive_of_short_records_is_not_under_half_live() {
    use super::map::{write_record, ArchiveEntry};
    use futures::AsyncWriteExt;
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        let mut writer = map.get_active_writer().await.unwrap();
        let active = *map.active.borrow();
        // a thousand twelve byte records, every one of them live
        for key in 0..1000u64 {
            let payload = key.to_le_bytes().repeat(2)[..12].to_vec();
            let offset = write_record(&mut writer, &payload).await.unwrap();
            map.set_partition(
                key,
                ArchiveEntry {
                    key,
                    archive: active,
                    offset,
                    size: payload.len(),
                },
                None,
            );
        }
        writer.sync().await.unwrap();
        writer.close().await.unwrap();
        let size = std::fs::metadata(conf.get_archive_path("TestRecord").join(active.to_string()))
            .unwrap()
            .len();
        // what the pass weighs the archive by, against the half it copies under
        let used = map
            .sort_by_load()
            .sorted
            .iter()
            .find(|(_, archives)| archives.contains(&active))
            .map(|(used, _)| *used)
            .unwrap();
        assert!(
            used as f64 > size as f64 * 0.50,
            "a fully live archive of {size} bytes was weighed at {used}"
        );
    });
}

// ========================================================================
// A walk's view of the archive map (F87)
// ========================================================================

/// A map entry for a key, pointing at nothing a test reads
///
/// # Arguments
///
/// * `key` - The partition's key
/// * `archive` - The archive it names
fn walk_entry(key: u64, archive: Uuid) -> super::map::ArchiveEntry {
    super::map::ArchiveEntry {
        key,
        archive,
        offset: 0,
        size: 64,
    }
}

/// Every key a scan hands out, in the order it hands them out
///
/// # Arguments
///
/// * `scan` - The scan
async fn scanned(mut scan: super::index::Scan) -> Vec<u64> {
    let mut keys = Vec::new();
    while let Some((key, _)) = scan.next().await.unwrap() {
        keys.push(key);
    }
    keys
}

/// A range scan hands out the live keys of its range, from the delta and the runs, in order
///
/// A walk's page reads the map through `scan_range`; a key outside the range, or a removal, would
/// put a partition on a page that is not the range's, or one that was deleted.
#[test]
fn a_range_scan_returns_only_its_range() {
    use crate::shared::placement::tablet_range;
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (_, map) = archive_map(&temp_dir).await;
        let archive = Uuid::new_v4();
        // keys at both ends of tablet 1 and inside it, and its neighbours' nearest keys
        let (low, high) = tablet_range(1);
        let inside = [low, low + 7, low + (1 << 40), high];
        let outside = [low - 1, high + 1, 0, u64::MAX];
        // half of them in a run, half in the delta, so the scan merges both
        for key in inside.iter().take(2).chain(outside.iter().take(2)) {
            map.set_partition(*key, walk_entry(*key, archive), None);
        }
        std::fs::write(&map.intent_path, b"").unwrap();
        map.commit().await.unwrap();
        for key in inside.iter().skip(2).chain(outside.iter().skip(2)) {
            map.set_partition(*key, walk_entry(*key, archive), None);
        }
        // a key removed from the range is not handed out, wherever its entry was
        let removed = low + 9;
        map.set_partition(removed, walk_entry(removed, archive), None);
        let old = super::map::ChainEntry {
            base: walk_entry(removed, archive),
            pieces: Vec::new(),
            fragments: Vec::new(),
            fields: None,
            rows: None,
        };
        map.remove_partition(removed, Some(&old));
        // the range's keys alone, ascending
        assert_eq!(scanned(map.scan_range(low, high)).await, inside.to_vec());
        // and a sub-range of it, a placement group's, holds only its own
        assert_eq!(
            scanned(map.scan_range(low + 1, low + (1 << 40))).await,
            vec![low + 7, low + (1 << 40)]
        );
        map.close_all().await.unwrap();
    });
}

/// A scan is the map as it stood when it was taken, whatever changes after
///
/// A page captures its resident partitions and takes the map's view in one step; a view that saw
/// a later change would describe another moment than the capture. Since
/// [O154](../../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop)
/// the view copies the delta and takes the runs at its start and makes its cursors over them at its
/// first read, so the commit between them also merges the run the view took into a new one and
/// removes its file: the view still reads the run as it was.
#[test]
fn a_range_scan_is_the_map_as_it_stood() {
    use crate::shared::placement::tablet_range;
    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        let archive = Uuid::new_v4();
        let (low, high) = tablet_range(5);
        let before = [low + 1, low + 2, low + 3];
        // two of them in a run of the map's, and one in its delta
        for key in &before[..2] {
            map.set_partition(*key, walk_entry(*key, archive), None);
        }
        std::fs::write(&map.intent_path, b"").unwrap();
        map.commit().await.unwrap();
        assert_eq!(map.index().run_count(), 1);
        let runs_dir = conf.get_archive_map_path("TestRecord");
        let run_files = || -> Vec<std::path::PathBuf> {
            std::fs::read_dir(&runs_dir)
                .unwrap()
                .flatten()
                .map(|entry| entry.path())
                .filter(|path| path.file_name().is_some_and(|name| name.to_string_lossy().contains(".run-")))
                .collect()
        };
        let taken = run_files();
        assert_eq!(taken.len(), 1, "the map holds runs {taken:?}");
        map.set_partition(before[2], walk_entry(before[2], archive), None);
        // the view, then a key added, one removed, and the delta flushed to a run merged with the
        // one the view took, whose file goes
        let scan = map.scan_range(low, high);
        map.set_partition(low + 4, walk_entry(low + 4, archive), None);
        let old = super::map::ChainEntry {
            base: walk_entry(low + 2, archive),
            pieces: Vec::new(),
            fragments: Vec::new(),
            fields: None,
            rows: None,
        };
        map.remove_partition(low + 2, Some(&old));
        std::fs::write(&map.intent_path, b"").unwrap();
        map.commit().await.unwrap();
        assert_eq!(map.index().run_count(), 1, "the commit's run was not merged with the view's");
        assert!(
            taken.iter().all(|path| !path.exists()),
            "the run the view took was not removed: {taken:?} beside {:?}",
            run_files()
        );
        // the view saw none of it
        assert_eq!(scanned(scan).await, before.to_vec());
        // and a view taken now sees all of it
        assert_eq!(
            scanned(map.scan_range(low, high)).await,
            vec![low + 1, low + 3, low + 4]
        );
        map.close_all().await.unwrap();
    });
}

/// A record whose archive was removed under a page is read where the map says it moved, and a
/// partition the map no longer holds is left out
///
/// An archive pass repoints what is live in an archive and then removes it, so a page whose view
/// names the old archive meets `ArchiveMissing`; that is a move, never a loss, and the page reads
/// the record where it is now.
#[test]
fn a_moved_record_is_read_where_it_moved() {
    use super::map::{write_record, ArchiveEntry, ChainEntry};
    use crate::server::tables::walk::{ArchivedWalk, PendingWalk, WalkBounds};
    use crate::shared::placement::tablet_range;
    use futures::AsyncWriteExt;
    use std::collections::VecDeque;
    use std::sync::Arc;

    LocalExecutor::default().run(async {
        let temp_dir = test_dir();
        let (conf, map) = archive_map(&temp_dir).await;
        let map = Arc::new(map);
        let (low, high) = tablet_range(3);
        let (moved, gone) = (low + 10, low + 20);
        // both partitions written into a first archive
        let first = *map.active.borrow();
        let mut writer = map.get_active_writer().await.unwrap();
        let old_payload = vec![1u8; 64];
        let at = write_record(&mut writer, &old_payload).await.unwrap();
        let gone_at = write_record(&mut writer, &old_payload).await.unwrap();
        writer.sync().await.unwrap();
        writer.close().await.unwrap();
        let old = ArchiveEntry { key: moved, archive: first, offset: at, size: 64 };
        let gone_entry = ArchiveEntry { key: gone, archive: first, offset: gone_at, size: 64 };
        map.set_partition(moved, old, None);
        map.set_partition(gone, gone_entry, None);
        // the page's view, taken while both are in the first archive
        let view = ArchivedWalk::new(map.clone(), map.scan_range(low, high));
        // an archive pass: one record rewritten into a second archive, the other partition
        // deleted, and the first archive removed
        let second = Uuid::new_v4();
        *map.active.borrow_mut() = second;
        let mut writer = map.get_active_writer().await.unwrap();
        let new_payload = vec![2u8; 64];
        let new_at = write_record(&mut writer, &new_payload).await.unwrap();
        writer.sync().await.unwrap();
        writer.close().await.unwrap();
        let new = ArchiveEntry { key: moved, archive: second, offset: new_at, size: 64 };
        let chain = |entry: ArchiveEntry| ChainEntry { base: entry, pieces: Vec::new(), fragments: Vec::new(), fields: None, rows: None };
        map.set_partition(moved, new, Some(&chain(old)));
        map.remove_partition(gone, Some(&chain(gone_entry)));
        map.remove_archive(&first).await;
        std::fs::remove_file(conf.get_archive_path("TestRecord").join(first.to_string())).unwrap();
        // the page reads the moved record where it is, and leaves the deleted one out
        let bounds = WalkBounds { tablet: 3, start: low, high, limit: 10, max_bytes: 1 << 20, plan: false, cut: false, resume: None, fields: false, keys: None, read_on: crate::server::tables::walk::ReadOn::driver(), counts: false, spec: None };
        let fold: crate::server::tables::walk::WalkFold =
            |_, archived, _| Ok(archived.map(|_| crate::server::tables::walk::Folded::AsItLies(1)));
        let pieces: crate::server::tables::walk::WalkPieces = |_, _, _, _, _| Box::pin(async { Ok(Ok(None)) });
        let page = PendingWalk::new(bounds, high, VecDeque::new(), view, fold, pieces)
            .finish(crate::server::steps::Steps::unyielding(), None, None)
            .await
            .unwrap();
        assert_eq!(page.partitions.len(), 1);
        assert_eq!(page.partitions[0].key, moved);
        assert_eq!(&page.partitions[0].bytes[..], &new_payload[..]);
        assert_eq!(page.reprobed, 2);
        assert_eq!(page.archived, 1);
        assert_eq!(page.next, None);
        map.close_all().await.unwrap();
    });
}
