//! The WAL under openraft's storage conformance suite, and the two store-level M4 rows

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io::{self, Cursor};
use std::rc::Rc;
use std::time::Duration;

use futures::{Stream, StreamExt as _};
use openraft::entry::RaftEntry as _;
use openraft::storage::{EntryResponder, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
use openraft::testing::log::StoreBuilder;
use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::type_config::TypeConfigExt as _;
use openraft::vote::RaftLeaderId as _;
use openraft::{
    AsyncRuntime as _, EntryPayload, LogId, OptionalSend, Snapshot, SnapshotMeta, StorageError,
    StoredMembership,
};

use super::frame::{Entry, LeaderId, WalLogId};
use super::{
    Checkpoint, FrameRef, GroupCheckpoint, GroupRetries, GroupStore, MemoryWal, Retries, RetriesEncoder,
    ShardWal, CHECKPOINT_FILE, RETRIES_FILE, RETRIES_MAGIC, RETRIES_NEXT_FILE,
};
use crate::server::control::runtime::GlommioRuntime;
use crate::server::replication::{
    ApplyOutcome, CommandResult, DataConfig, MachineState, Remembered, ResultKind,
};
use crate::shared::identity::{GroupId, ShardAddr, TableId};
use crate::shared::protocol::peer::{Command, RequestId};

/// A state machine that keeps everything in memory, for the suite
///
/// The suite exercises the log store and the state machine together; the real machine hands
/// entries to a shard loop that does not exist here, so this stands in for it.
#[derive(Clone, Default)]
struct MemMachine {
    /// What has been applied
    inner: Rc<RefCell<MemMachineInner>>,
}

/// The test machine's state
#[derive(Default)]
struct MemMachineInner {
    /// The last applied log id
    applied: Option<WalLogId>,
    /// The last membership applied
    membership: StoredMembershipOf<DataConfig>,
    /// The last snapshot built or installed
    snapshot: Option<SnapshotOf<DataConfig, Cursor<Vec<u8>>>>,
}

impl RaftSnapshotBuilder<DataConfig> for MemMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    /// A snapshot of where the machine stands
    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<DataConfig, Cursor<Vec<u8>>>, io::Error> {
        let mut inner = self.inner.borrow_mut();
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_log_id: inner.applied.clone(),
                last_membership: inner.membership.clone(),
            },
            snapshot: Cursor::new(Vec::new()),
        };
        inner.snapshot = Some(snapshot.clone());
        Ok(snapshot)
    }
}

impl RaftStateMachine<DataConfig> for MemMachine {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = MemMachine;

    /// What has been applied, and the membership as of then
    async fn applied_state(
        &mut self,
    ) -> Result<(Option<WalLogId>, StoredMembershipOf<DataConfig>), io::Error> {
        let inner = self.inner.borrow();
        Ok((inner.applied.clone(), inner.membership.clone()))
    }

    /// Apply every entry, answering each
    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<DataConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            let log_id = entry.log_id();
            {
                let mut inner = self.inner.borrow_mut();
                if let EntryPayload::Membership(membership) = &entry.payload {
                    inner.membership =
                        StoredMembership::new(Some(log_id.clone()), membership.clone());
                }
                inner.applied = Some(log_id);
            }
            if let Some(responder) = responder {
                responder.send(ApplyOutcome::Applied(CommandResult {
                    kind: ResultKind::Insert,
                    ok: true,
                }));
            }
        }
        Ok(())
    }

    /// The builder, which is this machine
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    /// Take a snapshot's position as the applied state
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<DataConfig>,
        snapshot: Cursor<Vec<u8>>,
    ) -> Result<(), io::Error> {
        let mut inner = self.inner.borrow_mut();
        inner.applied = meta.last_log_id.clone();
        inner.membership = meta.last_membership.clone();
        inner.snapshot = Some(Snapshot {
            meta: meta.clone(),
            snapshot,
        });
        Ok(())
    }

    /// The last snapshot
    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<DataConfig, Cursor<Vec<u8>>>>, io::Error> {
        Ok(self.inner.borrow().snapshot.clone())
    }
}

/// Builds a fresh group store over a fresh WAL, in its own temp dir, for each test of the suite
struct SharedBuilder;

impl StoreBuilder<DataConfig, GroupStore, MemMachine, tempfile::TempDir> for SharedBuilder {
    /// A fresh store, and the directory that has to outlive it
    async fn build(
        &self,
    ) -> Result<(tempfile::TempDir, GroupStore, MemMachine), StorageError<DataConfig>> {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 20, 1 << 20)
            .await
            .map_err(|error| StorageError::read(DataConfig::err_from_error(&error)))?;
        Ok((dir, wal.store(GroupId(7)), MemMachine::default()))
    }
}

/// A directory on a real filesystem, since tmpfs turns direct writes off
///
/// Under `target/`, which is never a tmpfs on the development host, so a direct segment is written
/// with `O_DIRECT` the way it is on a node.
fn disk_dir() -> tempfile::TempDir {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/wal-tests");
    std::fs::create_dir_all(&root).expect("failed to make the test root");
    tempfile::tempdir_in(root).expect("failed to build a temp dir")
}

/// What a test that runs a shared WAL on the repository's filesystem holds while it lets any
/// filesystem share flushes, and what the refusal's test holds while it lets none: the switch is
/// process wide
static SHARED_ANYWHERE: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// A shared WAL let run on the repository's filesystem, until this is dropped
struct SharedAnywhere {
    /// The switch's lock, held until the switch is turned off again
    _held: std::sync::MutexGuard<'static, ()>,
}

impl Drop for SharedAnywhere {
    /// Turn the switch off again before the lock is let go
    fn drop(&mut self) {
        crate::server::faults::share_wal_flushes_anywhere(false);
    }
}

/// Let a shared WAL run on the repository's btrfs for as long as the guard is held
fn shared_anywhere() -> SharedAnywhere {
    let held = SHARED_ANYWHERE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    crate::server::faults::share_wal_flushes_anywhere(true);
    SharedAnywhere { _held: held }
}

/// Builds a fresh group store over a WAL whose segments are written directly, in one mode
/// ([F138](../../../../docs/src/features/wal-segments-written-ahead.md))
struct DirectBuilder(super::WalMode);

impl StoreBuilder<DataConfig, GroupStore, MemMachine, tempfile::TempDir> for DirectBuilder {
    /// A fresh store in the builder's mode, and the directory that has to outlive it
    async fn build(
        &self,
    ) -> Result<(tempfile::TempDir, GroupStore, MemMachine), StorageError<DataConfig>> {
        let dir = disk_dir();
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 20, 1 << 20)
            .await
            .map_err(|error| StorageError::read(DataConfig::err_from_error(&error)))?;
        wal.set_mode(self.0)
            .map_err(|error| StorageError::read(DataConfig::err_from_error(&error)))?;
        Ok((dir, wal.store(GroupId(7)), MemMachine::default()))
    }
}

/// Builds a fresh volatile group store for each test of the suite
struct VolatileBuilder;

impl StoreBuilder<DataConfig, GroupStore, MemMachine, ()> for VolatileBuilder {
    /// A fresh store over memory
    async fn build(&self) -> Result<((), GroupStore, MemMachine), StorageError<DataConfig>> {
        Ok((
            (),
            MemoryWal::new().store(GroupId(7)),
            MemMachine::default(),
        ))
    }
}

/// The whole openraft storage conformance suite passes on the shared WAL and on the volatile log
///
/// The test [M4](../../../../docs/src/distributed/milestones.md) names for the data-plane
/// storage seam: every read after every write, membership found in the log and in the state
/// machine, truncation, purging, snapshots built and installed - over one group of a shared
/// file, and over the memory log an ephemeral table's group uses.
#[test]
fn data_store_passes_the_openraft_storage_suite() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        openraft::testing::log::Suite::test_all(SharedBuilder)
            .await
            .expect("the storage suite failed on the shared wal");
        openraft::testing::log::Suite::test_all(VolatileBuilder)
            .await
            .expect("the storage suite failed on the volatile log");
    });
}

/// The whole suite passes on a WAL whose segments are written directly into blocks written ahead,
/// each batch synced on its own file and through a flush its device's WALs share (F138)
#[test]
fn a_directly_written_wal_passes_the_openraft_storage_suite() {
    // the repository's btrfs taken for the shared mode, for this test alone
    let _anywhere = shared_anywhere();
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        openraft::testing::log::Suite::test_all(DirectBuilder(super::WalMode::Direct))
            .await
            .expect("the storage suite failed on the directly written wal");
        openraft::testing::log::Suite::test_all(DirectBuilder(super::WalMode::Shared))
            .await
            .expect("the storage suite failed on the wal with shared flushes");
    });
}

/// Append one entry and wait for it to be durable, through the callback openraft passes
///
/// # Arguments
///
/// * `store` - The group's store
/// * `index` - The entry's index
async fn append_one(store: &mut GroupStore, index: u64) {
    let (tx, rx) = DataConfig::oneshot::<Result<(), io::Error>>();
    let callback = openraft::storage::IOFlushed::<DataConfig>::signal(tx);
    store
        .append(vec![normal(index, 1500)], callback)
        .await
        .expect("failed to append");
    rx.await.expect("dropped").expect("the flush failed");
}

/// A WAL written directly reads back whole after rotations and a reopen, and turning it on over a
/// recovered segment moves appends to a new one (F138, F60's row)
///
/// Two shards' WALs on one device append across rotations with their syncs shared: every
/// completion fires, the sealed segments are cut to their frames, and a reopen replays every entry,
/// its prepared segments' zeros cut. Reopened with frames in its last segment, a WAL moves to a new
/// generation before it writes directly, and the old segment is sealed as it stands.
#[test]
fn direct_segments_share_flushes_and_recover_whole() {
    use openraft::storage::RaftLogReader as _;
    // the repository's btrfs taken for the shared mode, for this test alone
    let _anywhere = shared_anywhere();
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = disk_dir();
        let paths = [dir.path().join("wal-0"), dir.path().join("wal-1")];
        let group = GroupId(5);
        {
            // two shards' logs, small segments so they rotate
            let mut wals = Vec::new();
            for path in &paths {
                let wal = ShardWal::open(path, 64 * 1024, 4096)
                    .await
                    .expect("failed to open");
                wal.set_mode(super::WalMode::Shared).expect("the mode was refused");
                wals.push(wal);
            }
            let mut stores: Vec<GroupStore> = wals.iter().map(|wal| wal.store(group)).collect();
            let completed = Rc::new(RefCell::new(0usize));
            for index in 1..=200u64 {
                for store in &mut stores {
                    let (tx, rx) = DataConfig::oneshot::<Result<(), io::Error>>();
                    let callback = openraft::storage::IOFlushed::<DataConfig>::signal(tx);
                    store
                        .append(vec![normal(index, 1500)], callback)
                        .await
                        .expect("failed to append");
                    let completed = completed.clone();
                    glommio::spawn_local(async move {
                        rx.await
                            .expect("the completion was dropped")
                            .expect("the flush failed");
                        *completed.borrow_mut() += 1;
                    })
                    .detach();
                }
            }
            for wal in &wals {
                wal.flush().await.expect("failed to flush");
            }
            assert_eq!(*completed.borrow(), 400);
            // the sealed segments hold their frames and nothing after them
            for (wal, path) in wals.iter().zip(&paths) {
                let segments = wal.segments();
                let sealed: Vec<_> = segments.iter().filter(|segment| segment.sealed).collect();
                assert!(sealed.len() >= 3, "{segments:?}");
                for segment in sealed {
                    let file = path.join(super::segment_name(segment.generation));
                    let length = std::fs::metadata(&file).expect("a sealed segment").len();
                    assert_eq!(length, segment.bytes, "{segment:?}");
                }
            }
            for wal in wals {
                wal.close().await.expect("failed to close");
            }
        }
        // reopened, every entry reads back, and a directly written WAL rotates off its last segment
        // before it appends
        for path in &paths {
            let wal = ShardWal::open(path, 64 * 1024, 4096)
                .await
                .expect("failed to reopen");
            // the last segment on disk is the prepared one the writer never reached, empty
            let before = wal.active_generation();
            wal.set_mode(super::WalMode::Shared).expect("the mode was refused");
            assert_eq!(wal.active_generation(), before);
            let mut store = wal.store(group);
            for index in 1..=200u64 {
                let entries = store
                    .try_get_log_entries(index..=index)
                    .await
                    .expect("failed to read");
                assert_eq!(entries.len(), 1, "{index}");
                match &entries[0].payload {
                    EntryPayload::Normal(command) => {
                        assert_eq!(command.payload, vec![index as u8; 1500]);
                    }
                    other => panic!("not a normal entry: {other:?}"),
                }
            }
            // and appends after the reopen are durable and read back too
            append_one(&mut store, 201).await;
            let entries = store
                .try_get_log_entries(201..=201)
                .await
                .expect("failed to read");
            assert_eq!(entries.len(), 1);
            wal.close().await.expect("failed to close");
        }
        // a WAL written buffered, reopened with frames in its last segment, moves to a new
        // generation before it writes directly, and the old one is sealed as it stands
        let path = dir.path().join("wal-buffered");
        {
            let wal = ShardWal::open(&path, 64 * 1024, 4096)
                .await
                .expect("failed to open");
            let mut store = wal.store(group);
            append_one(&mut store, 1).await;
            wal.close().await.expect("failed to close");
        }
        let wal = ShardWal::open(&path, 64 * 1024, 4096)
            .await
            .expect("failed to reopen");
        let before = wal.active_generation();
        wal.set_mode(super::WalMode::Shared).expect("the mode was refused");
        assert_eq!(wal.active_generation(), before + 1);
        let mut store = wal.store(group);
        append_one(&mut store, 2).await;
        let entries = store
            .try_get_log_entries(1..=2)
            .await
            .expect("failed to read");
        assert_eq!(entries.len(), 2);
        let segments = wal.segments();
        assert!(
            segments
                .iter()
                .any(|segment| segment.generation == before && segment.sealed),
            "{segments:?}"
        );
        wal.close().await.expect("failed to close");
    });
}

/// A directly written WAL left without its close keeps every entry it made durable: its active
/// segment's zeros past the last frame are cut at the next open as a prepared segment's unused
/// blocks, and appends go on in a new generation (F138)
#[test]
fn a_direct_wal_left_unclosed_recovers_every_durable_entry() {
    use openraft::storage::RaftLogReader as _;
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = disk_dir();
        let path = dir.path().join("wal");
        let group = GroupId(9);
        {
            // a segment large enough that nothing rotates, written directly, never closed
            let wal = ShardWal::open(&path, 1 << 20, 4096).await.expect("failed to open");
            wal.set_mode(super::WalMode::Direct).expect("the mode was refused");
            let mut store = wal.store(group);
            for index in 1..=40u64 {
                append_one(&mut store, index).await;
            }
            // the active segment holds its prepared zeros past the frames
            let active = path.join(super::segment_name(wal.active_generation()));
            let length = std::fs::metadata(&active).expect("the active segment").len();
            assert!(length >= (1 << 20) + super::direct::SEGMENT_SLACK, "{length}");
            // dropped as a crash drops it: the writer let go with no close
            drop(store);
            drop(wal);
        }
        let wal = ShardWal::open(&path, 1 << 20, 4096).await.expect("failed to reopen");
        // every segment cut to its frames: the written one's zeros, and the next generation the
        // writer prepared ahead and never reached, empty
        let segments = wal.segments();
        for segment in &segments {
            let file = path.join(super::segment_name(segment.generation));
            assert_eq!(std::fs::metadata(&file).expect("a segment").len(), segment.bytes, "{segments:?}");
        }
        assert!(segments.iter().any(|segment| segment.bytes > 0), "{segments:?}");
        // the last is the prepared one, so a direct mode appends to it with no rotation
        let generation = wal.active_generation();
        assert!(segments.iter().any(|segment| segment.generation == generation && segment.bytes == 0));
        wal.set_mode(super::WalMode::Direct).expect("the mode was refused");
        assert_eq!(wal.active_generation(), generation);
        let mut store = wal.store(group);
        let entries = store.try_get_log_entries(1..=40).await.expect("failed to read");
        assert_eq!(entries.len(), 40);
        append_one(&mut store, 41).await;
        assert_eq!(store.try_get_log_entries(41..=41).await.expect("failed to read").len(), 1);
        wal.close().await.expect("failed to close");
    });
}

/// A shared WAL is refused on a filesystem that may not overwrite a written block in place, by
/// name, and its mode is left as it was; direct and buffered are taken there (F138)
///
/// tmpfs stands in for btrfs and ZFS: on any of them another file's flush would not commit where a
/// write went, so a write it covered could be lost.
#[test]
fn a_shared_wal_is_refused_where_blocks_are_not_overwritten_in_place() {
    // the switch held off while this test reads the refusal
    let _off = SHARED_ANYWHERE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    crate::server::faults::share_wal_flushes_anywhere(false);
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir_in("/dev/shm").expect("a tmpfs dir");
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 20, 4096)
            .await
            .expect("failed to open");
        let refused = wal
            .set_mode(super::WalMode::Shared)
            .expect_err("a shared wal was taken on tmpfs");
        assert!(refused.to_string().contains("XFS or ext4"), "{refused}");
        assert_eq!(wal.mode(), super::WalMode::Buffered);
        // the modes that sync their own file are taken anywhere
        wal.set_mode(super::WalMode::Direct).expect("direct was refused");
        assert_eq!(wal.mode(), super::WalMode::Direct);
        wal.set_mode(super::WalMode::Buffered).expect("buffered was refused");
        // and the test switch takes it
        crate::server::faults::share_wal_flushes_anywhere(true);
        wal.set_mode(super::WalMode::Shared).expect("the switch did not take it");
        crate::server::faults::share_wal_flushes_anywhere(false);
        wal.close().await.expect("failed to close");
    });
}

/// A log id under a fixed leader
pub(crate) fn log_id(term: u64, index: u64) -> WalLogId {
    LogId::new(LeaderId::new(term, ShardAddr::from(1)), index)
}

/// A normal entry carrying a command of some size
pub(crate) fn normal(index: u64, size: usize) -> Entry {
    Entry::new_normal(
        log_id(1, index),
        Command {
            table: TableId::of("Row"),
            tablet: 0,
            request: RequestId {
                bundle: [0u8; 16],
                index,
            },
            payload: vec![index as u8; size],
        },
    )
}

/// Append entries to a store and wait for them to be durable
pub(crate) async fn append_durably(store: &mut GroupStore, entries: Vec<Entry>) {
    use openraft::storage::RaftLogStorageExt as _;
    store
        .blocking_append(entries)
        .await
        .expect("failed to append");
}

/// The index of retained entries is counted, and grows with what the groups hold (item 196)
///
/// Nothing counted it, and a heap profile of a loaded lab node found half a gibibyte of it.
#[test]
fn the_entry_index_is_counted_as_it_grows() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 30, 2048)
            .await
            .expect("failed to open");
        assert_eq!(wal.index_bytes(), 0);
        // two groups' entries, and each is counted
        let mut first = wal.store(GroupId(1));
        append_durably(&mut first, (1..=10).map(|index| normal(index, 50)).collect()).await;
        let ten = wal.index_bytes();
        assert!(ten > 0);
        let mut second = wal.store(GroupId(2));
        append_durably(&mut second, (1..=10).map(|index| normal(index, 50)).collect()).await;
        assert_eq!(wal.index_bytes(), 2 * ten);
        wal.close().await.expect("failed to close");
    });
}

/// Every batch the WAL writes and syncs is counted as Standard I/O on its device, in its shard's
/// slot, in flight only while the batch is written and synced, so a scan's Bulk reads of the device
/// give way to it ([F175](../../../../docs/src/features/latency-levels-at-a-device.md))
#[test]
fn a_wal_batch_is_standard_io_on_its_device() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 30, 2048)
            .await
            .expect("failed to open");
        // a device's pace with two shards' slots, this WAL counted in the second
        let pace = std::sync::Arc::new(
            crate::server::scans::TablePace::new(7, 2, 1 << 30, 1 << 30, Duration::from_millis(75), 16)
                .with_gate(Duration::from_millis(5)),
        );
        wal.set_pace(pace.clone(), 1);
        // ten durable appends, each batch counted at Standard and none at any other level
        let mut store = wal.store(GroupId(1));
        for index in 1..=10 {
            append_durably(&mut store, vec![normal(index, 50)]).await;
        }
        let standard = pace.counted(crate::shared::levels::LatencyLevel::Standard);
        assert!((1..=10).contains(&standard), "ten appends were counted as {standard} batches");
        assert_eq!(pace.counted(crate::shared::levels::LatencyLevel::Bulk), 0);
        assert_eq!(pace.counted(crate::shared::levels::LatencyLevel::Critical), 0);
        // in flight no longer, and the gate saw them end
        assert_eq!(pace.writes_in_flight(), 0);
        assert!(!pace.open(std::time::Instant::now()));
        wal.close().await.expect("failed to close");
    });
}

/// A directly written WAL's segment preparations and seals are counted as Standard I/O on its device as its batches
/// are, so a scan's Bulk reads give way to a mebibyte of zeros written ahead as they do to a batch
/// ([Resolved #521](../../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
#[test]
fn a_direct_wals_preparations_and_seals_are_standard_io() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = disk_dir();
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 20, 4096).await.expect("failed to open");
        let pace = std::sync::Arc::new(
            crate::server::scans::TablePace::new(7, 1, 1 << 30, 1 << 30, Duration::from_millis(75), 16)
                .with_gate(Duration::from_millis(5)),
        );
        wal.set_pace(pace.clone(), 0);
        wal.set_mode(super::WalMode::Direct).expect("the mode was refused");
        // durable appends on either side of a rotation, which seals one segment and opens a prepared one
        let mut store = wal.store(GroupId(1));
        for index in 1..=3 {
            append_durably(&mut store, vec![normal(index, 50)]).await;
        }
        wal.rotate();
        for index in 4..=6 {
            append_durably(&mut store, vec![normal(index, 50)]).await;
        }
        // every batch counted, and the seal and at least one preparation beside them
        let standard = pace.counted(crate::shared::levels::LatencyLevel::Standard);
        let batches = wal.synced_batches();
        assert!(standard >= batches + 2, "{standard} Standard I/Os counted for {batches} batches, a seal and a preparation");
        assert_eq!(pace.counted(crate::shared::levels::LatencyLevel::Bulk), 0);
        wal.close().await.expect("failed to close");
        // none left in flight once the preparation running ahead is done
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while pace.writes_in_flight() > 0 {
            assert!(std::time::Instant::now() < deadline, "a preparation was left counted in flight");
            glommio::timer::sleep(Duration::from_millis(5)).await;
        }
    });
}

/// A segment recovered at a restart is sealed by the first rotation, whether or not anything
/// was appended to it first (item 187)
///
/// The writer seals the segment it holds open when a batch for a newer generation arrives. After
/// a restart it holds nothing, so a rotation before the first append opened the new generation and
/// never sealed the recovered one. The sweep hands sealed segments to the compactors in order and
/// stops at the first unsealed one, so nothing on the shard was ever compacted again, and every
/// group's checkpoint stood still: the fixture's lost-response test waited a minute for a
/// checkpoint of zero to move.
#[test]
fn a_recovered_segment_is_sealed_by_a_rotation_before_any_append() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        // a run that wrote a frame into generation one and stopped
        {
            let wal = ShardWal::open(&path, 1 << 30, 2048)
                .await
                .expect("failed to open");
            let mut store = wal.store(GroupId(1));
            let (tx, rx) = DataConfig::oneshot::<Result<(), io::Error>>();
            store
                .append(
                    vec![normal(1, 100)],
                    openraft::storage::IOFlushed::<DataConfig>::signal(tx),
                )
                .await
                .expect("failed to append");
            rx.await.expect("dropped").expect("the flush failed");
            wal.close().await.expect("failed to close");
        }
        // the restart: the recovered generation is the active one, and a rotation comes first
        let wal = ShardWal::open(&path, 1 << 30, 2048)
            .await
            .expect("failed to reopen");
        assert_eq!(wal.active_generation(), 1);
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        // and something lands in the new generation, which the writer opens
        let mut store = wal.store(GroupId(1));
        let (tx, rx) = DataConfig::oneshot::<Result<(), io::Error>>();
        store
            .append(
                vec![normal(2, 100)],
                openraft::storage::IOFlushed::<DataConfig>::signal(tx),
            )
            .await
            .expect("failed to append");
        rx.await.expect("dropped").expect("the flush failed");
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating again");
        // the recovered segment is sealed, as is the one after it
        let segments = wal.segments();
        let first = segments
            .iter()
            .find(|segment| segment.generation == 1)
            .expect("the recovered segment");
        assert!(first.sealed, "the recovered segment was never sealed: {segments:?}");
        let second = segments
            .iter()
            .find(|segment| segment.generation == 2)
            .expect("the second segment");
        assert!(second.sealed, "{segments:?}");
        wal.close().await.expect("failed to close");
    });
}


/// Several forced rotations never lose a completion, and every entry reads back from its segment
///
/// Three groups append across four forced rotations. Every flush completion fires exactly once,
/// each entry's frame is located in the generation it was appended in, the sealed segments name
/// the last entry of every group in them, and reading back an entry whose frame is in a sealed
/// segment - and evicted from the cache - returns the bytes that were written
/// ([C5](../../../../docs/src/distributed/replication.md), rotation row).
#[test]
fn rotation_preserves_pending_replication_requirements() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        // a cache too small for everything, so reads have to reach the file
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 30, 2048)
            .await
            .expect("failed to open");
        let groups = [GroupId(1), GroupId(2), GroupId(3)];
        let mut stores: Vec<GroupStore> = groups.iter().map(|group| wal.store(*group)).collect();
        // count every completion as it fires
        let completed = Rc::new(RefCell::new(0usize));
        let mut expected = 0usize;
        let mut generations = Vec::new();
        for round in 1..=4u64 {
            for (at, store) in stores.iter_mut().enumerate() {
                let index = round * 10 + at as u64;
                let (tx, rx) = DataConfig::oneshot::<Result<(), io::Error>>();
                let callback = openraft::storage::IOFlushed::<DataConfig>::signal(tx);
                store
                    .append(vec![normal(index, 500)], callback)
                    .await
                    .expect("failed to append");
                expected += 1;
                let completed = completed.clone();
                glommio::spawn_local(async move {
                    rx.await
                        .expect("the completion was dropped")
                        .expect("the flush failed");
                    *completed.borrow_mut() += 1;
                })
                .detach();
                generations.push((groups[at], index, wal.active_generation()));
            }
            wal.flush().await.expect("failed to flush");
            wal.rotate();
            wal.flush().await.expect("failed to flush after rotating");
        }
        // every completion fired once
        assert_eq!(
            *completed.borrow(),
            expected,
            "a completion was lost or doubled"
        );
        // every entry's frame is in the generation it was appended in
        for (group, index, generation) in &generations {
            assert_eq!(
                wal.generation_of(*group, *index),
                Some(*generation),
                "{group}:{index}"
            );
        }
        // four sealed segments, each naming the last entry of every group in it
        let segments = wal.segments();
        let sealed: Vec<_> = segments.iter().filter(|segment| segment.sealed).collect();
        assert_eq!(sealed.len(), 4, "{segments:?}");
        for (round, segment) in sealed.iter().enumerate() {
            for (at, group) in groups.iter().enumerate() {
                let last = segment
                    .last
                    .get(group)
                    .expect("every group wrote into every segment");
                assert_eq!(last.index, (round as u64 + 1) * 10 + at as u64);
            }
        }
        // and every entry reads back whole, most of them from a sealed file, each on its own:
        // the indexes are sparse, and a read across a gap is refused as a hole
        // ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md))
        for (at, store) in stores.iter_mut().enumerate() {
            use openraft::storage::RaftLogReader as _;
            let mut entries = Vec::new();
            for round in 0..4u64 {
                let index = (round + 1) * 10 + at as u64;
                entries.extend(
                    store
                        .try_get_log_entries(index..=index)
                        .await
                        .expect("failed to read"),
                );
            }
            assert_eq!(entries.len(), 4);
            for (round, entry) in entries.iter().enumerate() {
                let index = (round as u64 + 1) * 10 + at as u64;
                assert_eq!(entry.log_id(), log_id(1, index));
                match &entry.payload {
                    EntryPayload::Normal(command) => {
                        assert_eq!(command.payload, vec![index as u8; 500])
                    }
                    other => panic!("not a normal entry: {other:?}"),
                }
            }
        }
        wal.close().await.expect("failed to close");
    });
}

/// Two interleaved groups recover independently, whatever order their completions fired in
///
/// Two groups append turn about; one group's flush completions are held back while the other's
/// fire, more is appended, the store is dropped without releasing them, and the directory is
/// reopened: each group's log is a contiguous prefix ending at its last durable entry, no frame
/// of one group appears in the other's index, and the votes come back
/// ([C5](../../../../docs/src/distributed/replication.md), stream row;
/// [P2](../../../../docs/src/distributed/protocol.md)).
#[test]
fn table_streams_recover_independently_without_holes() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        let (a, b) = (GroupId(11), GroupId(22));
        {
            let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
                .await
                .expect("failed to open");
            let mut store_a = wal.store(a);
            let mut store_b = wal.store(b);
            // group a's completions are held: its bytes still land, its acks do not
            wal.stall(a);
            let mut held = Vec::new();
            for index in 1..=6u64 {
                let (tx, rx) = DataConfig::oneshot::<Result<(), io::Error>>();
                store_a
                    .append(
                        vec![normal(index, 64)],
                        openraft::storage::IOFlushed::<DataConfig>::signal(tx),
                    )
                    .await
                    .expect("failed to append to a");
                held.push(rx);
                append_durably(&mut store_b, vec![normal(index, 64)]).await;
            }
            wal.flush().await.expect("failed to flush");
            // b's completions fired; a's are held
            assert_eq!(wal.held(), 6);
            for rx in &mut held {
                assert!(
                    rx.try_recv().expect("the sender is alive").is_none(),
                    "a held completion fired"
                );
            }
            // a vote per group, durable before it is answered
            store_a
                .save_vote(&openraft::vote::RaftVote::from_leader_id(
                    LeaderId::new(3, ShardAddr::from(1)),
                    false,
                ))
                .await
                .expect("failed to save a's vote");
            store_b
                .save_vote(&openraft::vote::RaftVote::from_leader_id(
                    LeaderId::new(5, ShardAddr::from(2)),
                    true,
                ))
                .await
                .expect("failed to save b's vote");
            // b truncates its tail and appends again at the same index, which supersedes
            store_b
                .truncate_after(Some(log_id(1, 4)))
                .await
                .expect("failed to truncate");
            append_durably(
                &mut store_b,
                vec![Entry::new_normal(
                    log_id(2, 5),
                    normal(5, 8).payload_command(),
                )],
            )
            .await;
            wal.close().await.expect("failed to close");
            // dropped with a's completions still held
        }
        let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to reopen");
        // each group's log is its own contiguous prefix
        assert_eq!(wal.indexes_of(a), vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(wal.indexes_of(b), vec![1, 2, 3, 4, 5]);
        let mut store_a = wal.store(a);
        let mut store_b = wal.store(b);
        {
            use openraft::storage::RaftLogReader as _;
            // a's entries are a's, b's are b's, and b's re-appended fifth is the newer one
            let entries_a = store_a
                .try_get_log_entries(..)
                .await
                .expect("failed to read a");
            assert_eq!(entries_a.len(), 6);
            assert!(entries_a
                .iter()
                .all(|entry| entry.log_id().leader_id.term == 1));
            let entries_b = store_b
                .try_get_log_entries(..)
                .await
                .expect("failed to read b");
            assert_eq!(entries_b.len(), 5);
            assert_eq!(entries_b[4].log_id(), log_id(2, 5));
            match &entries_b[4].payload {
                EntryPayload::Normal(command) => assert_eq!(command.payload.len(), 8),
                other => panic!("not a normal entry: {other:?}"),
            }
            // and the votes came back
            assert_eq!(
                store_a
                    .read_vote()
                    .await
                    .unwrap()
                    .map(|vote| vote.leader_id.term),
                Some(3)
            );
            assert_eq!(
                store_b
                    .read_vote()
                    .await
                    .unwrap()
                    .map(|vote| vote.leader_id.term),
                Some(5)
            );
        }
        let state_a = store_a.get_log_state().await.expect("a's state");
        assert_eq!(state_a.last_log_id, Some(log_id(1, 6)));
        let state_b = store_b.get_log_state().await.expect("b's state");
        assert_eq!(state_b.last_log_id, Some(log_id(2, 5)));
        wal.close().await.expect("failed to close");
    });
}

/// The checkpoint file round trips a membership keyed by shard addresses
///
/// openraft's membership carries a node map keyed by the node id, which is a shard address and
/// so no JSON key; the file spells it out as lists and rebuilds it. A checkpoint that could not
/// be written killed the shard that tried
/// ([F40](../../../../docs/src/features/replication.md)).
#[test]
fn checkpoint_file_round_trips_membership() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let membership = StoredMembership::new(
            Some(log_id(1, 0)),
            openraft::Membership::new(
                vec![members(&[1, 2, 3])],
                members(&[1, 2, 3, 4])
                    .into_iter()
                    .map(|addr| (addr, addr))
                    .collect::<std::collections::BTreeMap<_, _>>(),
            )
            .expect("a valid membership"),
        );
        let mut file = Checkpoint::default();
        file.groups.insert(
            GroupId(7).to_string(),
            GroupCheckpoint::new(Some(log_id(2, 9)), &membership),
        );
        file.write(dir.path())
            .await
            .expect("failed to write the checkpoint");
        let read = Checkpoint::read(dir.path())
            .await
            .expect("failed to read the checkpoint");
        assert_eq!(read, file);
        let point = read.get(GroupId(7)).expect("the group's checkpoint");
        assert_eq!(point.applied, Some(log_id(2, 9)));
        assert_eq!(point.membership(), membership);
    });
}

/// The retry table is written beside the checkpoint and seeds a group past the purge point
///
/// A group's retry table used to be rebuilt from the log alone, so an identity applied below
/// the checkpoint was forgotten at restart once the segment holding it was purged, and a retry
/// of it was applied as new. The sidecar carries the entries as of the checkpoint; a checkpoint
/// from before it seeds nothing, a sidecar written for another checkpoint seeds nothing, and an
/// entry above the checkpoint is left for the replay to re-derive
/// ([F42](../../../../docs/src/features/primary-failover.md)). The end to end half - restart
/// after a compaction and retry - is `lost_response_retry_returns_original_result`.
#[test]
fn retry_table_survives_the_purge_point() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let membership = StoredMembership::new(
            Some(log_id(1, 0)),
            openraft::Membership::new(
                vec![members(&[1, 2, 3])],
                members(&[1, 2, 3])
                    .into_iter()
                    .map(|addr| (addr, addr))
                    .collect::<std::collections::BTreeMap<_, _>>(),
            )
            .expect("a valid membership"),
        );
        let request = |index: u64| RequestId {
            bundle: [7; 16],
            index,
        };
        let remembered = |applied: u64, ok: bool| Remembered {
            digest: 0xfeed + applied,
            result: CommandResult {
                kind: ResultKind::Delete,
                ok,
            },
            applied,
        };
        // a machine that applied three requests, the checkpoint at the second
        let mut state = MachineState::at(None, membership.clone(), Vec::new());
        state.dedup.put(request(1), remembered(3, true));
        state.dedup.put(request(2), remembered(5, false));
        state.dedup.put(request(3), remembered(9, true));
        assert_eq!(state.retry_floor(), 3);
        let through = state.remembered_through(5);
        assert_eq!(
            through,
            vec![
                (request(1), remembered(3, true)),
                (request(2), remembered(5, false))
            ]
        );
        // the sidecar and the checkpoint that names it round trip
        let mut retries = Retries::default();
        retries.groups.insert(
            GroupId(7).to_string(),
            GroupRetries {
                retries_at: 5,
                entries: through,
                placement: Default::default(),
            },
        );
        retries
            .write(dir.path())
            .await
            .expect("failed to write the sidecar");
        let mut file = Checkpoint::default();
        file.groups.insert(
            GroupId(7).to_string(),
            GroupCheckpoint::new(Some(log_id(2, 5)), &membership).retries(5, state.retry_floor()),
        );
        file.write(dir.path())
            .await
            .expect("failed to write the checkpoint");
        let read_retries = Retries::read(dir.path())
            .await
            .expect("failed to read the sidecar");
        assert_eq!(read_retries, retries);
        let read = Checkpoint::read(dir.path())
            .await
            .expect("failed to read the checkpoint");
        assert_eq!(read, file);
        let point = read.get(GroupId(7)).expect("the group's checkpoint");
        assert_eq!((point.retries_at, point.retry_floor), (5, 3));
        // the seed is the sidecar's entries, and a machine seeded from it remembers them
        let seed = read_retries.seed_for(GroupId(7), point);
        assert_eq!(seed.len(), 2);
        let mut seeded = MachineState::at(Some(log_id(2, 5)), membership.clone(), seed);
        assert_eq!(
            seeded.dedup.get(&request(2)).copied(),
            Some(remembered(5, false))
        );
        assert_eq!(seeded.dedup.get(&request(3)), None);
        assert_eq!(seeded.retry_floor(), 3);
        // a checkpoint from before the sidecar existed - the same file without the two
        // fields - loads with zeros and seeds nothing
        let mut value = serde_json::to_value(&file).expect("a checkpoint serializes");
        let entry = value["groups"][GroupId(7).to_string()]
            .as_object_mut()
            .expect("a group's checkpoint is an object");
        entry.remove("retries_at");
        entry.remove("retry_floor");
        let old: Checkpoint = serde_json::from_value(value)
            .unwrap_or_else(|error| panic!("an M4 checkpoint no longer loads: {error}"));
        let old_point = old.get(GroupId(7)).expect("the old checkpoint");
        assert_eq!((old_point.retries_at, old_point.retry_floor), (0, 0));
        assert!(read_retries.seed_for(GroupId(7), old_point).is_empty());
        // a sidecar written for another checkpoint seeds nothing either
        let other = GroupCheckpoint::new(Some(log_id(2, 9)), &membership).retries(9, 3);
        assert!(read_retries.seed_for(GroupId(7), &other).is_empty());
        // and a missing sidecar is an empty one
        let empty = tempfile::tempdir().expect("failed to build a temp dir");
        assert_eq!(
            Retries::read(empty.path()).await.expect("failed to read"),
            Retries::default()
        );
    });
}

/// A group's placement state is kept as of its checkpoint: what was applied above it is folded in
/// only once the checkpoint passes it, the sidecar carries the checkpoint's own, and a sidecar
/// written for another checkpoint leaves the state unknown rather than at its base (F88)
#[test]
fn the_placement_state_rides_the_sidecar_as_of_its_checkpoint() {
    use crate::shared::placement_state::{PlacementCommand, PlacementState, RecordInput};
    use crate::shared::poolmap::PlacementGroup;
    use crate::shared::stripes::{StripeRow, Touch, WriteCommit};
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let membership = StoredMembership::default();
        let key = (3u64, PlacementGroup { tablet: 2, sub: 0 });
        // a write position 1 missed, applied at 4, and a move begun at 8
        let put = StripeRow::put(3, 1, 0, 3, 1 << 20, 0);
        let missed = put.commit(&WriteCommit {
            label: crate::shared::objects::Label { sequence: 1, tag: 11 },
            positions: vec![Touch::Held, Touch::Missed, Touch::Held],
            stamp: 0,
            length: 1 << 20,
            pending: None,
            changed: crate::shared::objects::ChangedUnits::units(0b111, 0, 2),
        });
        let begin = PlacementCommand::MoveBegin {
            consumer: 3,
            pg: key.1,
            id: 1,
            expect: 0,
            generation: 2,
            positions: vec![0, 1, 2],
        };
        let mut state = MachineState::at(None, membership.clone(), Vec::new());
        state.derive_placement(4, key, (1, 0), RecordInput::of(&missed), 16);
        state.apply_placement(8, &begin).expect("begins");
        // the checkpoint moves to 5: the record is folded in and the move is not
        state.checkpoint = Some(log_id(1, 5));
        state.fold_placement();
        let base = state.placement_history.base.clone();
        assert!(base.get(&key).expect("a record").missed((1, 0), 1).is_some());
        assert_eq!(base.epoch(&key), 0);
        assert_eq!(state.placement.epoch(&key), 1);
        assert_eq!(state.placement_at(8), state.placement);
        // the sidecar carries the checkpoint's own state and reads it back for that checkpoint
        let mut retries = Retries::default();
        retries.groups.insert(
            GroupId(7).to_string(),
            GroupRetries {
                retries_at: 5,
                entries: Vec::new(),
                placement: base.clone(),
            },
        );
        retries.write(dir.path()).await.expect("failed to write the sidecar");
        let read = Retries::read(dir.path()).await.expect("failed to read the sidecar");
        let point = GroupCheckpoint::new(Some(log_id(1, 5)), &membership).retries(5, 0);
        assert_eq!(read.placement_for(GroupId(7), &point), Some(base));
        // one written for another checkpoint, or none at all, says nothing
        let other = GroupCheckpoint::new(Some(log_id(1, 9)), &membership).retries(9, 0);
        assert_eq!(read.placement_for(GroupId(7), &other), None);
        assert_eq!(read.placement_for(GroupId(8), &point), None);
        // and a checkpoint from before the sidecar had nothing to keep
        let old = GroupCheckpoint::new(Some(log_id(1, 5)), &membership);
        assert_eq!(read.placement_for(GroupId(7), &old), Some(PlacementState::default()));
    });
}

/// A checkpoint write stopped at any point leaves a sidecar for the checkpoint on disk
///
/// The two files a write leaves behind at each of its points, read back by `recover`: stopped
/// before the checkpoint file, `retries.bin` still describes the checkpoint and the staged file
/// ahead of it is dropped; stopped after the checkpoint file and before the rename, the staged
/// file describes it and is settled as `retries.bin`. Before the fix the only sidecar at the
/// first point was the one ahead, and the seed was empty
/// ([Resolved #115](../../../../docs/src/appendix/resolved/retry-sidecar-crash-window.md)).
/// The end to end half is `retry_table_survives_a_crash_between_sidecar_and_checkpoint`.
#[test]
fn a_stopped_checkpoint_write_leaves_a_sidecar_for_the_checkpoint_on_disk() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let membership = StoredMembership::new(
            Some(log_id(1, 0)),
            openraft::Membership::new(
                vec![members(&[1, 2, 3])],
                members(&[1, 2, 3])
                    .into_iter()
                    .map(|addr| (addr, addr))
                    .collect::<std::collections::BTreeMap<_, _>>(),
            )
            .expect("a valid membership"),
        );
        // one remembered request per applied index
        let entry = |applied: u64| {
            (
                RequestId {
                    bundle: [9; 16],
                    index: applied,
                },
                Remembered {
                    digest: applied,
                    result: CommandResult {
                        kind: ResultKind::Delete,
                        ok: true,
                    },
                    applied,
                },
            )
        };
        // a sidecar and a checkpoint for one group at an index
        let sidecar = |at: u64, entries: Vec<(RequestId, Remembered)>| {
            let mut retries = Retries::default();
            retries.groups.insert(
                GroupId(7).to_string(),
                GroupRetries {
                    retries_at: at,
                    entries,
                    placement: Default::default(),
                },
            );
            retries
        };
        let checkpoint = |at: u64| {
            let mut file = Checkpoint::default();
            file.groups.insert(
                GroupId(7).to_string(),
                GroupCheckpoint::new(Some(log_id(2, at)), &membership).retries(at, 3),
            );
            file
        };
        let old = sidecar(5, vec![entry(3), entry(5)]);
        let new = sidecar(9, vec![entry(3), entry(5), entry(9)]);
        // stopped before the checkpoint file: the old pair and the new sidecar staged
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        old.write(dir.path()).await.expect("failed to write");
        checkpoint(5)
            .write(dir.path())
            .await
            .expect("failed to write");
        new.stage(dir.path()).await.expect("failed to stage");
        let point = Checkpoint::read(dir.path()).await.expect("failed to read");
        let recovered = Retries::recover(dir.path(), &point)
            .await
            .expect("failed to recover");
        let seed = recovered.seed_for(GroupId(7), point.get(GroupId(7)).expect("a group"));
        assert_eq!(
            seed,
            vec![entry(3), entry(5)],
            "the checkpoint on disk lost its seed"
        );
        assert!(!dir.path().join(RETRIES_NEXT_FILE).exists());
        assert_eq!(
            Retries::read(dir.path()).await.expect("failed to read"),
            old
        );
        // stopped after the checkpoint file and before the rename: the staged file is the one
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        old.write(dir.path()).await.expect("failed to write");
        new.stage(dir.path()).await.expect("failed to stage");
        checkpoint(9)
            .write(dir.path())
            .await
            .expect("failed to write");
        let point = Checkpoint::read(dir.path()).await.expect("failed to read");
        let recovered = Retries::recover(dir.path(), &point)
            .await
            .expect("failed to recover");
        let seed = recovered.seed_for(GroupId(7), point.get(GroupId(7)).expect("a group"));
        assert_eq!(seed, vec![entry(3), entry(5), entry(9)]);
        assert!(!dir.path().join(RETRIES_NEXT_FILE).exists());
        assert_eq!(
            Retries::read(dir.path()).await.expect("failed to read"),
            new
        );
        // finished: promoted, and nothing staged is left
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        old.write(dir.path()).await.expect("failed to write");
        new.stage(dir.path()).await.expect("failed to stage");
        checkpoint(9)
            .write(dir.path())
            .await
            .expect("failed to write");
        Retries::promote(dir.path())
            .await
            .expect("failed to promote");
        assert!(!dir.path().join(RETRIES_NEXT_FILE).exists());
        assert!(dir.path().join(RETRIES_FILE).exists());
        let point = Checkpoint::read(dir.path()).await.expect("failed to read");
        assert_eq!(
            Retries::recover(dir.path(), &point)
                .await
                .expect("failed to recover"),
            new
        );
    });
}

/// A frame its group's apply refused for its placement claim is never handed to a compactor,
/// which would judge only its row's condition and fold the row the group never committed; the
/// mark is the index's alone, so a reopened index hands it again until the replay marks it again
/// (F88)
#[test]
fn an_excluded_frame_is_never_handed_to_a_compactor() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        let group = GroupId(4);
        let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        let mut store = wal.store(group);
        append_durably(&mut store, (1..=3).map(|index| normal(index, 64)).collect()).await;
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        let handed = |wal: &ShardWal| -> Vec<u64> {
            wal.frames_in(1, &[(group, 0)])
                .iter()
                .map(|frame| frame.index)
                .collect()
        };
        assert_eq!(handed(&wal), vec![1, 2, 3]);
        // the second was refused at apply
        wal.exclude(group, 2);
        assert_eq!(handed(&wal), vec![1, 3], "an excluded frame was handed");
        // a reopened index knows nothing of the mark, which the replay's apply makes again
        drop(store);
        wal.close().await.expect("failed to close");
        let reopened = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to reopen");
        assert_eq!(handed(&reopened), vec![1, 2, 3]);
        reopened.exclude(group, 2);
        assert_eq!(handed(&reopened), vec![1, 3]);
    });
}

/// A frame at or below a group's checkpoint is never handed to a compactor again, across a reopen
///
/// One group appends across two forced rotations. Asked for the frames of the first segment
/// with the checkpoint at its second entry, the store names only the third; with the
/// checkpoint at the last entry of the second segment it names nothing there; and the same
/// holds once the directory is reopened, when every sealed segment looks unhanded and the
/// index has been rebuilt from the files
/// ([Resolved #104](../../../../docs/src/appendix/resolved/segments-recompacted-after-restart.md)).
#[test]
fn frames_at_or_below_the_checkpoint_are_not_handed_again() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        let group = GroupId(4);
        let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        let mut store = wal.store(group);
        // three entries in the first segment, three in the second
        append_durably(&mut store, (1..=3).map(|index| normal(index, 64)).collect()).await;
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        append_durably(&mut store, (4..=6).map(|index| normal(index, 64)).collect()).await;
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        // the judgement, on the live index and again on one rebuilt from the files
        let judge = |wal: &ShardWal| {
            let indexes = |generation: u64, since: u64| -> Vec<u64> {
                wal.frames_in(generation, &[(group, since)])
                    .iter()
                    .map(|frame| frame.index)
                    .collect()
            };
            assert_eq!(
                indexes(1, 0),
                vec![1, 2, 3],
                "nothing checkpointed: every frame is handed"
            );
            assert_eq!(
                indexes(1, 2),
                vec![3],
                "the checkpoint at two leaves the third"
            );
            assert_eq!(
                indexes(1, 3),
                Vec::<u64>::new(),
                "a segment below the checkpoint hands nothing"
            );
            assert_eq!(
                indexes(2, 3),
                vec![4, 5, 6],
                "the next segment is whole above it"
            );
            assert_eq!(
                indexes(2, 6),
                Vec::<u64>::new(),
                "and nothing once the checkpoint passed it"
            );
            // the sealed segments know their size, which the retention budget reads
            let sealed: Vec<_> = wal
                .segments()
                .into_iter()
                .filter(|segment| segment.sealed)
                .collect();
            assert_eq!(sealed.len(), 2);
            assert!(sealed.iter().all(|segment| segment.bytes > 0), "{sealed:?}");
        };
        judge(&wal);
        wal.close().await.expect("failed to close");
        let reopened = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to reopen");
        judge(&reopened);
        reopened.close().await.expect("failed to close");
    });
}

/// Walk a group's frames in a segment a step at a time, as a hand-off does
///
/// Returns the frames found and how many steps the walk took.
///
/// # Arguments
///
/// * `wal` - The WAL
/// * `generation` - The segment
/// * `group` - The group
/// * `since` - The index its archives are complete to
/// * `budget` - How many entries a step may visit
fn walk_in_steps(
    wal: &ShardWal,
    generation: u64,
    group: GroupId,
    since: u64,
    budget: usize,
) -> (Vec<FrameRef>, usize) {
    // the group's last entry in the segment ends its walk
    let through = wal
        .segment_last(generation, group)
        .expect("the segment holds the group")
        .index;
    let mut frames = Vec::new();
    let mut after = since;
    let mut steps = 0;
    loop {
        // a fresh budget each step, resumed where the last stopped
        steps += 1;
        let mut left = budget;
        match wal.frames_step(generation, group, after, through, &mut left, &mut frames) {
            Some(resume) => after = resume,
            None => return (frames, steps),
        }
    }
}

/// A segment's frames found a step at a time are those found whole, in index order, at any budget
///
/// Two groups append into the first segment, blanks among one's commands, and one appends again
/// into the second. Walked in steps of one, two, three and seven entries, each group's frames in
/// the first segment are the commands an unbounded walk finds, in index order, and a blank is
/// visited but never handed (O200).
#[test]
fn a_segments_frames_found_in_steps_are_those_found_whole() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        let (first, second) = (GroupId(4), GroupId(9));
        let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        let mut one = wal.store(first);
        let mut two = wal.store(second);
        // the first group's ten entries, every third a blank, and the second's six commands
        let entries: Vec<Entry> = (1..=10)
            .map(|index| {
                if index % 3 == 0 {
                    Entry::new_blank(log_id(1, index))
                } else {
                    normal(index, 48)
                }
            })
            .collect();
        append_durably(&mut one, entries).await;
        append_durably(&mut two, (1..=6).map(|index| normal(index, 48)).collect()).await;
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        // five more of the first group's in the second segment, which no walk of the first visits
        append_durably(&mut one, (11..=15).map(|index| normal(index, 48)).collect()).await;
        wal.flush().await.expect("failed to flush");
        let indexes = |frames: &[FrameRef]| frames.iter().map(|frame| frame.index).collect::<Vec<_>>();
        let whole_first = wal.frames_in(1, &[(first, 0)]);
        let whole_second = wal.frames_in(1, &[(second, 0)]);
        assert_eq!(indexes(&whole_first), vec![1, 2, 4, 5, 7, 8, 10]);
        assert_eq!(indexes(&whole_second), vec![1, 2, 3, 4, 5, 6]);
        for budget in [1, 2, 3, 7] {
            // each group's walk in steps finds what the whole walk found
            let (found, steps) = walk_in_steps(&wal, 1, first, 0, budget);
            assert_eq!(found, whole_first, "steps of {budget} found other frames");
            assert!(
                steps >= 10usize.div_ceil(budget),
                "ten entries walked in {steps} steps of {budget}"
            );
            let (found, _) = walk_in_steps(&wal, 1, second, 0, budget);
            assert_eq!(found, whole_second, "steps of {budget} found other frames");
            // and above a checkpoint, only the frames past it
            let (found, _) = walk_in_steps(&wal, 1, first, 5, budget);
            assert_eq!(indexes(&found), vec![7, 8, 10]);
        }
        wal.close().await.expect("failed to close");
    });
}

/// A segment's walk visits no entry past the group's last in it, whatever the later segments hold
///
/// A group appends four entries into the first segment, five into the second, and three into the
/// active one. A whole walk of the first segment spends four entries of its budget, and one of the
/// second from its checkpoint five, where the walk to the log's end that O200 replaced visited every
/// later segment's entries too.
#[test]
fn a_segments_walk_stops_at_its_last_entry() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        let group = GroupId(4);
        let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        let mut store = wal.store(group);
        // four entries, five, then three in the active segment
        append_durably(&mut store, (1..=4).map(|index| normal(index, 64)).collect()).await;
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        append_durably(&mut store, (5..=9).map(|index| normal(index, 64)).collect()).await;
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        append_durably(&mut store, (10..=12).map(|index| normal(index, 64)).collect()).await;
        wal.flush().await.expect("failed to flush");
        // what one unbounded step of a segment's walk spends, from a checkpoint
        let spent = |generation: u64, since: u64| -> (usize, Vec<u64>) {
            let through = wal
                .segment_last(generation, group)
                .expect("the segment holds the group")
                .index;
            let mut budget = usize::MAX;
            let mut frames = Vec::new();
            let resumed = wal.frames_step(generation, group, since, through, &mut budget, &mut frames);
            assert_eq!(resumed, None, "an unbounded step left the walk unfinished");
            (usize::MAX - budget, frames.iter().map(|frame| frame.index).collect())
        };
        assert_eq!(spent(1, 0), (4, vec![1, 2, 3, 4]));
        assert_eq!(spent(1, 2), (2, vec![3, 4]));
        assert_eq!(spent(2, 4), (5, vec![5, 6, 7, 8, 9]));
        // a checkpoint behind the segment is walked from, up to the segment's last entry alone
        assert_eq!(spent(2, 0), (9, vec![5, 6, 7, 8, 9]));
        // and a walk past the segment's last entry has nothing to do
        assert_eq!(spent(2, 9), (0, vec![]));
        assert_eq!(wal.segment_last(2, GroupId(7)), None, "a group the segment never held");
        wal.close().await.expect("failed to close");
    });
}

/// A group's vote, committed and purged markers survive the deletion of the segment they were written in
///
/// A group appends, votes, records a commit and purges, all into the first segment; the store
/// rotates twice and deletes the first two segments, as the sweep does once a segment is
/// compacted and purged past; reopened, the group's purge point, its vote and its committed
/// position are what they were, because every rotation carries them into the new segment
/// ([F43](../../../../docs/src/features/node-recovery.md)).
#[test]
fn markers_survive_the_deletion_of_their_segment() {
    use openraft::storage::RaftLogStorage as _;
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        let group = GroupId(9);
        let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        let mut store = wal.store(group);
        append_durably(&mut store, (1..=6).map(|index| normal(index, 32)).collect()).await;
        let vote = openraft::Vote::new(3, ShardAddr::from(2));
        store.save_vote(&vote).await.expect("failed to vote");
        store
            .save_committed(Some(log_id(1, 6)))
            .await
            .expect("failed to record the commit");
        store.purge(log_id(1, 4)).await.expect("failed to purge");
        wal.flush().await.expect("failed to flush");
        // two rotations, and the segments the markers were first written in deleted
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        for generation in [1, 2] {
            wal.delete_segment(generation)
                .await
                .expect("failed to delete a sealed segment");
        }
        assert_eq!(wal.segments().len(), 1, "{:?}", wal.segments());
        wal.close().await.expect("failed to close");
        // reopened, the markers are what they were
        let reopened = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to reopen");
        let mut store = reopened.store(group);
        assert_eq!(
            store.purged_index(),
            Some(4),
            "the purge point was forgotten"
        );
        assert_eq!(
            reopened.vote_of(group),
            Some(vote),
            "the vote was forgotten"
        );
        assert_eq!(
            store.read_committed().await.expect("failed to read"),
            Some(log_id(1, 6))
        );
        let state = store
            .get_log_state()
            .await
            .expect("failed to read the log state");
        assert_eq!(state.last_purged_log_id, Some(log_id(1, 4)));
        assert_eq!(
            state.last_log_id,
            Some(log_id(1, 4)),
            "the entries above the purge point were in a deleted segment"
        );
        reopened.close().await.expect("failed to close");
    });
}

/// A forgotten group leaves no state behind, in memory or across a reopen, and its frames
/// are handed to no compactor while another group's in the same segment still are (F45)
#[test]
fn a_forgotten_group_leaves_no_log_behind() {
    use openraft::storage::RaftLogStorage as _;
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        let (retired, kept) = (GroupId(11), GroupId(12));
        let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        let mut retiring = wal.store(retired);
        let mut keeping = wal.store(kept);
        // both groups' frames in one segment, with a vote and a commit for the one retiring
        append_durably(
            &mut retiring,
            (1..=5).map(|index| normal(index, 32)).collect(),
        )
        .await;
        append_durably(
            &mut keeping,
            (1..=3).map(|index| normal(index, 32)).collect(),
        )
        .await;
        retiring
            .save_vote(&openraft::Vote::new(2, ShardAddr::from(1)))
            .await
            .expect("failed to vote");
        retiring
            .save_committed(Some(log_id(1, 5)))
            .await
            .expect("failed to record the commit");
        wal.flush().await.expect("failed to flush");
        let generation = wal.active_generation();
        assert_eq!(
            wal.frames_in(generation, &[(retired, 0), (kept, 0)]).len(),
            8
        );
        // forgotten: the state is gone, the segment no longer names it, the other group's frames stay
        wal.forget(retired).expect("failed to forget");
        wal.flush().await.expect("failed to flush the marker");
        assert!(
            wal.frames_in(generation, &[(retired, 0)]).is_empty(),
            "a forgotten group's frames were handed"
        );
        assert_eq!(wal.frames_in(generation, &[(kept, 0)]).len(), 3);
        let segment = wal
            .segments()
            .into_iter()
            .find(|segment| segment.generation == generation)
            .expect("the segment");
        assert!(
            !segment.last.contains_key(&retired),
            "the segment still names the forgotten group"
        );
        assert!(segment.last.contains_key(&kept));
        assert_eq!(wal.vote_of(retired), None);
        assert_eq!(wal.last_log_id_of(retired), None);
        wal.close().await.expect("failed to close");
        // reopened, the marker holds: nothing of the group is rebuilt from the frames before it
        let reopened = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to reopen");
        let mut store = reopened.store(retired);
        assert_eq!(reopened.vote_of(retired), None, "the vote came back");
        assert_eq!(
            store.read_committed().await.expect("failed to read"),
            None,
            "the commit came back"
        );
        let state = store
            .get_log_state()
            .await
            .expect("failed to read the log state");
        assert_eq!(state.last_log_id, None, "the entries came back");
        assert_eq!(
            reopened.last_log_id_of(kept).map(|log_id| log_id.index),
            Some(3),
            "the other group lost its log"
        );
        assert!(reopened.frames_in(generation, &[(retired, 0)]).is_empty());
        assert_eq!(reopened.frames_in(generation, &[(kept, 0)]).len(), 3);
        // a copy of the group added again starts clean and its new frames are its own
        let mut again = reopened.store(retired);
        append_durably(&mut again, vec![normal(1, 32)]).await;
        reopened.flush().await.expect("failed to flush");
        assert_eq!(
            reopened.last_log_id_of(retired).map(|log_id| log_id.index),
            Some(1)
        );
        reopened.close().await.expect("failed to close");
    });
}

/// A membership set of shard addresses, for a membership entry
fn members(ids: &[u64]) -> BTreeSet<ShardAddr> {
    ids.iter().map(|id| ShardAddr::from(*id)).collect()
}

/// Reach a normal entry's command, for a test that re-appends it
trait PayloadCommand {
    /// The command, panicking on any other payload
    fn payload_command(self) -> Command;
}

impl PayloadCommand for Entry {
    fn payload_command(self) -> Command {
        match self.payload {
            EntryPayload::Normal(command) => command,
            other => panic!("not a normal entry: {other:?}"),
        }
    }
}

/// The checkpoint file and the retry sidecar carry checksums, and a corrupt one fails the open by name
///
/// A checkpoint is where a group starts from, so one that cannot be trusted is not a state to
/// guess at ([F44](../../../../docs/src/features/repair.md)): a flipped byte in either file is
/// refused at `read`, and a file from before there were checksums is read as it was.
#[test]
fn checkpoint_and_retries_are_checksummed() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let membership = StoredMembership::new(
            Some(log_id(1, 0)),
            openraft::Membership::new(
                vec![members(&[1, 2, 3])],
                members(&[1, 2, 3])
                    .into_iter()
                    .map(|addr| (addr, addr))
                    .collect::<std::collections::BTreeMap<_, _>>(),
            )
            .expect("a valid membership"),
        );
        // a checkpoint written by this build carries a checksum and reads back
        let mut file = Checkpoint::default();
        file.groups.insert(
            GroupId(7).to_string(),
            GroupCheckpoint::new(Some(log_id(2, 9)), &membership),
        );
        file.write(dir.path())
            .await
            .expect("failed to write the checkpoint");
        let text = std::fs::read_to_string(dir.path().join(CHECKPOINT_FILE)).expect("the file");
        assert!(text.contains("\"checksum\""), "{text}");
        assert_eq!(
            Checkpoint::read(dir.path()).await.expect("failed to read"),
            file
        );
        // a flipped digit in the index it names is refused by name
        let torn = text.replacen("\"index\": 9", "\"index\": 8", 1);
        assert_ne!(torn, text);
        std::fs::write(dir.path().join(CHECKPOINT_FILE), torn).expect("failed to rewrite");
        let error = Checkpoint::read(dir.path())
            .await
            .expect_err("a torn checkpoint was read");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains("does not hash to its checksum"),
            "{error}"
        );
        // a file from before checksums has none and is read as it was
        let legacy = serde_json::to_vec_pretty(&file).expect("json");
        std::fs::write(dir.path().join(CHECKPOINT_FILE), legacy).expect("failed to rewrite");
        assert_eq!(
            Checkpoint::read(dir.path()).await.expect("failed to read"),
            file
        );
        // the sidecar the same way
        let mut retries = Retries::default();
        retries.groups.insert(
            GroupId(7).to_string(),
            GroupRetries {
                retries_at: 9,
                entries: vec![(
                    RequestId {
                        bundle: [3; 16],
                        index: 1,
                    },
                    Remembered {
                        digest: 0xfeed,
                        result: CommandResult {
                            kind: ResultKind::Delete,
                            ok: true,
                        },
                        applied: 5,
                    },
                )],
                placement: Default::default(),
            },
        );
        retries
            .write(dir.path())
            .await
            .expect("failed to write the sidecar");
        let bytes = std::fs::read(dir.path().join(RETRIES_FILE)).expect("the file");
        assert!(bytes.starts_with(RETRIES_MAGIC));
        assert_eq!(
            Retries::read(dir.path()).await.expect("failed to read"),
            retries
        );
        // a flipped byte in its payload is refused
        let mut torn = bytes.clone();
        let last = torn.len() - 1;
        torn[last] ^= 0x01;
        std::fs::write(dir.path().join(RETRIES_FILE), torn).expect("failed to rewrite");
        let error = Retries::read(dir.path())
            .await
            .expect_err("a torn sidecar was read");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains("does not hash to its checksum"),
            "{error}"
        );
        // and a sidecar from before checksums is the bare postcard, read as it was
        std::fs::write(dir.path().join(RETRIES_FILE), &bytes[16..]).expect("failed to rewrite");
        assert_eq!(
            Retries::read(dir.path()).await.expect("failed to read"),
            retries
        );
    });
}

/// A group commit delay lets appends that arrive back to back share a sync (O61)
///
/// On the lab europa's Optane returned a sync so fast that its WAL synced batches of a few
/// hundred bytes, eight times as often as the slower hosts, and wrote 1.8 times the bytes for it.
/// A writer that waits a moment after each sync takes everything appended meanwhile as one batch
/// ([O61](../../../../docs/src/appendix/optimizations.md#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page)).
#[test]
fn a_commit_delay_groups_appends_into_fewer_syncs() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        // the same appends, spaced half a millisecond apart, with no delay and with five, on a device
        // whose every sync takes four milliseconds or more: the delay waits no longer than a batch
        // took (F98), so a slow device is what it groups on
        let mut batches = Vec::new();
        for delay in [Duration::ZERO, Duration::from_millis(5)] {
            let dir = tempfile::tempdir().expect("failed to build a temp dir");
            let wal = ShardWal::open(&dir.path().join("wal"), 1 << 30, 1 << 20)
                .await
                .expect("failed to open");
            wal.set_commit_delay(delay);
            wal.set_sync_hold(Duration::from_millis(4));
            let mut stores: Vec<GroupStore> =
                (1..=4).map(|group| wal.store(GroupId(group))).collect();
            let before = wal.synced_batches();
            for round in 1..=50u64 {
                for store in &mut stores {
                    let (tx, _rx) = DataConfig::oneshot::<Result<(), io::Error>>();
                    let callback = openraft::storage::IOFlushed::<DataConfig>::signal(tx);
                    store
                        .append(vec![normal(round, 200)], callback)
                        .await
                        .expect("failed to append");
                    glommio::timer::sleep(Duration::from_micros(500)).await;
                }
            }
            wal.flush().await.expect("failed to flush");
            batches.push(wal.synced_batches() - before);
        }
        eprintln!(
            "two hundred appends took {} syncs with no delay and {} with 5 ms",
            batches[0], batches[1]
        );
        // with no delay a batch holds what arrived during a sync; with it, what arrived during the
        // wait as well, about twice as many
        assert!(
            batches[1] * 3 < batches[0] * 2,
            "a 5 ms commit delay took {} syncs against {} without it",
            batches[1],
            batches[0]
        );
    });
}

/// The commit delay waits no longer than the writer's last batch took to write and sync (F98)
///
/// On europa's loopback the lab's 3 ms delay was most of a small put, since every node waited it
/// out after a sync that took a fraction of a millisecond
/// ([F98](../../../../docs/src/features/commit-delay-bounded-by-the-sync.md)). An append made just after another became
/// durable is written behind a wait no longer than that one's sync, never the whole delay.
#[test]
fn a_commit_delay_waits_no_longer_than_the_batch_took() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        // a delay far longer than this device's sync
        wal.set_commit_delay(Duration::from_millis(200));
        let mut store = wal.store(GroupId(1));
        // each append made once the one before it is durable, as a client one at a time makes them
        let mut slowest = Duration::ZERO;
        for round in 1..=10u64 {
            let (tx, rx) = DataConfig::oneshot::<Result<(), io::Error>>();
            let callback = openraft::storage::IOFlushed::<DataConfig>::signal(tx);
            let began = std::time::Instant::now();
            store
                .append(vec![normal(round, 200)], callback)
                .await
                .expect("failed to append");
            rx.await.expect("dropped").expect("the flush failed");
            slowest = slowest.max(began.elapsed());
        }
        // none waited out the delay after the sync before it
        assert!(
            slowest < Duration::from_millis(100),
            "an append behind a 200 ms commit delay took {slowest:?} to become durable"
        );
    });
}

/// A segment may be deleted only behind a purge whose marker is durable (item 151)
///
/// A purge moved the group's purge point the moment its marker was staged, and the shard deleted
/// sealed segments behind that point. On the lab a node was killed by the kernel after a segment
/// was deleted behind a purge whose marker had not been synced: the restart read the old purge
/// point, the entries after it were gone, and the group could not be built, on every start after
/// ([Resolved #151](../../../../docs/src/appendix/resolved/purge-ahead-of-its-marker.md)).
#[test]
fn a_purge_is_durable_only_once_its_marker_is() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        let group = GroupId(7);
        let mut store = wal.store(group);
        // twenty entries, durable
        let (tx, _rx) = DataConfig::oneshot::<Result<(), io::Error>>();
        let entries: Vec<Entry> = (1..=20).map(|index| normal(index, 100)).collect();
        store
            .append(
                entries,
                openraft::storage::IOFlushed::<DataConfig>::signal(tx),
            )
            .await
            .expect("failed to append");
        wal.flush().await.expect("failed to flush");
        // a purge staged: the log's own view moves at once, and nothing may be deleted behind it
        store.purge(log_id(1, 10)).await.expect("failed to purge");
        assert_eq!(store.purged_index(), Some(10));
        assert_eq!(
            store.durable_purged_index(),
            None,
            "a purge whose marker is only staged counted as durable"
        );
        // once the batch holding the marker is synced, it is durable
        wal.flush().await.expect("failed to flush");
        assert_eq!(store.durable_purged_index(), Some(10));
        // and a marker read back from disk is durable by being there
        wal.close().await.expect("failed to close");
        let reopened = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to reopen");
        assert_eq!(reopened.store(group).durable_purged_index(), Some(10));
        reopened.close().await.expect("failed to close");
    });
}

/// A lagging member's read of a whole log returns every entry whole, whatever its frames span
///
/// Two groups append turn about across rotations, with entries big enough that one group's run
/// in a segment is longer than a single read may span, and a cache that holds only the newest
/// few. Reading one group's whole log back in one call crosses segments, splits runs at the
/// span cap and interleaves cached entries with read ones; every entry comes back in order with
/// its own payload ([Resolved #170](../../../../docs/src/appendix/resolved/uncached-log-reads.md)).
#[test]
fn a_lagging_read_returns_every_entry_across_spans_segments_and_the_cache() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        use openraft::storage::RaftLogReader as _;
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        // segments of 8 MiB and a cache of 64 KiB, so most of the log is read from the files
        let wal = ShardWal::open(&dir.path().join("wal"), 8 << 20, 64 << 10)
            .await
            .expect("failed to open");
        let mut ours = wal.store(GroupId(1));
        let mut theirs = wal.store(GroupId(2));
        // 3,000 entries of 3 KiB each, turn about with the other group's: 18 MiB in all
        for chunk in 0..30u64 {
            let mine = (0..100)
                .map(|at| normal(chunk * 100 + at + 1, 3_000 + (at as usize % 7)))
                .collect();
            append_durably(&mut ours, mine).await;
            let other = (0..100)
                .map(|at| normal(chunk * 100 + at + 1, 3_000))
                .collect();
            append_durably(&mut theirs, other).await;
        }
        // the log spans more than one segment
        assert!(wal.segments().len() > 1, "{:?}", wal.segments());
        // the whole log in one call, and a range from the middle
        for (from, to) in [(1u64, 3_000u64), (1_234, 2_345)] {
            let entries = ours
                .try_get_log_entries(from..=to)
                .await
                .expect("failed to read");
            assert_eq!(entries.len() as u64, to - from + 1);
            for (at, entry) in entries.iter().enumerate() {
                let index = from + at as u64;
                assert_eq!(entry.log_id(), log_id(1, index));
                let offset = (index - 1) % 100;
                match &entry.payload {
                    EntryPayload::Normal(command) => assert_eq!(
                        command.payload,
                        vec![index as u8; 3_000 + (offset as usize % 7)],
                        "entry {index}"
                    ),
                    other => panic!("not a normal entry: {other:?}"),
                }
            }
        }
        wal.close().await.expect("failed to close");
    });
}

/// How long a lagging member's log takes to read back from interleaved segments, under load
///
/// An experiment rather than a check, run by hand with `--ignored --nocapture`: twelve groups
/// append turn about, the cache is too small to hold any of it, and one group's whole log is
/// read back the way openraft feeds a lagging member, three hundred entries a call, while
/// another task keeps the executor busy the way a shard serving clients does.
#[test]
#[ignore]
fn experiment_uncached_log_read_rate() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        use openraft::storage::RaftLogReader as _;
        let dir = tempfile::tempdir_in(concat!(env!("CARGO_MANIFEST_DIR"), "/../target")).expect("a temp dir");
        let wal = ShardWal::open(&dir.path().join("wal"), 64 << 20, 2048)
            .await
            .expect("failed to open");
        let groups: Vec<GroupId> = (1..=12).map(GroupId).collect();
        let mut stores: Vec<GroupStore> = groups.iter().map(|group| wal.store(*group)).collect();
        let per_group = 6_000u64;
        for chunk in 0..(per_group / 100) {
            for store in &mut stores {
                let entries = (0..100)
                    .map(|at| normal(chunk * 100 + at + 1, 2_000))
                    .collect();
                append_durably(store, entries).await;
            }
        }
        // a competing task that yields often, as a busy shard's does
        let busy = Rc::new(std::cell::Cell::new(true));
        let spinning = busy.clone();
        let spinner = glommio::spawn_local(async move {
            while spinning.get() {
                let until = std::time::Instant::now() + Duration::from_micros(200);
                while std::time::Instant::now() < until {}
                // give every other task on the executor its turn
                let mut yielded = false;
                futures::future::poll_fn(|cx| {
                    if yielded {
                        return std::task::Poll::Ready(());
                    }
                    yielded = true;
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                })
                .await;
            }
        });
        let started = std::time::Instant::now();
        let mut next = 1u64;
        while next <= per_group {
            let entries = stores[0]
                .try_get_log_entries(next..(next + 300).min(per_group + 1))
                .await
                .expect("failed to read");
            next += entries.len() as u64;
        }
        let elapsed = started.elapsed();
        busy.set(false);
        spinner.await;
        println!(
            "read {per_group} uncached entries in {elapsed:?}: {:.0} entries/s",
            per_group as f64 / elapsed.as_secs_f64()
        );
        wal.close().await.expect("failed to close");
    });
}

/// A lost segment in the middle of a group's log is a hole, found at open and refused on a read
///
/// A group writes three entries into each of three segments, and the middle segment is deleted
/// as a lost file would be. Reopened, the log names the hole; a read across it fails rather than
/// skipping the entries in it, which is how a replay over one applied the entries around it and
/// not the ones in it; purged through the hole, the log is whole again, and a forgotten group
/// whose vote was staged again keeps it across a reopen
/// ([Resolved #176](../../../../docs/src/appendix/resolved/unreadable-voter-log.md)).
#[test]
fn a_lost_segment_is_a_hole_found_at_open() {
    use openraft::storage::{RaftLogReader as _, RaftLogStorage as _};
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let path = dir.path().join("wal");
        let group = GroupId(21);
        let wal = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        let mut store = wal.store(group);
        // three entries in each of three segments
        for first in [1u64, 4, 7] {
            append_durably(
                &mut store,
                (first..first + 3).map(|index| normal(index, 32)).collect(),
            )
            .await;
            wal.rotate();
            wal.flush().await.expect("failed to flush after rotating");
        }
        assert_eq!(wal.hole_of(group), None, "a whole log has no hole");
        let vote = openraft::Vote::new(4, ShardAddr::from(3));
        store.save_vote(&vote).await.expect("failed to vote");
        wal.close().await.expect("failed to close");
        // the middle segment lost, as a deleted or missing file is
        std::fs::remove_file(path.join(super::segment_name(2))).expect("failed to lose a segment");
        let reopened = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to reopen");
        assert_eq!(reopened.hole_of(group), Some((4, 6)));
        let mut store = reopened.store(group);
        let read = store.try_get_log_entries(1..10).await;
        assert!(read.is_err(), "a read across the hole skipped it: {read:?}");
        // a read that does not cross it is served
        let tail = store
            .try_get_log_entries(7..10)
            .await
            .expect("the entries past the hole are there");
        assert_eq!(tail.len(), 3);
        // purged through the hole, the log is whole again
        reopened
            .stage_purge(group, log_id(1, 6))
            .expect("failed to stage the purge");
        assert_eq!(reopened.hole_of(group), None);
        // forgotten with its vote staged again, the vote outlives the log across a reopen
        reopened.forget(group).expect("failed to forget");
        reopened
            .restore_vote(group, &vote)
            .expect("failed to keep the vote");
        reopened.flush().await.expect("failed to flush");
        reopened.close().await.expect("failed to close");
        let again = ShardWal::open(&path, 1 << 30, 1 << 20)
            .await
            .expect("failed to reopen again");
        assert_eq!(again.vote_of(group), Some(vote), "the vote went with the log");
        assert_eq!(again.last_log_id_of(group), None, "the log was not forgotten");
        assert_eq!(again.hole_of(group), None);
        again.close().await.expect("failed to close");
    });
}

/// A batch read for a member stops at its byte bound, on the shared log and in memory (item 202)
///
/// openraft asks for up to three hundred entries at a time whatever they weigh, and a request
/// past the link's frame bound was never sent. The read is cut at the store's bound now, and a
/// range that fits is returned whole
/// ([Resolved #202](../../../../docs/src/appendix/resolved/append-batch-bytes.md)).
#[test]
fn a_limited_read_stops_at_its_byte_budget() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        use openraft::storage::RaftLogReader as _;
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 30, 2048)
            .await
            .expect("failed to open");
        // twenty entries of 10 KB, and a bound of three and a half of their frames
        let entries: Vec<Entry> = (1..=20).map(|index| normal(index, 10_000)).collect();
        let frame = super::frame::frame_len(&entries[0]);
        let bound = frame * 7 / 2;
        let shared = wal.store(GroupId(1)).batch_bytes(bound);
        let memory = MemoryWal::new().store(GroupId(1)).batch_bytes(bound);
        for mut store in [shared, memory] {
            let volatile = store.is_volatile();
            append_durably(&mut store, entries.clone()).await;
            // three fit and the fourth does not
            let batch = store
                .limited_get_log_entries(1, 21)
                .await
                .expect("failed to read");
            let indexes: Vec<u64> = batch.iter().map(|entry| entry.log_id().index).collect();
            assert_eq!(indexes, vec![1, 2, 3], "volatile {volatile}");
            // a later start is cut the same way, and a range under the bound is returned whole
            let batch = store
                .limited_get_log_entries(17, 21)
                .await
                .expect("failed to read");
            assert_eq!(batch.len(), 3, "volatile {volatile}");
            let batch = store
                .limited_get_log_entries(19, 21)
                .await
                .expect("failed to read");
            assert_eq!(batch.len(), 2, "volatile {volatile}");
        }
        wal.close().await.expect("failed to close");
    });
}

/// An entry larger than the bound is still sent, alone (item 202)
///
/// openraft treats an empty answer to a range that is not empty as a broken contract, and a
/// member would be fed nothing at all, so a batch always carries one entry. Whether that entry
/// fits a frame is the write's bound, not the batch's.
#[test]
fn a_limited_read_returns_one_entry_larger_than_its_budget() {
    let mut runtime = GlommioRuntime::new(1);
    runtime.block_on(async {
        use openraft::storage::RaftLogReader as _;
        let dir = tempfile::tempdir().expect("failed to build a temp dir");
        let wal = ShardWal::open(&dir.path().join("wal"), 1 << 30, 2048)
            .await
            .expect("failed to open");
        let shared = wal.store(GroupId(1)).batch_bytes(1_000);
        let memory = MemoryWal::new().store(GroupId(1)).batch_bytes(1_000);
        for mut store in [shared, memory] {
            let volatile = store.is_volatile();
            append_durably(
                &mut store,
                (1..=5).map(|index| normal(index, 4_000)).collect(),
            )
            .await;
            // each entry alone is past the bound, and each batch is one entry
            for start in 1..=5u64 {
                let batch = store
                    .limited_get_log_entries(start, 6)
                    .await
                    .expect("failed to read");
                let indexes: Vec<u64> = batch.iter().map(|entry| entry.log_id().index).collect();
                assert_eq!(indexes, vec![start], "volatile {volatile}");
            }
        }
        wal.close().await.expect("failed to close");
    });
}

/// An entry never weighs more in an append than its frame does in the log (item 202)
///
/// The batch bound is checked against the frames a shared log records and the frames a memory
/// log would write, and an append carries each entry behind a log id and a length rather than a
/// frame's fixed part. If the append were the larger, a batch within its bound could still pass
/// the frame it rides in.
#[test]
fn an_entry_never_weighs_more_on_the_wire_than_in_the_log() {
    let membership = openraft::Membership::new(
        vec![members(&[1, 2, 3])],
        members(&[1, 2, 3, 4])
            .into_iter()
            .map(|addr| (addr, addr))
            .collect::<std::collections::BTreeMap<_, _>>(),
    )
    .expect("a valid membership");
    // every kind of entry, at the widths a group carries
    let mut entries = vec![
        Entry::new_blank(log_id(u64::MAX >> 1, u64::MAX >> 1)),
        Entry::new_membership(log_id(9, 1 << 40), membership),
    ];
    entries.extend([0usize, 1, 300, 70_000, 1 << 20].map(|size| normal(u64::MAX >> 1, size)));
    for entry in &entries {
        // the frame the log writes is exactly what is weighed
        let framed = super::frame::encode_entry(GroupId(u64::MAX), entry)
            .expect("failed to frame")
            .len();
        let weighed = super::frame::frame_len(entry);
        assert_eq!(framed, weighed, "{entry:?}");
        // and the append carries no more than that
        let sent = postcard::to_allocvec(entry)
            .expect("failed to encode")
            .len();
        assert!(
            sent <= weighed,
            "an entry sent as {sent} bytes weighs {weighed} in the log"
        );
    }
}

/// One remembered request of a sidecar test, its digest and outcome derived from where it applied
///
/// # Arguments
///
/// * `bundle` - The bundle its identity names
/// * `applied` - The index it applied at, which is its identity's index too
fn sidecar_entry(bundle: u8, applied: u64) -> (RequestId, Remembered) {
    (
        RequestId {
            bundle: [bundle; 16],
            index: applied,
        },
        Remembered {
            digest: applied.wrapping_mul(0x9e37_79b9),
            result: CommandResult {
                kind: ResultKind::Delete,
                ok: applied % 3 != 0,
            },
            applied,
        },
    )
}

/// A sidecar encoded a group at a time is byte for byte the sidecar encoded whole
///
/// A checkpoint write encodes its sidecar a group at a time so its shard's loop runs between
/// them (O159); a file whose bytes differed would be refused at a start by its checksum or read
/// as other entries. The groups here hold none, one and thousands of entries, and keys whose
/// lengths differ, so the map's order and every length postcard writes are exercised.
#[test]
fn the_sidecar_encoded_in_steps_is_the_sidecar_encoded_whole() {
    // groups of every size, keyed as the shard keys them
    let mut retries = Retries::default();
    for (group, count) in [(1_u64, 0_u64), (7, 1), (0x1234_5678, 4_096), (42, 300)] {
        retries.groups.insert(
            GroupId(group).to_string(),
            GroupRetries {
                retries_at: count,
                entries: (1..=count).map(|applied| sidecar_entry(group as u8, applied)).collect(),
                placement: Default::default(),
            },
        );
    }
    let whole = retries.encode().expect("a sidecar encodes");
    // encoded a group a step, as a checkpoint write does, from no room and from too much
    for capacity in [0, whole.len() * 2] {
        let mut encoder = RetriesEncoder::new(&retries, capacity).expect("a sidecar's start encodes");
        let mut steps = 0;
        while encoder.step().expect("a group encodes") {
            steps += 1;
        }
        assert_eq!(steps, retries.groups.len(), "a step is one group");
        assert_eq!(encoder.finish().expect("a sidecar finishes"), whole);
    }
    // and an empty sidecar is the empty sidecar's bytes
    let empty = Retries::default();
    assert_eq!(
        RetriesEncoder::new(&empty, 0).and_then(RetriesEncoder::finish).expect("an empty sidecar encodes"),
        empty.encode().expect("an empty sidecar encodes")
    );
}

/// A sidecar carries each group's scrub shortfalls past its payload, written whole or a group at a
/// time alike; a build before F172, reading the groups alone, still reads the file, and a sidecar
/// with nothing past its groups, as such a build writes, reads every shortfall as unknown
/// ([F172](../../../../docs/src/features/scrub-shortfall.md))
#[test]
fn the_sidecar_carries_each_groups_scrub_shortfall() {
    use crate::shared::scrub::ScrubShortfall;
    // two groups, one whose light pass judged four placement groups short and whose deep pass is
    // under way, and one with nothing to keep
    let mut retries = Retries::default();
    for (group, count) in [(7_u64, 3_u64), (9, 0)] {
        retries.groups.insert(
            GroupId(group).to_string(),
            GroupRetries {
                retries_at: count,
                entries: (1..=count).map(|applied| sidecar_entry(group as u8, applied)).collect(),
                placement: Default::default(),
            },
        );
    }
    let short = GroupId(7).to_string();
    let light = ScrubShortfall {
        short: 0,
        counted: true,
        last: Some(4),
    };
    let deep = ScrubShortfall {
        short: 2,
        counted: true,
        last: None,
    };
    let kept = retries.groups.get_mut(&short).expect("the group");
    kept.placement.scrub.light.shortfall = light;
    kept.placement.scrub.deep.shortfall = deep;
    // whole or a group at a time, the same bytes
    let whole = retries.encode().expect("a sidecar encodes");
    let stepped = RetriesEncoder::new(&retries, 0)
        .and_then(RetriesEncoder::finish)
        .expect("a sidecar encodes in steps");
    assert_eq!(stepped, whole);
    // read back, every shortfall where it was
    assert!(whole.starts_with(RETRIES_MAGIC));
    let payload = &whole[16..];
    assert_eq!(Retries::decode_payload(payload).expect("the sidecar reads"), retries);
    // a build before F172 reads its groups and stops, every shortfall left at its default
    let older: Retries = postcard::from_bytes(payload).expect("a build before F172 reads the sidecar");
    assert_eq!(older.groups.len(), 2);
    assert_eq!(older.groups[&short].entries, retries.groups[&short].entries);
    assert_eq!(older.groups[&short].placement.scrub.light.shortfall, ScrubShortfall::default());
    // the sidecar such a build writes, nothing past its groups, reads every shortfall as unknown
    let written_before = postcard::to_allocvec(&retries).expect("the groups encode");
    assert_eq!(Retries::decode_payload(&written_before).expect("an older sidecar reads"), older);
    // and a sidecar with no shortfall to keep is the bytes a build before F172 writes
    let mut nothing = retries.clone();
    for kept in nothing.groups.values_mut() {
        kept.placement = Default::default();
    }
    let encoded = nothing.encode().expect("a sidecar encodes");
    assert_eq!(&encoded[16..], postcard::to_allocvec(&nothing).expect("the groups encode").as_slice());
}

/// One walk of a retry table takes the entries through a checkpoint and the floor two walks took
///
/// A duplicate's apply promotes its identity in the table, so the walk's order is not the
/// identities' applied order and the floor is not the oldest node's; the one walk must still
/// answer what `remembered_through` and `retry_floor` do (O159).
#[test]
fn one_walk_takes_what_two_walks_took() {
    let membership = StoredMembership::new(
        Some(log_id(1, 0)),
        openraft::Membership::new(
            vec![members(&[1])],
            members(&[1])
                .into_iter()
                .map(|addr| (addr, addr))
                .collect::<std::collections::BTreeMap<_, _>>(),
        )
        .expect("a valid membership"),
    );
    let mut state = MachineState::at(None, membership, Vec::new());
    // nothing remembered: no entries, a floor of zero
    assert_eq!(state.remembered_and_floor(10), (Vec::new(), 0));
    // identities applied in order, then two old ones promoted as a duplicate's apply does
    for applied in 1..=50 {
        let (request, remembered) = sidecar_entry(5, applied);
        state.remember(request, remembered);
    }
    for applied in [3, 17] {
        let (request, _) = sidecar_entry(5, applied);
        assert!(state.dedup.get(&request).is_some());
    }
    for through in [0, 2, 3, 17, 30, 50, 99] {
        assert_eq!(
            state.remembered_and_floor(through),
            (state.remembered_through(through), state.retry_floor()),
            "through {through}"
        );
    }
}
