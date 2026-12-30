//! The different storage backends supported by shoal

use glommio::{io::ReadResult, TaskQueueHandle};
use kanal::{AsyncReceiver, AsyncSender};
use rkyv::bytecheck::CheckBytes;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::util::AlignedVec;
use rkyv::{de::Pool, rancor::Strategy, Archive};
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::Span;
use uuid::Uuid;

pub mod fs;
pub mod none;

pub use fs::FileSystem;
pub use none::NoStorage;

use crate::server::database::ShoalDatabase;
use crate::server::messages::{QueryMetadata, ServerMsg};
use crate::server::replication::{ArchivedCut, IntegrityStats};
use crate::server::stage_profile::{StageDurability, StageStamps};
use crate::server::{Conf, ServerError};
use crate::server::shard::inbox::LoadLevel;
use crate::shared::responses::{Response, ResponseAction, ResponseError};
use crate::shared::traits::{PartitionKeySupport, RkyvSupport, TableNameSupport};
use crate::tables::partitions::{CheckedRecord, MaybeLoaded, PartitionSupport};
use crate::tables::ResidentPartitions;

/// An unblocked response
#[derive(Debug)]
pub struct UnblockedResponse<T> {
    /// The id for the client this response is for
    pub client_id: Uuid,
    /// The id of the query this response is for
    pub query_id: Uuid,
    /// The span this response is from
    pub span: Span,
    /// The response to return
    pub response: Response<T>,
}

/// The responses to writes that are waiting on their data being made durable
///
/// Bounded by `networking.max_pending_writes` at the table that fills it, which sheds a write
/// before committing it once this holds that many
/// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)).
#[derive(Debug)]
pub struct PendingResponse<T> {
    /// The still pending writes
    pending: VecDeque<(u64, QueryMetadata, ResponseAction<T>)>,
}

impl<T> PendingResponse<T> {
    /// Create a pending response queue with a capacity
    ///
    /// # Arguments
    ///
    /// * `capacity` - The capacity to set
    pub fn with_capacity(capacity: usize) -> Self {
        PendingResponse {
            pending: VecDeque::with_capacity(capacity),
        }
    }

    /// How many responses are waiting on their data being made durable
    #[must_use]
    pub fn len(&self) -> usize {
        self.pending.len()
    }

    /// Whether no response is waiting on its data being made durable
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Add a pending response action thats data is still being flushed
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata for this query
    /// * `pos` - The position at which this entry will have been flushed to disk
    /// * `response` - The pending response action
    pub fn add(&mut self, meta: QueryMetadata, pos: u64, response: ResponseAction<T>) {
        // add this pending action to our pending queue
        self.pending.push_back((pos, meta, response));
    }

    /// Release every pending response regardless of position
    ///
    /// This is only correct at an intent log rotation, where the writer has already
    /// fdatasynced everything it ever wrote to the old file. Positions restart at 0
    /// in the new file, so comparing an old position against a new watermark is
    /// meaningless and the queue has to be drained instead of tested.
    ///
    /// # Arguments
    ///
    /// * `flushed` - The vec to write our released responses too
    pub fn drain_all(
        &mut self,
        flushed: &mut Vec<(Uuid, Uuid, u64, Span, StageStamps, Response<T>)>,
    ) {
        // every pending response is durable so release all of them
        for (_, mut meta, data) in self.pending.drain(..) {
            // note that this response came out on a rotation rather than on a watermark
            //
            // a rotation fdatasynced the old log and threw its durability windows away with
            // it, so these records carry no durability stages at all. Flagging them keeps
            // them a separate population in the profile instead of an interpolated one.
            meta.stamps.set_rotated(true);
            // record when this response was released back to the shard
            meta.stamps.mark_released();
            // build the response for this query
            let response = Response {
                id: meta.id,
                index: meta.index,
                data,
                end: meta.end,
            };
            // add this action to our flushed vec
            flushed.push((
                meta.client,
                meta.id,
                meta.read.attempt,
                meta.span,
                meta.stamps,
                response,
            ));
        }
    }

    /// Answer every pending response with a failure instead of what it would have said
    ///
    /// Only correct once the log these responses wait on has failed and every response below
    /// its durable watermark has been released by [`Self::get`]. What is left may be on disk and
    /// may not, and no watermark will ever say which, so each is answered in its own place in
    /// its bundle with the failure it is given
    /// ([Resolved #122](../../../docs/src/appendix/resolved/intent-log-failure.md)).
    ///
    /// # Arguments
    ///
    /// * `error` - The failure every remaining response is answered with
    /// * `flushed` - The vec to write our failed responses too
    pub fn fail_all(
        &mut self,
        error: &ResponseError,
        flushed: &mut Vec<(Uuid, Uuid, u64, Span, StageStamps, Response<T>)>,
    ) {
        // every response still waiting is answered, and none of them with what it did
        for (_, mut meta, _) in self.pending.drain(..) {
            // record when this response was released back to the shard
            meta.stamps.mark_released();
            // answer in this write's own place with the failure
            let response = Response {
                id: meta.id,
                index: meta.index,
                data: ResponseAction::Error(error.clone()),
                end: meta.end,
            };
            // add this answer to our flushed vec
            flushed.push((
                meta.client,
                meta.id,
                meta.read.attempt,
                meta.span,
                meta.stamps,
                response,
            ));
        }
    }

    /// Get all responses that have had their data committed to disk
    ///
    /// # Arguments
    ///
    /// * `flushed_pos` - The position that all data below is durable at
    /// * `flushed` - The vec to write our released responses too
    pub fn get(
        &mut self,
        flushed_pos: u64,
        flushed: &mut Vec<(Uuid, Uuid, u64, Span, StageStamps, Response<T>)>,
    ) {
        // keep popping response actions until we find one that isn't yet flushed
        // or we have no more response actions to check
        while !self.pending.is_empty() {
            // check if the first item has been flushed
            let is_flushed = match self.pending.front() {
                Some((pending_pos, _, _)) => flushed_pos >= *pending_pos,
                None => break,
            };
            // if this action has been flushed to disk then pop it
            if is_flushed {
                // pop this flushed action
                if let Some((pos, mut meta, data)) = self.pending.pop_front() {
                    // remember the offset this query became durable at
                    //
                    // the durability phases are intervals of the log rather than properties
                    // of a query, so this offset is the only thing that can match a released
                    // response back to the write that carried it
                    meta.stamps.set_commit_pos(pos);
                    // record when this response was released back to the shard
                    meta.stamps.mark_released();
                    // build the response for this query
                    let response = Response {
                        id: meta.id,
                        index: meta.index,
                        data,
                        end: meta.end,
                    };
                    // add this action to our flushed vec
                    flushed.push((
                        meta.client,
                        meta.id,
                        meta.read.attempt,
                        meta.span,
                        meta.stamps,
                        response,
                    ));
                }
            } else {
                // we don't have any flushed data yet
                break;
            }
        }
    }
}

/// How far a tables intent log has been made durable
#[derive(Debug, Clone, Copy)]
pub struct FlushProgress {
    /// The position that all data below is durably on disk at
    pub durable_pos: u64,
    /// The current generation of this tables intent log
    pub generation: u64,
    /// Whether this check rotated the intent log
    ///
    /// A rotation fdatasyncs everything in the old log and then restarts positions
    /// at 0, so callers have to release their pending responses rather than compare
    /// their old positions against a new files watermark.
    pub rotated: bool,
    /// Whether this table's intent log has failed a write or an fdatasync
    ///
    /// `durable_pos` is then where the log stopped being durable and will never move again, so
    /// a caller releases what is below it and answers everything past it as an outcome it
    /// cannot know ([Resolved #122](../../../docs/src/appendix/resolved/intent-log-failure.md)).
    pub failed: bool,
}

/// Which IO of a table's intent log a test makes fail
///
/// Injected through [`StorageSupport::inject_log_fault`] and reported by the writer's own
/// background task, through the same state a device error is
/// ([Resolved #122](../../../docs/src/appendix/resolved/intent-log-failure.md)).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFault {
    /// The next buffer written to the log fails
    Write,
    /// The next fdatasync of the log fails
    Sync,
}

/// A fault the fixture injects into one partition's archived copy, for the repair tests
///
/// Each is a state a scrub has to tell apart ([F44](../../../docs/src/features/repair.md)):
/// bytes that no longer hash to their checksum, a partition the map no longer names though
/// every checksum is whole, and a record with a valid checksum whose content changed. Only a
/// compacted partition can be faulted, since the fault is in the archives, and the resident
/// copy is evicted so the next read meets it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ArchiveFault {
    /// Flip one byte of the partition's record in place
    Corrupt,
    /// Drop the partition's map entry, as though it had been pruned
    Forget,
    /// Rewrite the partition as one with no live row, under a valid checksum
    Erase,
    /// Lose the whole archive the partition's record is in, as a start that found its file gone
    /// leaves it: out of the map's set and cache and unlinked, while the map still names every
    /// record in it ([Resolved #363](../../../docs/src/appendix/resolved/lost-archive-repaired.md))
    Lose,
}

/// A compaction job
#[derive(Debug, Clone)]
pub enum CompactionJob {
    /// A path to an intent log to compact
    IntentLog { path: PathBuf, generation: u64 },
    /// A sealed WAL segment on a cluster node, of which these frames are this table's
    ///
    /// The shard hands one of these to every table with frames in a segment once every
    /// group's frames in it are applied or truncated
    /// ([F40](../../../docs/src/features/replication.md)). The frames are read at the offsets
    /// named and nothing else in the file is, so a truncated entry is never merged; they are
    /// in log order per group. The file is the shard loop's to delete, never the compactor's.
    Segment {
        /// The segment
        path: PathBuf,
        /// Its generation
        generation: u64,
        /// This table's frames in it, with the group and index each is of, in log order per group
        ///
        /// The group and index let a job built before a repair install skip what the install
        /// replaced ([Resolved #166](../../../docs/src/appendix/resolved/segment-compaction-corrupt-loop.md)).
        /// The list is shared by the job and the clones its runs take, never copied, and goes
        /// back to its shard's room for the next hand-off once the last of them lets it go
        /// ([O222](../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond)).
        frames: crate::server::wal::kept::HandedFrames,
        /// The last entry of each group with frames in the job, which the compactor tracks
        /// so a snapshot it cuts afterwards knows its boundary
        /// ([F43](../../../docs/src/features/node-recovery.md))
        positions: Vec<(
            crate::shared::identity::GroupId,
            crate::server::wal::WalLogId,
        )>,
    },
    /// Cut a snapshot of one group's tablets from the archives, as they stand between two jobs
    ///
    /// The compactor is the only writer of archives and runs one job at a time, so the archive
    /// map between two segment jobs is exactly the state after every frame merged so far; the
    /// boundary is the highest position merged for the group, or the loop's checkpoint if that
    /// is higher, which the loop moves only once every earlier segment of the table is merged
    /// ([F43](../../../docs/src/features/node-recovery.md),
    /// [Resolved #260](../../../docs/src/appendix/resolved/checkpoint-in-segment-order.md)). The file is written under `dir`
    /// and the shard hears `SnapshotBuilt`.
    Snapshot {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The structural fingerprint of the schema, for the manifest
        table_fingerprint: u64,
        /// The tablets the group serves
        tablets: Vec<u16>,
        /// The loop's checkpoint for the group, which the boundary is never below
        at_least: Option<crate::server::wal::WalLogId>,
        /// Every membership the cut could be as of, the checkpoint's first and the ones applied
        /// since after it; the one at the boundary goes in the manifest
        /// ([F45](../../../docs/src/features/replica-migration.md))
        memberships: Vec<
            openraft::type_config::alias::StoredMembershipOf<
                crate::server::replication::DataConfig,
            >,
        >,
        /// Every remembered request of the group, which the trailer filters to the boundary
        retries: Vec<(
            crate::shared::protocol::peer::RequestId,
            crate::server::replication::Remembered,
        )>,
        /// The placement state as of the checkpoint and every change since, which the trailer
        /// folds to the boundary ([F88](../../../docs/src/features/recovery-and-moves.md))
        placement: crate::shared::placement_state::PlacementHistory,
        /// The newest time-ordered identity the group has forgotten, for the manifest
        /// ([F45](../../../docs/src/features/replica-migration.md))
        expired_before: u64,
        /// Where the cut is made and which file format it is written in
        /// ([F48](../../../docs/src/features/rolling-compatibility.md))
        provenance: crate::server::replication::snapshot::SnapshotProvenance,
        /// The directory the file goes in
        dir: PathBuf,
        /// When the shard asked for the cut, so the wait behind other jobs can be told
        /// ([Resolved #174](../../../docs/src/appendix/resolved/snapshot-cut-queue.md))
        requested: std::time::Instant,
    },
    /// Install a received snapshot of one group's tablets into the archives
    ///
    /// Every record of the file is written into the active archive as it is, every partition
    /// of the group's tablets the map names and the file does not is removed, the data and
    /// the map intent log are synced and the map repointed, and the shard hears
    /// `SnapshotInstalled` with the file's trailer ([F43](../../../docs/src/features/node-recovery.md)).
    /// Redoable: a record written twice is a new archive copy and a repoint, and a removal of
    /// a key already absent is nothing.
    Install {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The tablets the file covers, whose other partitions are removed
        tablets: Vec<u16>,
        /// The verified file
        path: PathBuf,
    },
    /// Remove every archived partition of some tablets, once a retired copy's grace is over
    ///
    /// The absence half of an install with no file: every partition of the tablets the map
    /// names is removed through the map intent log and the map repointed, and the shard hears
    /// `TabletsDropped`. Redoable: a removal of a key already absent is nothing
    /// ([F45](../../../docs/src/features/replica-migration.md)).
    Drop {
        /// The group whose copy retired
        group: crate::shared::identity::GroupId,
        /// The tablets to remove
        tablets: Vec<u16>,
    },
    /// Inject a fault into one partition's archived copy, for the fixture
    /// ([F44](../../../docs/src/features/repair.md))
    Fault {
        /// The fault
        fault: ArchiveFault,
        /// The partition
        key: u64,
        /// Where what was done is answered
        reply: std::sync::mpsc::Sender<Result<serde_json::Value, String>>,
    },
    /// Compact this shards archive data
    Archives,
    /// Shutdown this compactor
    Shutdown,
}

/// Whether a partition should be pruned or not
pub enum ShouldPrune {
    /// Do not prune a partition
    No,
    /// Prune a partition
    Yes,
}

/// Counts of everything recovery discarded for a table
///
/// Three of these mean data was lost and one does not, which is the whole point of
/// keeping them apart: an update that lands on a row a delete already tombstoned is
/// correctly dropped, and counting it as loss would make the numbers that do mean
/// loss useless. Only [`RecoveryStats::is_clean`] decides which is which.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryStats {
    /// Update intents whose base partition was in no archive and in no earlier log
    pub orphaned_updates: u64,
    /// Update intents that targeted a row a delete had already tombstoned
    ///
    /// This is not data loss - the row was meant to be gone.
    pub updates_after_delete: u64,
    /// Intent log entries that could not be replayed at all
    pub unreplayable_entries: u64,
    /// Intent logs whose reader stopped early on a truncated or corrupt tail
    pub truncated_logs: u64,
}

impl RecoveryStats {
    /// Check whether recovery discarded anything that counted as data
    #[must_use]
    pub fn is_clean(&self) -> bool {
        // an update dropped onto a deleted row is not loss, so it does not count here
        self.orphaned_updates == 0 && self.unreplayable_entries == 0 && self.truncated_logs == 0
    }

    /// Add another set of counts to this one
    ///
    /// # Arguments
    ///
    /// * `other` - The counts to add to ours
    pub fn merge(&mut self, other: Self) {
        // saturate rather than wrap, since a wrapped counter reads as a clean startup
        self.orphaned_updates = self.orphaned_updates.saturating_add(other.orphaned_updates);
        self.updates_after_delete = self
            .updates_after_delete
            .saturating_add(other.updates_after_delete);
        self.unreplayable_entries = self
            .unreplayable_entries
            .saturating_add(other.unreplayable_entries);
        self.truncated_logs = self.truncated_logs.saturating_add(other.truncated_logs);
    }
}

pub trait IntentReadSupport<T: RkyvSupport>: Sized + RkyvSupport + PartitionSupport {
    /// The intent type to use
    type Intent: RkyvSupport;

    /// Name the partitions an intent needs loaded before it can be replayed
    ///
    /// This only collects keys, it does not load them. The load is done once for
    /// every log at a time when no replay has happened yet, since a load that runs
    /// after a replay overwrites what that replay built.
    ///
    /// # Arguments
    ///
    /// * `read` - The intent to name the partitions of
    /// * `to_load` - The set of partition keys to add to
    fn scan_keys(read: &ReadResult, to_load: &mut HashSet<u64>) -> Result<(), ServerError>;

    /// Load a intent from a read and insert it into our map
    ///
    /// # Arguments
    ///
    /// * `read` - The archived intent to load
    /// * `generation` - The generation to load these intents as
    /// * `partitions` - The map to load our intents into
    /// * `memory_usage` - The total memory usage of of this shard
    /// * `stats` - The counts of what this recovery has discarded
    /// * `order` - The table's order index on this shard, which the replay keeps as an apply would,
    ///   when the table declares an order ([F164](../../../docs/src/features/order-index-at-apply.md))
    fn replay(
        read: &ReadResult,
        generation: u64,
        partitions: &mut ResidentPartitions<MaybeLoaded<Self>>,
        memory_usage: &mut Arc<RefCell<usize>>,
        stats: &mut RecoveryStats,
        order: Option<&crate::server::tables::storage::fs::order_index::OrderIndex>,
    ) -> Result<(), ServerError>;

    /// Apply an intent to this partition
    ///
    /// This will also return whether a partition should be pruned or not.
    ///
    /// # Arguments
    ///
    /// * `loaded` - The partitions loaded from their current archives
    /// * `key` - The key of the partition to apply intents to
    /// * `intents` - The intents to apply to this partition
    /// * `stats` - The counts of what this compaction has discarded
    fn apply_intents(
        loaded: &mut HashMap<u64, Self>,
        key: u64,
        intents: Vec<Self::Intent>,
        stats: &mut RecoveryStats,
    ) -> ShouldPrune;

    /// Whether a fold that begins with this intent leaves nothing of the partition before it
    ///
    /// A merge reads the archived copy of every partition it folds unless the first intent
    /// it folds for that partition replaces it whole: the fold's state after that intent is
    /// the same whatever was loaded, so the read would be thrown away
    /// ([O150](../../../../docs/src/appendix/optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole)).
    /// A kind whose intents add to their partition, or are judged against it, keeps the
    /// default, and every partition it folds is read.
    ///
    /// # Arguments
    ///
    /// * `first` - The first intent a merge folds for a partition
    fn replaces_whole(_first: &Self::Intent) -> bool {
        false
    }

    /// Whether an intent removes its partition's row, so a declared table's merge reads the partition's old copy
    /// to learn the entry it removes, where O150 would read none
    /// ([Resolved #436](../../../../docs/src/appendix/resolved/order-index-follows-its-merges.md))
    ///
    /// # Arguments
    ///
    /// * `_intent` - The intent
    fn deletes(_intent: &Self::Intent) -> bool {
        false
    }

    /// A partition of this type with no live row, for the fixture's erase fault
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    fn erased(key: u64) -> Self;

    /// Validate and deserialize a partition archived whole
    ///
    /// What a folded chain is read back with where the caller holds no bounds for rkyv's
    /// deserialize ([F61](../../../docs/src/features/fragmented-partitions.md)).
    ///
    /// # Arguments
    ///
    /// * `bytes` - The partition's archived bytes
    fn decode(bytes: &[u8]) -> Result<Self, ServerError>;

    /// Join the next record of a partition in pieces onto the records joined so far, its size counted
    /// as it goes, as the loader decodes a merge read a piece at a time
    /// ([O201](../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
    ///
    /// Only a sorted partition is ever written in pieces
    /// ([F133](../../../docs/src/features/bounded-records.md)), so any other kind refuses.
    ///
    /// # Arguments
    ///
    /// * `joined` - The records joined so far, none for the first
    /// * `later` - The next record
    ///
    /// # Errors
    ///
    /// A kind never written in pieces refuses every record.
    fn join_piece(_joined: Option<Self>, _later: Self) -> Result<Self, ServerError> {
        // no partition of this kind is ever in pieces, so a piece of one was written by another table
        Err(ServerError::GlommioGeneric(
            "a partition of this kind is never written in pieces".to_owned(),
        ))
    }

    /// Fold a fragment over a partition the loader joined from its pieces, its size counted from the fragment's
    /// rows as it goes, as the loader folds a get's chain of pieces a fragment a step
    /// ([O228](../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
    ///
    /// Only a sorted partition is ever written in pieces
    /// ([F133](../../../docs/src/features/bounded-records.md)), so any other kind refuses.
    ///
    /// # Arguments
    ///
    /// * `joined` - The partition its pieces were joined into, and the fragments before this one folded over
    /// * `fragment` - The next fragment, newer than all of it
    ///
    /// # Errors
    ///
    /// A kind never written in pieces refuses every fragment.
    fn fold_decoded(_joined: Self, _fragment: Self) -> Result<Self, ServerError> {
        // no partition of this kind is ever in pieces, so a chain of pieces of one was written by another table
        Err(ServerError::GlommioGeneric(
            "a partition of this kind is never written in pieces".to_owned(),
        ))
    }

    /// Build a fragment of a partition from its intents alone, without reading the partition
    ///
    /// A fragment holds the rows the intents wrote and a tombstone for each row they deleted,
    /// and is folded over the partition's base when it is read
    /// ([F61](../../../docs/src/features/fragmented-partitions.md)). Intents a fragment cannot
    /// carry - an update needs the row it changes - are handed back, and the partition is
    /// merged whole. The default carries none: a partition of one row gains nothing from one.
    ///
    /// A batch whose fragment would count past `max_bytes` is handed back too, so no fragment is
    /// a record past the bound a merge cuts partitions at
    /// ([F133](../../../../docs/src/features/bounded-records.md)).
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    /// * `intents` - The intents to write, in the order they were committed
    /// * `max_bytes` - The most bytes the fragment may count
    fn fragment(
        key: u64,
        intents: Vec<Self::Intent>,
        max_bytes: usize,
    ) -> Result<Self, Vec<Self::Intent>> {
        // nothing to write as a fragment for a partition of one row
        let _ = (key, max_bytes);
        Err(intents)
    }

    /// Whether a partition of this type is ever written in more than one record: a sorted one may
    /// be, an unsorted one, a row, never is, so no reader decodes one to find out
    /// ([F133](../../../../docs/src/features/bounded-records.md))
    const CUTS_RECORDS: bool = false;

    /// Archive this partition as the records a merge writes it in, in sort order
    ///
    /// One record, unless the partition is a sorted one whose archive passes `max_bytes`: that is
    /// cut into a base and the pieces its rows continue in, each a partition of the rows after the
    /// record before it, of at most `max_bytes` unless it holds one row alone, and at most
    /// `max_records` of them, larger once that many no longer hold it
    /// ([F133](../../../../docs/src/features/bounded-records.md)). `max_records` is what the table's
    /// map allows ([`crate::server::tables::storage::fs::ArchiveMap::base_records`], O164). The
    /// default is one record: an unsorted partition is one row, which cannot be cut.
    ///
    /// # Arguments
    ///
    /// * `max_bytes` - The most bytes one record holds
    /// * `max_records` - The most records the partition is written in
    fn into_records(self, max_bytes: usize, max_records: usize) -> Result<Vec<AlignedVec>, ServerError> {
        // a partition of one row is its one record, however large
        let _ = (max_bytes, max_records);
        Ok(vec![RkyvSupport::serialize(&self)?])
    }

    /// Judge the records a snapshot carries under one key as this partition's base and its pieces
    ///
    /// From snapshot format 4 a partition in pieces travels as its records, in a row, its base first
    /// ([O166](../../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)),
    /// and an install writes them as they came, so it holds them to what a merge's cut makes them and
    /// every reader of pieces depends on. Each is validated as this type before it is judged. The
    /// default refuses more than one: an unsorted partition is one row, never cut.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key, which a refusal names
    /// * `records` - Its records as the file carries them, each validated
    ///
    /// # Errors
    ///
    /// Says why the records cannot be this partition's.
    fn check_pieces(key: u64, records: &[&<Self as Archive>::Archived]) -> Result<(), ServerError> {
        // one record is a whole partition, and a partition of this type is never more
        if records.len() > 1 {
            return Err(ServerError::GlommioGeneric(format!(
                "the snapshot carries partition {key:016x} in {} records, and a partition of its table is never cut",
                records.len()
            )));
        }
        Ok(())
    }

    /// How many live rows this partition holds, which a writer that archives it keeps in its archive map's
    /// slot so a count takes them from there; none for a type that keeps no count
    /// ([O203](../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)).
    /// The default keeps none: an unsorted partition is one row, which a count takes from its entry
    /// alone ([O185](../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)).
    fn live_rows(&self) -> Option<u32> {
        // a type with no count to keep
        None
    }

    /// How many live rows one archived record of this partition holds, which an install and an archive
    /// pass count from a record they hold validated; none for a type that keeps no count (O203)
    ///
    /// # Arguments
    ///
    /// * `archived` - The record, validated
    fn archived_rows(_archived: &<Self as Archive>::Archived) -> Option<u32> {
        // a type with no count to keep
        None
    }

    /// How many live rows one record of this partition holds, validated from its bytes, which an archive
    /// pass counts a chain it folded by; none for a type that keeps no count (O203)
    ///
    /// # Arguments
    ///
    /// * `bytes` - The record's payload, at an archive's alignment
    ///
    /// # Errors
    ///
    /// Fails if the bytes are not a partition of this type.
    fn record_rows(_bytes: &[u8]) -> Result<Option<u32>, ServerError> {
        // a type with no count to keep reads nothing
        Ok(None)
    }

    /// Whether a partition of this type is ever archived with a fields record beside it: its row
    /// keeps some of its bytes apart, which a walk of fields alone never reads
    /// ([F155](../../../../docs/src/features/listing-fields-apart.md)). A bucket's `ObjectMeta`
    /// partition alone is.
    const KEEPS_FIELDS_APART: bool = false;

    /// This partition's fields record: the partition archived with the bytes its row keeps apart
    /// left out, or none when it keeps nothing apart (F155)
    ///
    /// A merge, a pass and an install make it from the partition they write, and keep it only when
    /// it is at most half that partition's record.
    fn fields_record(&self) -> Result<Option<AlignedVec>, ServerError> {
        // a partition that keeps nothing apart has no fields record
        Ok(None)
    }

    /// Fold a fragment over this partition, the fragment being the newer
    ///
    /// # Arguments
    ///
    /// * `fragment` - The fragment, as `fragment` built it
    fn fold(&mut self, fragment: Self) {
        // a type that writes no fragments is replaced whole by a newer copy
        *self = fragment;
    }

    /// Fold every record after this partition's base over it in one pass: its pieces in sort order,
    /// then its fragments oldest first, as [`IntentReadSupport::fold`] folds each one
    ///
    /// A partition in many records is walked once for all of them, where a fold a record walked the
    /// whole partition at each, so a merge's load of a partition in 945 records walked it about 470
    /// times ([item 474](../../../../docs/src/appendix/resolved/pieces-folded-in-one-pass.md)). The default folds them one at a time, which is one pass for a type that
    /// folds by replacing itself.
    ///
    /// # Arguments
    ///
    /// * `later` - The records after the base, deserialized, in the order a fold takes them
    fn fold_all(&mut self, later: Vec<Self>) {
        // each in turn, the newest last
        for record in later {
            self.fold(record);
        }
    }

    /// The key a merge places a write to a partition in pieces by: a sorted partition's sort key, at which
    /// every intent writes one row and below which every piece's rows begin
    /// ([O167](../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)).
    /// A kind never cut into records names `()` and places nothing.
    type Place: Ord + Clone + std::fmt::Debug;

    /// Where an intent writes in a partition cut into records, or none for a kind that is never cut
    ///
    /// # Arguments
    ///
    /// * `_intent` - The intent
    fn place_of(_intent: &Self::Intent) -> Option<Self::Place> {
        // a partition of one row is never cut, so nothing of it is placed
        None
    }

    /// Validate one record of this partition and read its first place alone, or none for a record that
    /// holds no row (O167)
    ///
    /// # Arguments
    ///
    /// * `record` - The record's archived bytes, its checksum verified
    fn first_place(record: &[u8]) -> Result<Option<Self::Place>, ServerError> {
        // a record of a kind never cut names no place
        let _ = record;
        Ok(None)
    }

    /// Every place this partition holds a row or a tombstone at, in order: what a fragment writes (O167)
    fn places(&self) -> Vec<Self::Place> {
        // a kind never cut places nothing
        Vec::new()
    }

    /// Cut this partition at places in ascending order into one more part than there are places: its
    /// rows before the first, then its rows from each place up to the next (O167)
    ///
    /// The default is the partition alone, which a kind never cut is asked for with no places.
    ///
    /// # Arguments
    ///
    /// * `cuts` - The places to cut at, ascending and distinct
    fn split_at_places(self, cuts: &[Self::Place]) -> Vec<Self> {
        // a kind never cut is never asked to cut at a place
        debug_assert!(cuts.is_empty(), "a partition of a kind never cut was cut at {} places", cuts.len());
        vec![self]
    }

    /// Apply intents to this partition alone, as [`IntentReadSupport::apply_intents`] applies them to a
    /// partition it holds, and hand back what is left of it, or none once it holds nothing
    ///
    /// What a merge applies a batch to each piece of a partition in pieces with, once the batch is split by
    /// the pieces its places land in (O167).
    ///
    /// # Arguments
    ///
    /// * `key` - The key of the partition the piece is of
    /// * `intents` - The intents that land in it, in the order they were committed
    /// * `stats` - The counts of what this compaction has discarded
    fn apply_alone(self, key: u64, intents: Vec<Self::Intent>, stats: &mut RecoveryStats) -> Option<Self> {
        // the piece as the one partition a job holds, the intents applied to it as to any
        let mut loaded = HashMap::with_capacity(1);
        loaded.insert(key, self);
        match Self::apply_intents(&mut loaded, key, intents, stats) {
            // nothing of it is left
            ShouldPrune::Yes => None,
            // what is left of it
            ShouldPrune::No => loaded.remove(&key),
        }
    }

    /// Get the partition key for a specific intent
    fn partition_key_and_intent(read: &ReadResult) -> Result<(u64, Self::Intent), ServerError>
    where
        for<'a> <Self::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >;

    /// Get the partition key for an intent that arrived as bytes, validating them first
    ///
    /// The compactor's reader of a replicated command's payload
    /// ([F40](../../../docs/src/features/replication.md)): the bytes crossed a process
    /// boundary, so they are checked rather than accessed in place, and copied into an aligned
    /// buffer first because a command's payload is not aligned for an archive.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The intent's bytes
    fn partition_key_and_intent_checked(bytes: &[u8]) -> Result<(u64, Self::Intent), ServerError>
    where
        for<'a> <Self::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >;
}

/// A map of of archives across all tables
#[derive(Debug)]
pub struct FullArchiveMap<N: TableNameSupport> {
    /// The map of archive for each table
    map: RefCell<HashMap<N, ArchiveMapKinds>>,
    /// Whether the shard's merges write fields records, given to every table's map as it is made,
    /// so a merge at the start is gated as every later one is
    /// ([F155](../../../docs/src/features/listing-fields-apart.md))
    fields_gate: RefCell<Option<crate::server::tables::storage::fs::map::FieldsGate>>,
}

impl<N: TableNameSupport> Default for FullArchiveMap<N> {
    fn default() -> Self {
        FullArchiveMap {
            map: RefCell::new(HashMap::default()),
            fields_gate: RefCell::new(None),
        }
    }
}

impl<N: TableNameSupport> FullArchiveMap<N> {
    /// Insert a new archive map into our full archive map, giving it the shard's fields gate
    pub fn insert(&self, table_name: N, map: ArchiveMapKinds) {
        // a table made after the gate was decided is gated as the ones before it (F155)
        if let Some(gate) = self.fields_gate.borrow().as_ref() {
            let ArchiveMapKinds::FileSystem(fs_map) = &map;
            fs_map.set_fields_gate(gate.clone());
        }
        self.map.borrow_mut().insert(table_name, map);
    }

    /// Give every table's archives the pace of the device they are on, and the slot this shard
    /// counts its foreground reads in there ([F119](../../../docs/src/features/scan-pacing.md)), and
    /// its maps the pace of the device they lie on, which its order index's reads take
    /// ([Resolved #443](../../../docs/src/appendix/resolved/ordered-index-paced-by-its-own-device.md))
    ///
    /// # Arguments
    ///
    /// * `paces` - Every device's pace on this node
    /// * `slot` - This shard's slot, its id on this node
    pub fn pace_every(&self, paces: &crate::server::scans::Paces, slot: usize) {
        // each table's archives by the device their directory is on
        for map in self.map.borrow().values() {
            let ArchiveMapKinds::FileSystem(fs_map) = map;
            if let Some(pace) = paces.of(&fs_map.archive_dir()) {
                fs_map.set_pace(pace, slot);
            }
            // and its maps by theirs, the same pace where both roots are on one device
            if let Some(pace) = paces.of(&fs_map.maps_dir()) {
                fs_map.set_maps_pace(pace);
            }
            // and its intent log by its own, whose writes and syncs it counts there as Standard I/O (F175)
            if let Some(pace) = paces.of(&fs_map.intent_dir()) {
                fs_map.set_log_pace(pace);
            }
        }
    }

    /// Tell every table's archives whether their merges write fields records, which their shard
    /// decides before it makes its tables ([F155](../../../docs/src/features/listing-fields-apart.md))
    ///
    /// # Arguments
    ///
    /// * `gate` - A standalone node's, or a cluster node's map
    pub fn gate_fields_every(&self, gate: &crate::server::tables::storage::fs::map::FieldsGate) {
        // kept for every table made after this, and given to every one made before
        *self.fields_gate.borrow_mut() = Some(gate.clone());
        for map in self.map.borrow().values() {
            let ArchiveMapKinds::FileSystem(fs_map) = map;
            fs_map.set_fields_gate(gate.clone());
        }
    }

    /// What every table's archives have seen of their own integrity, folded
    ///
    /// The reads are counted on each table's map, since that is what every reader of a
    /// table's archives shares ([F44](../../../docs/src/features/repair.md)).
    #[must_use]
    pub fn integrity(&self) -> IntegrityStats {
        // fold every filesystem map's counters
        let mut folded = IntegrityStats::default();
        for map in self.map.borrow().values() {
            let ArchiveMapKinds::FileSystem(fs_map) = map;
            folded.checksum_failures += fs_map.integrity.checksum_failures.get();
            folded.unverified_reads += fs_map.integrity.unverified_reads.get();
            folded.archives_missing += fs_map.integrity.archives_missing.get();
            folded.fields_fallbacks += fs_map.integrity.fields_fallbacks.get();
        }
        folded
    }

    /// The bytes and partitions a table's archives hold per tablet, indexed by tablet
    ///
    /// What a shard's report weighs each group by and counts its partitions from: one pass
    /// over the table's archive map, summing every partition's archived size onto its tablet
    /// and counting it there ([F46](../../../docs/src/features/capacity-rebalancing.md),
    /// [F52](../../../docs/src/features/cluster-stats.md)). Empty for a table with no map.
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table
    #[must_use]
    pub fn tablet_usage(&self, table_name: N) -> fs::TabletUsage {
        let map = self.map.borrow();
        let Some(ArchiveMapKinds::FileSystem(fs_map)) = map.get(&table_name) else {
            return fs::TabletUsage::default();
        };
        fs_map.tablet_usage()
    }

    /// The bytes, partitions and chains a table's archives hold over a group's tablets, summed in
    /// place from its map's counters, nothing copied
    /// ([O199](../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
    /// Nothing for a table with no map.
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table
    /// * `tablets` - The group's tablets
    #[must_use]
    pub fn group_usage(&self, table_name: N, tablets: &[u16]) -> fs::GroupUsage {
        let map = self.map.borrow();
        let Some(ArchiveMapKinds::FileSystem(fs_map)) = map.get(&table_name) else {
            return fs::GroupUsage::default();
        };
        fs_map.usage_over(tablets)
    }

    /// The bytes, partitions and chains a table's archives hold on this shard, summed in place from
    /// its map's counters ([F182](../../../docs/src/features/standalone-stats.md)). Nothing for a
    /// table with no map.
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table
    #[must_use]
    pub fn table_usage(&self, table_name: N) -> fs::GroupUsage {
        let map = self.map.borrow();
        let Some(ArchiveMapKinds::FileSystem(fs_map)) = map.get(&table_name) else {
            return fs::GroupUsage::default();
        };
        fs_map.usage_total()
    }

    /// Which state a table's usage counters are in, so a sum taken over them is taken again only
    /// once they changed; none for a table with no map
    /// ([O199](../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table
    #[must_use]
    pub fn usage_version(&self, table_name: N) -> Option<fs::UsageVersion> {
        let map = self.map.borrow();
        let ArchiveMapKinds::FileSystem(fs_map) = map.get(&table_name)?;
        Some(fs_map.usage_version())
    }

    /// A table's archive map, if the table has one
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table
    #[must_use]
    pub fn archive_map(&self, table_name: N) -> Option<Arc<fs::ArchiveMap>> {
        let map = self.map.borrow();
        let ArchiveMapKinds::FileSystem(fs_map) = map.get(&table_name)?;
        Some(fs_map.clone())
    }

    /// The bytes every table's archive map index holds, estimated from their capacities
    #[must_use]
    pub fn index_bytes(&self) -> usize {
        self.map
            .borrow()
            .values()
            .map(|map| {
                let ArchiveMapKinds::FileSystem(fs_map) = map;
                fs_map.index_bytes()
            })
            .sum()
    }

    /// What every declared table's order index on this shard holds and has done, summed
    /// ([F164](../../../docs/src/features/order-index-at-apply.md))
    pub fn order_stats(&self) -> crate::shared::protocol::stats::OrderStats {
        let mut stats = crate::shared::protocol::stats::OrderStats::default();
        for map in self.map.borrow().values() {
            let ArchiveMapKinds::FileSystem(fs_map) = map;
            if let Some(order) = fs_map.order() {
                stats.absorb(&order.stats());
            }
        }
        stats
    }

    /// Whether a table's archives hold any partition of some tablets
    ///
    /// What says a shard once held a group when its checkpoint is gone with its log
    /// ([Resolved #99](../../../docs/src/appendix/resolved/durable-log-reversion.md)).
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table
    /// * `tablets` - The tablets
    #[must_use]
    pub fn holds_any(&self, table_name: N, tablets: &[u16]) -> bool {
        // a table with no map holds nothing
        let map = self.map.borrow();
        let Some(ArchiveMapKinds::FileSystem(fs_map)) = map.get(&table_name) else {
            return false;
        };
        // any partition of the named tablets, from the counters the map keeps per tablet
        fs_map.holds_any(tablets)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Loaders {
    /// A Filesystem loader
    FileSystem,
    /// No loader at all
    ///
    /// A storage engine that never writes has nothing to read back, so it has no loader to
    /// spawn. This is a variant rather than an `Option` because the shard keys the set of
    /// loaders it has already spawned on this type, and a table reporting a kind it does not
    /// actually need would claim that kinds slot without filling it.
    None,
}

impl std::fmt::Display for Loaders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Loaders::FileSystem => write!(f, "FileSystem"),
            Loaders::None => write!(f, "None"),
        }
    }
}

/// Link every query a partition read released to that read, except the one that asked for it
///
/// A load serves every query parked on its partition, so it cannot be the child of more than one
/// of them. The query that asked for the read is already its parent - `block_on_load` requests the
/// load and then parks, so it is the first entry in the parked list - and the rest get a
/// `follows_from`, which is an OpenTelemetry span link. That is the honest shape for a fan in: a
/// reader following any of those queries can reach the read that unblocked it, and the read is
/// still counted once, under the query that caused it.
///
/// # Arguments
///
/// * `released` - The queries this read released, in the order they parked
/// * `read` - The span of the read that released them
pub fn link_released<Q>(released: &[(QueryMetadata, Q)], read: &Span) {
    // the first entry asked for this read and is already its parent, and a span that follows
    // its own child is a cycle rather than a link
    for (meta, _) in released.iter().skip(1) {
        meta.span.follows_from(read);
    }
}

/// The different messages to and from loaders
///
/// This is `Clone` but no longer `Copy`: a request carries the span of the query that asked for
/// it, so the read a loader performs lands in that query's trace rather than in one of its own
/// ([Resolved #89](../../../docs/src/appendix/resolved/fragmented-query-traces.md)).
#[derive(Debug, Clone)]
pub enum LoaderMsg<N: TableNameSupport> {
    /// A request to read a partition from disk
    Request {
        /// The table the partition to read belongs to
        table_name: N,
        /// The partition to read
        partition_id: u64,
        /// The span of the query that asked for this read
        ///
        /// A load serves every query parked on its partition, and this is the one that asked
        /// for it - so the read is a child of this span, and the others the load releases are
        /// linked to it instead. See `PersistentTable::load_partition`.
        span: Span,
        /// Whether the read is for a merge under rows the table holds over the archive, whose pieces
        /// the loader deserializes in its own task, a step each, rather than handing them on to be held
        /// in place
        /// ([O201](../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
        merge: bool,
        /// The level of the query that asked for the read, whose task queue the read runs in, and the level its
        /// outcome waits at in the inbox, which every query parking on the read raises to its own
        /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md),
        /// [Resolved #513 and #514](../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
        level: LoadLevel,
    },
    /// A request to decode a partition its table holds in place in pieces, a step each, for a write that would
    /// otherwise deserialize every piece in one call on the shard's loop: the pieces are the table's own buffers,
    /// handed over by handle with the validation each had, and nothing is read from disk
    /// ([O227](../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
    Decode {
        /// The table the partition belongs to
        table_name: N,
        /// The partition
        partition_id: u64,
        /// The span of the write that asked for the decode
        span: Span,
        /// Every piece the table holds, in sort order, each as its validation found it
        pieces: Vec<CheckedRecord>,
        /// The level the decoded copy waits at in the inbox, raised as a read's is (Resolved #513 and #514)
        level: LoadLevel,
    },
    /// Shutdown this loader
    Shutdown,
}

/// The different storage engine archive maps
#[derive(Debug)]
pub enum ArchiveMapKinds {
    /// The archive map for filesystem based storage engines
    FileSystem(Arc<fs::ArchiveMap>),
}

/// An storage archive map that has been filtered down a single type
pub struct FilteredFullArchiveMap<N: TableNameSupport, M> {
    /// The map of archive for each table
    map: RefCell<HashMap<N, Arc<M>>>,
}

pub trait StorageSupport: Sized {
    /// The settings for this storage engine
    type Settings;

    /// The archive map this storage engine uses
    type ArchiveMap;

    /// The database type this storage engine is associated with
    type Database: ShoalDatabase;

    /// Create a new instance of this storage engine
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The id of the shard that owns this table
    /// * `conf` - The Shoal config
    /// * `medium_priority` - The medium priority task queue
    /// * `merge_priority` - The queue a table's merges run in, at a goal that makes their steps' yields real
    ///   ([O192](../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
    #[allow(async_fn_in_trait)]
    async fn new<
        P: IntentReadSupport<R> + 'static,
        R: PartitionKeySupport + 'static,
        N: TableNameSupport,
    >(
        shard_name: &str,
        table_name: N,
        shard_table_name: <Self::Database as ShoalDatabase>::TableNames,
        shard_archive_map: &FullArchiveMap<N>,
        conf: &Conf,
        medium_priority: TaskQueueHandle,
        merge_priority: TaskQueueHandle,
        shard_local_tx: &AsyncSender<ServerMsg<Self::Database>>,
    ) -> Result<Self, ServerError>
    where
        <P as Archive>::Archived: rkyv::Deserialize<P, Strategy<Pool, rkyv::rancor::Error>>,
        <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <P as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
        for<'a> <P::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >;

    /// Get a tables config or use default settings
    ///
    /// # Arguments
    ///
    /// * `conf` - The shoal config to get settings from
    fn get_settings<T: PartitionKeySupport>(conf: &Conf) -> Result<Self::Settings, ServerError>;

    /// Fold every intent log a shard left for a table into its archives, with no table resident
    ///
    /// The rehome's first step on a standalone node
    /// ([F47](../../../docs/src/features/local-rehome.md)): after it the shard's data for the
    /// table is archives and a map, which every later step copies as opaque bytes. An engine
    /// with no logs folds nothing. Returns how many partitions were written.
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The name of the shard whose logs are folded
    /// * `shard_table_name` - The table, as the shard's messages name it
    /// * `conf` - The Shoal config
    #[allow(async_fn_in_trait)]
    async fn fold_intents<P: IntentReadSupport<R> + 'static, R: PartitionKeySupport + 'static>(
        shard_name: &str,
        shard_table_name: <Self::Database as ShoalDatabase>::TableNames,
        conf: &Conf,
    ) -> Result<u64, ServerError>
    where
        <P as Archive>::Archived: rkyv::Deserialize<P, Strategy<Pool, rkyv::rancor::Error>>,
        <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <P as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
        for<'a> <P::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >;

    /// Write every archived partition some shards hold of a table as one snapshot file
    ///
    /// The export of a standalone node
    /// ([F49](../../../docs/src/features/backup-and-recovery.md)): after a fold, the shards'
    /// data for the table is archives and a map, and this writes every live record of every
    /// shard named into one file in the snapshot format a restore reads, in key order, under
    /// the provenance given. An engine with no archives has nothing to export. Returns the
    /// manifest of the file written.
    ///
    /// # Arguments
    ///
    /// * `shard_names` - The shards whose archives are exported
    /// * `conf` - The Shoal config
    /// * `path` - The file to write
    /// * `provenance` - Where the export is made and which file format it is written in
    /// * `group` - The group the file is written under, which a restore ignores
    /// * `table_fingerprint` - The table's own fingerprint, for the header and the manifest
    #[allow(async_fn_in_trait)]
    async fn export_archives<P: IntentReadSupport<R> + 'static, R: PartitionKeySupport + 'static>(
        shard_names: &[String],
        conf: &Conf,
        path: &std::path::Path,
        provenance: &crate::server::replication::snapshot::SnapshotProvenance,
        group: crate::shared::identity::GroupId,
        table_fingerprint: u64,
    ) -> Result<crate::server::replication::snapshot::SnapshotManifest, ServerError>
    where
        <P as Archive>::Archived: rkyv::Deserialize<P, Strategy<Pool, rkyv::rancor::Error>>,
        <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <P as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
        for<'a> <P::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >;

    /// Commit an operation to this storages intent log
    ///
    /// # Arguments
    ///
    /// * `data` - The data to commit
    #[allow(async_fn_in_trait)]
    async fn commit<D: RkyvSupport>(&mut self, data: &D) -> Result<u64, ServerError>;

    /// Get how this storage engine makes a committed intent durable
    ///
    /// A stage record carries this rather than letting a report assume the default, since
    /// an engine acknowledging on a landed write has no fdatasync stage at all and showing
    /// one for it would be fiction.
    fn durability(&self) -> StageDurability;

    /// Fill in the durability stages for a response that has just been released
    ///
    /// The phases between a commit returning and its response coming back are intervals of
    /// the intent log rather than properties of a query, so they are looked up here by the
    /// offset the response parked at instead of being stamped as they happen.
    ///
    /// # Arguments
    ///
    /// * `stamps` - The stamps to fill in, already carrying their commit offset
    #[cfg(feature = "stage-profile")]
    fn fill_durability(&self, stamps: &mut StageStamps);

    /// Check if this intent log has grown past the size it rotates at
    ///
    /// This is the synchronous half of [`StorageSupport::compact_if_needed`], split out
    /// so a caller can ask whether a rotation is due without paying for the async sweep
    /// that performs one. It has to stay cheap enough to call on every message.
    fn compaction_due(&self) -> bool;

    /// Make the next write or fdatasync of this table's intent log fail as a device error would
    ///
    /// For the tests of a log that fails
    /// ([Resolved #122](../../../docs/src/appendix/resolved/intent-log-failure.md)). An engine
    /// with no log of its own has nothing to fail and ignores it.
    ///
    /// # Arguments
    ///
    /// * `_fault` - Which IO fails
    #[doc(hidden)]
    fn inject_log_fault(&mut self, _fault: LogFault) {}

    /// Set our intent log to be compact if its needed
    ///
    /// Returns how far this tables intent log has been made durable. A log that failed a write
    /// or an fdatasync is reported in that progress rather than as an error, so the table can
    /// answer its own writes and its shard carries on serving everything else
    /// ([Resolved #122](../../../docs/src/appendix/resolved/intent-log-failure.md)).
    ///
    /// # Arguments
    ///
    /// * `force` - Whether to force a compaction of the intent logs
    #[allow(async_fn_in_trait)]
    async fn compact_if_needed<T: PartitionKeySupport>(
        &mut self,
        force: bool,
    ) -> Result<FlushProgress, ServerError>;

    /// Flush all currently pending writes to storage
    #[allow(async_fn_in_trait)]
    async fn flush(&mut self) -> Result<(), ServerError>;

    /// Read an intent log from storage
    ///
    /// Returns the counts of everything this recovery had to discard.
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The name of the shard to read intents for
    /// * `conf` - A Shoal config
    /// * `partitions` - The map of partitions to load read our intent data into
    /// * `memory_usage` - The memory usage for this node
    #[allow(async_fn_in_trait)]
    async fn read_intents<T: IntentReadSupport<R> + PartitionSupport, R: PartitionKeySupport>(
        &mut self,
        conf: &Conf,
        generation: u64,
        partitions: &mut ResidentPartitions<MaybeLoaded<T>>,
        memory_usage: &mut Arc<RefCell<usize>>,
    ) -> Result<RecoveryStats, ServerError>
    where
        // a partition read during recovery is validated as it is wrapped, so this is where
        // the bound that used to sit on each individual read now lives
        for<'a> <T as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >;

    /// Get the type of loader this storage kind requires
    fn loader_kind() -> Loaders;

    /// Spawn a loader for this storage type if not yet spawned
    #[allow(async_fn_in_trait)]
    async fn spawn_loader(
        &self,
        table_map: &FullArchiveMap<<Self::Database as ShoalDatabase>::TableNames>,
        loader_rx: &AsyncReceiver<LoaderMsg<<Self::Database as ShoalDatabase>::TableNames>>,
        shard_local_tx: &AsyncSender<ServerMsg<Self::Database>>,
    ) -> Result<(), ServerError>;

    /// Load a partition from disk if it exists
    ///
    /// Returns true if a partition exists and will be loaded from disk and
    /// false if it does not and wont.
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table the partition to read belongs to
    /// * `partition_id` - The partition to read
    /// * `span` - The span of the query asking for this read, which the read hangs off
    /// * `merge` - Whether the read is for a merge under rows the table holds over the archive (O201)
    /// * `level` - The level of the query asking for this read, whose task queue the read runs in, and the level its
    ///   answer waits at, raised by whatever parks on it
    ///   ([F174](../../../docs/src/features/latency-levels-in-the-shard.md), Resolved #513 and #514)
    /// * `loader_tx` - The channel to send load requests on
    #[allow(async_fn_in_trait)]
    async fn load_partition<N: TableNameSupport>(
        &self,
        table_name: N,
        partition_id: u64,
        span: &Span,
        merge: bool,
        level: LoadLevel,
        loader_tx: &AsyncSender<LoaderMsg<N>>,
    ) -> Result<bool, ServerError>;

    /// Have the loader decode a partition its table holds in place in pieces, a step each, for a write, saying
    /// whether it will
    /// ([O227](../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
    ///
    /// The decoded copy lands as a read does, a [`PartitionRead::Decoded`](crate::server::tables::PartitionRead).
    /// An engine with no loader to decode with says no, and its table deserializes the pieces itself.
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table the partition belongs to
    /// * `partition_id` - The partition
    /// * `span` - The span of the write asking for the decode, which the decode hangs off
    /// * `pieces` - Every piece the table holds, as its validation found it
    /// * `level` - The level the decoded copy waits at, raised by whatever parks on it (Resolved #513 and #514)
    /// * `loader_tx` - The channel to send the request on
    #[allow(async_fn_in_trait)]
    async fn decode_resident<N: TableNameSupport>(
        &self,
        _table_name: N,
        _partition_id: u64,
        _span: &Span,
        _pieces: Vec<CheckedRecord>,
        _level: LoadLevel,
        _loader_tx: &AsyncSender<LoaderMsg<N>>,
    ) -> Result<bool, ServerError> {
        // nothing to decode with, so the table decodes them itself
        Ok(false)
    }

    /// Load a partition from disk if it exists directly
    ///
    /// This doesn't use the loader channel and instead returns the Partition data.
    #[allow(async_fn_in_trait)]
    async fn load_partition_direct(
        &self,
        partition_id: u64,
    ) -> Result<Option<crate::server::tables::PartitionBytes>, ServerError>;

    /// Every partition key this engine holds an archived copy of
    ///
    /// What a digest reads beside the resident partitions, so a replica that was restarted or
    /// installed a snapshot - and so holds nothing in memory - hashes the same state as one
    /// that applied every write itself ([F43](../../../docs/src/features/node-recovery.md)).
    /// An engine that stores nothing has none.
    #[allow(async_fn_in_trait)]
    async fn archived_keys(&self) -> Result<Vec<u64>, ServerError> {
        Ok(Vec::new())
    }

    /// Whether this engine may hold an archived copy of a partition, answered from memory alone
    ///
    /// What the digest and a canonical cut ask of a sorted partition a write started before its
    /// archive was read: one this rules out is the whole of itself and is hashed as it is, and one
    /// it does not is folded over its archived record first
    /// ([item 241](../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)). Never
    /// false for a partition the engine holds a record of; true where it cannot tell, which costs
    /// a cut a copy and never a wrong digest, so an engine that does not answer is asked for every
    /// such partition.
    ///
    /// # Arguments
    ///
    /// * `partition_id` - The partition
    fn may_hold_archived(&self, partition_id: u64) -> bool {
        let _ = partition_id;
        true
    }

    /// Collect where every archived partition of some tablets lives, apart from the resident ones
    ///
    /// The archived half of a canonical cut ([F44](../../../docs/src/features/repair.md)):
    /// taken on the loop while the map is what it is at the boundary, with a shared handle per
    /// distinct archive carrying its format ([F120](../../../docs/src/features/one-operation-a-record-read.md)),
    /// so the task that reads it afterwards reads and verifies the state at the boundary however
    /// the map moves. An engine that stores nothing collects nothing.
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    /// * `resident` - The keys the table already hashed from memory
    #[allow(async_fn_in_trait)]
    async fn archived_cut(
        &self,
        tablets: &[u16],
        resident: &HashSet<u64>,
    ) -> Result<ArchivedCut, ServerError> {
        let _ = (tablets, resident);
        Ok(ArchivedCut::empty())
    }

    /// The archived half of one page of a walk: the map's index over a key range, as it stands now
    ///
    /// Taken on the loop in the same step as the table's capture of its resident partitions, so
    /// the two describe one moment ([F87](../../../docs/src/features/tablet-walk.md)). An engine
    /// that stores nothing has nothing archived, and its tables walk their resident partitions.
    ///
    /// # Arguments
    ///
    /// * `start` - The first key of the range
    /// * `end` - The last key of the range
    /// * `read_on` - How far its view may read the map ahead of its range
    ///   ([O181](../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
    fn archived_walk(
        &self,
        start: u64,
        end: u64,
        read_on: &crate::server::tables::walk::ReadOn,
    ) -> crate::server::tables::walk::ArchivedWalk {
        let _ = (start, end, read_on);
        crate::server::tables::walk::ArchivedWalk::empty()
    }

    /// The archived half of one page of a walk of named keys: the map's index at exactly those keys, as
    /// it stands now, handed out in the order the walk names them
    /// ([O197](../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    ///
    /// Taken on the loop in the same step as the table's capture of its resident partitions, as
    /// [`StorageSupport::archived_walk`] is. An engine that stores nothing has nothing archived.
    ///
    /// # Arguments
    ///
    /// * `named` - The keys the page walks
    fn archived_walk_points(
        &self,
        named: std::sync::Arc<crate::server::tables::walk::NamedKeys>,
    ) -> crate::server::tables::walk::ArchivedWalk {
        let _ = named;
        crate::server::tables::walk::ArchivedWalk::empty()
    }

    /// Whether this engine's archives hold any partition of a tablet, from counters it keeps and
    /// never from its index: what lets a scan's page skip a tablet that holds nothing without
    /// reading it ([F141](../../../docs/src/features/scan-pages-over-tablets.md)). An engine that
    /// stores nothing holds none.
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn archive_holds_tablet(&self, tablet: u16) -> bool {
        let _ = tablet;
        false
    }

    /// How many partitions this engine's archives count on a tablet, from counters it keeps and never
    /// from its index: what a capture step judges a tablet small enough to take ahead of its walk by
    /// ([O174](../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)).
    /// An engine that stores nothing counts none.
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn archive_tablet_partitions(&self, tablet: u16) -> u64 {
        let _ = tablet;
        0
    }

    /// Note the WAL generation a replicated command is applied in
    ///
    /// On a cluster node the shard's shared WAL is the log and this engine writes none of its
    /// own, so the generation a partition is stamped with is the WAL's and the engine has to be
    /// told it ([F40](../../../docs/src/features/replication.md)). An engine with a log of its
    /// own ignores this.
    ///
    /// # Arguments
    ///
    /// * `generation` - The WAL's active generation
    fn observe_generation(&mut self, generation: u64) {
        let _ = generation;
    }

    /// The channel this engine's compactor takes jobs on, if it has one
    ///
    /// The shard hands a sealed WAL segment to every table's compactor through this
    /// ([F40](../../../docs/src/features/replication.md)); an engine that stores nothing has
    /// nobody to hand it to.
    fn compaction_sink(&self) -> Option<AsyncSender<CompactionJob>> {
        None
    }

    /// Open this table's order index on this shard, beside its archive map, its delta charged to
    /// the shard's memory: what a table that declares an order keeps its entries in
    /// ([F164](../../../docs/src/features/order-index-at-apply.md))
    ///
    /// An engine that stores nothing keeps no index, and a declared order is refused on its tables.
    ///
    /// # Arguments
    ///
    /// * `memory_usage` - The shard's memory usage
    ///
    /// # Errors
    ///
    /// An index whose files cannot be read refuses the table's start.
    #[allow(async_fn_in_trait)]
    async fn open_order_index(&mut self, memory_usage: &Arc<RefCell<usize>>) -> Result<(), ServerError> {
        let _ = memory_usage;
        Ok(())
    }

    /// This table's order index on this shard, none when it keeps none (F164)
    fn order_index(&self) -> Option<std::rc::Rc<crate::server::tables::storage::fs::order_index::OrderIndex>> {
        None
    }

    /// Give this engine how a record of its table is made into its order index entry, so its
    /// compactor makes a tablet's entries again from the records it installs
    /// ([F165](../../../docs/src/features/order-index-carried.md))
    ///
    /// # Arguments
    ///
    /// * `encoder` - The table's encoder
    fn set_order_encoder(&self, encoder: crate::server::tables::storage::fs::map::OrderEncodeFn) {
        let _ = encoder;
    }

    /// Shutdown this storage engine
    #[allow(async_fn_in_trait)]
    async fn shutdown(self) -> Result<(), ServerError>;
}

#[cfg(test)]
mod tests {
    use super::{PendingResponse, QueryMetadata, RecoveryStats};
    use crate::server::stage_profile::{StageStamps, Stamp};
    use crate::shared::responses::ResponseAction;
    use std::sync::{Arc, Mutex};
    use tracing::span::{Attributes, Id};
    use tracing::Span;
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
    use uuid::Uuid;

    /// Build a pending response queue holding one entry per position
    ///
    /// # Arguments
    ///
    /// * `positions` - The durable positions to park entries at
    fn queue_at(positions: &[u64]) -> PendingResponse<()> {
        // build a queue big enough to hold every entry
        let mut pending = PendingResponse::with_capacity(positions.len());
        // park one insert response at each position
        for (index, pos) in positions.iter().enumerate() {
            let meta = QueryMetadata {
                client: Uuid::new_v4(),
                id: Uuid::new_v4(),
                index,
                end: false,
                // only gets and exists are ever split across shards, and this queue
                // only ever holds the responses to writes
                gather: None,
                span: Span::none(),
                // these entries are built by hand rather than routed, so they carry stamps
                // based at now rather than at a socket read
                stamps: StageStamps::new(Stamp::now()),
                // nothing here replays a query, so no read is ever exempted
                skip_disk: None,
                // this metadata is built for a durable write that already ran, so there is no
                // failed read behind it
                failed: None,
                // and a write waits on nothing a read does
                read: crate::server::messages::ReadPlan::one(Stamp::now()),
                // a bundle's default level, which nothing here orders by
                latency: crate::shared::levels::LatencyLevel::Standard,
                from_peer: false,
                // built by hand for a write that already ran, so nothing judges its arrival
                received_ms: 0,
                #[cfg(feature = "loop-profile")]
                queued: std::time::Instant::now(),
            };
            pending.add(meta, *pos, ResponseAction::Insert(true));
        }
        pending
    }

    /// A layer that records the `follows_from` edges a test produces
    ///
    /// A link is not a field or a parent, so nothing about a span's own record says it has one.
    /// `on_follows_from` is the only place the edge is visible.
    #[derive(Default, Clone)]
    struct RecordLinks {
        /// Every (span, followed span) pair this layer has been shown
        edges: Arc<Mutex<Vec<(u64, u64)>>>,
        /// The id every span was opened under, so an edge can be named
        names: Arc<Mutex<Vec<(u64, String)>>>,
    }

    impl<S: tracing::Subscriber> Layer<S> for RecordLinks {
        /// Remember what this span was called
        ///
        /// # Arguments
        ///
        /// * `attrs` - The attributes of the span being opened
        /// * `id` - The id assigned to the span
        /// * `_ctx` - The context of the subscriber this layer is part of
        fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, _ctx: Context<'_, S>) {
            self.names
                .lock()
                .expect("the link recorder was poisoned")
                .push((id.into_u64(), attrs.metadata().name().to_owned()));
        }

        /// Record a link between two spans
        ///
        /// # Arguments
        ///
        /// * `span` - The span the link is on
        /// * `follows` - The span it follows
        /// * `_ctx` - The context of the subscriber this layer is part of
        fn on_follows_from(&self, span: &Id, follows: &Id, _ctx: Context<'_, S>) {
            self.edges
                .lock()
                .expect("the link recorder was poisoned")
                .push((span.into_u64(), follows.into_u64()));
        }
    }

    #[test]
    /// A read links every query it releases except the one that asked for it
    ///
    /// A load serves every query parked on its partition, so it can be the child of only one of
    /// them - the one `block_on_load` requested it for, which is the first to park. The rest have
    /// to reach it some other way or a reader following them sees a gap where the disk read was.
    /// The requester is deliberately *not* linked: it is already the read's parent, and an edge
    /// from a parent to its own child is a cycle rather than a link.
    fn a_read_links_every_query_but_the_one_that_asked() {
        // record the links this makes
        let recorder = RecordLinks::default();
        let subscriber = tracing_subscriber::registry().with(recorder.clone());
        // scope the subscriber to this test, since another test in this binary may want its own
        tracing::subscriber::with_default(subscriber, || {
            // the read three queries parked on
            let read = tracing::info_span!("read");
            // three queries, in the order they parked - the first is the one that asked
            let parked: Vec<(QueryMetadata, ())> = (0..3)
                .map(|index| {
                    let span = tracing::info_span!("query", index);
                    (
                        QueryMetadata::untimed(
                            Uuid::new_v4(),
                            Uuid::new_v4(),
                            index,
                            false,
                            None,
                            span,
                        ),
                        (),
                    )
                })
                .collect();
            // link what this read released
            super::link_released(&parked, &read);
            // the two that did not ask are linked, and the one that did is not
            let edges = recorder
                .edges
                .lock()
                .expect("the link recorder was poisoned")
                .clone();
            assert_eq!(
                edges.len(),
                2,
                "a read linked {} of the three queries it released",
                edges.len()
            );
            // every edge points at the read, and none of them starts at the requester
            let requester = parked[0]
                .0
                .span
                .id()
                .expect("the requester's span was not enabled")
                .into_u64();
            let read_id = read
                .id()
                .expect("the read's span was not enabled")
                .into_u64();
            for (span, follows) in edges {
                assert_eq!(
                    follows, read_id,
                    "a link pointed somewhere other than the read"
                );
                assert_ne!(
                    span, requester,
                    "the query that asked for the read was linked to its own child"
                );
            }
        });
    }

    #[test]
    /// A response is released exactly when the watermark reaches its position
    fn releases_at_its_own_position() {
        let mut pending = queue_at(&[512]);
        let mut flushed = Vec::new();
        // one byte short of this entry is not enough to release it
        pending.get(511, &mut flushed);
        assert!(flushed.is_empty());
        // reaching its position exactly releases it
        pending.get(512, &mut flushed);
        assert_eq!(flushed.len(), 1);
    }

    #[test]
    /// A watermark part way through the queue releases only what it covers
    fn releases_only_what_is_durable() {
        let mut pending = queue_at(&[512, 1024, 1536]);
        let mut flushed = Vec::new();
        // this watermark covers the first two entries but not the third
        pending.get(1024, &mut flushed);
        assert_eq!(flushed.len(), 2);
        // the third comes out once our watermark reaches it
        pending.get(1536, &mut flushed);
        assert_eq!(flushed.len(), 3);
    }

    #[test]
    /// Staging more responses never makes anything releasable on its own
    ///
    /// This is what lets the shard skip its flushed sweep on a write message. A write
    /// query parks its response above the current watermark and nothing else, so the
    /// only event that can turn a pending response into a releasable one is the
    /// watermark moving — which only ever happens behind a completed IO, and every
    /// completed IO sends a `DataFlushed`. If staging could release, gating the sweep
    /// on that message would strand responses until the next unrelated wakeup.
    fn staging_a_response_releases_nothing() {
        let mut pending = queue_at(&[512]);
        let mut flushed = Vec::new();
        // our first entry is not covered by the watermark it was staged against
        pending.get(0, &mut flushed);
        assert!(flushed.is_empty());
        // parking three more writes behind it changes nothing about that
        for (index, pos) in [1024, 1536, 2048].into_iter().enumerate() {
            let meta = QueryMetadata {
                client: Uuid::new_v4(),
                id: Uuid::new_v4(),
                index,
                end: false,
                gather: None,
                span: Span::none(),
                // these entries are built by hand rather than routed, so they carry stamps
                // based at now rather than at a socket read
                stamps: StageStamps::new(Stamp::now()),
                // nothing here replays a query, so no read is ever exempted
                skip_disk: None,
                // this metadata is built for a durable write that already ran, so there is no
                // failed read behind it
                failed: None,
                // and a write waits on nothing a read does
                read: crate::server::messages::ReadPlan::one(Stamp::now()),
                // a bundle's default level, which nothing here orders by
                latency: crate::shared::levels::LatencyLevel::Standard,
                from_peer: false,
                // built by hand for a write that already ran, so nothing judges its arrival
                received_ms: 0,
                #[cfg(feature = "loop-profile")]
                queued: std::time::Instant::now(),
            };
            pending.add(meta, pos, ResponseAction::Insert(true));
            // the watermark has not moved, so neither has what is releasable
            pending.get(0, &mut flushed);
            assert!(flushed.is_empty());
        }
        // only advancing the watermark releases anything
        pending.get(1536, &mut flushed);
        assert_eq!(flushed.len(), 3);
    }

    #[test]
    /// Nothing is released while the watermark is still at zero
    fn nothing_is_released_before_any_io_lands() {
        let mut pending = queue_at(&[512, 1024]);
        let mut flushed = Vec::new();
        // this is the case the old hardcoded `Ok(0)` broke: with every entry parked
        // at position 0 the watermark test was trivially true and acknowledged
        // everything before any IO had completed
        pending.get(0, &mut flushed);
        assert!(flushed.is_empty());
    }

    #[test]
    /// Draining releases every entry regardless of position
    fn drain_all_releases_everything() {
        let mut pending = queue_at(&[512, 1024, 1536]);
        let mut flushed = Vec::new();
        // rotation makes all of these durable at once
        pending.drain_all(&mut flushed);
        assert_eq!(flushed.len(), 3);
        // draining again yields nothing since the queue is now empty
        pending.drain_all(&mut flushed);
        assert_eq!(flushed.len(), 3);
    }

    #[test]
    /// A failed log releases what is durable and answers everything past it, each in its place
    ///
    /// [Resolved #122](../../../docs/src/appendix/resolved/intent-log-failure.md): the entries
    /// below where the log stopped keep their answers, and the rest are answered with the
    /// failure at their own index rather than dropped or merged.
    fn a_failed_log_answers_what_is_past_its_watermark() {
        let mut pending = queue_at(&[512, 1024, 1536]);
        let mut flushed = Vec::new();
        // the log stopped at 512, so only the first entry is durable
        pending.get(512, &mut flushed);
        assert_eq!(flushed.len(), 1);
        // and the other two are answered with the failure
        let error = crate::shared::responses::ResponseError::new(
            crate::shared::protocol::error::ErrorCode::OutcomeUnknown,
            "failed".to_owned(),
        );
        pending.fail_all(&error, &mut flushed);
        assert_eq!(flushed.len(), 3);
        assert!(pending.is_empty());
        // the durable entry kept its own answer
        assert!(!matches!(flushed[0].5.data, ResponseAction::Error(_)));
        // each failed entry answers at its own index, with the failure
        for (index, (_, _, _, _, _, response)) in flushed.iter().enumerate().skip(1) {
            assert_eq!(response.index, index);
            assert!(matches!(
                &response.data,
                ResponseAction::Error(error)
                    if error.code() == crate::shared::protocol::error::ErrorCode::OutcomeUnknown
            ));
        }
    }

    #[test]
    /// Merging accumulates every count
    fn recovery_stats_merge_accumulates() {
        // start from one tables counts
        let mut stats = RecoveryStats {
            orphaned_updates: 1,
            updates_after_delete: 2,
            unreplayable_entries: 3,
            truncated_logs: 4,
        };
        // fold in a second tables counts
        stats.merge(RecoveryStats {
            orphaned_updates: 10,
            updates_after_delete: 20,
            unreplayable_entries: 30,
            truncated_logs: 40,
        });
        assert_eq!(stats.orphaned_updates, 11);
        assert_eq!(stats.updates_after_delete, 22);
        assert_eq!(stats.unreplayable_entries, 33);
        assert_eq!(stats.truncated_logs, 44);
        // a merge that would overflow saturates, since a wrapped counter would
        // read as a shard that recovered cleanly
        stats.merge(RecoveryStats {
            orphaned_updates: u64::MAX,
            updates_after_delete: u64::MAX,
            unreplayable_entries: u64::MAX,
            truncated_logs: u64::MAX,
        });
        assert_eq!(stats.orphaned_updates, u64::MAX);
        assert_eq!(stats.truncated_logs, u64::MAX);
    }

    #[test]
    /// Only the counts that mean data was lost make a recovery unclean
    fn recovery_stats_is_clean_ignores_deleted_rows() {
        // a recovery that discarded nothing is clean
        assert!(RecoveryStats::default().is_clean());
        // an update dropped onto a row a delete already took is the delete working,
        // so it must not make a healthy startup look like it lost something
        let after_delete = RecoveryStats {
            updates_after_delete: 5,
            ..RecoveryStats::default()
        };
        assert!(after_delete.is_clean());
        // each of the other three does mean data we no longer have
        for stats in [
            RecoveryStats {
                orphaned_updates: 1,
                ..RecoveryStats::default()
            },
            RecoveryStats {
                unreplayable_entries: 1,
                ..RecoveryStats::default()
            },
            RecoveryStats {
                truncated_logs: 1,
                ..RecoveryStats::default()
            },
        ] {
            assert!(!stats.is_clean(), "{stats:?} should not be clean");
        }
    }
}
