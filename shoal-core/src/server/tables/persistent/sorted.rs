//! A sorted table in  Shoal where each partition can contain multiple sorted rows

use glommio::io::ReadResult;
use glommio::TaskQueueHandle;
use kanal::{AsyncReceiver, AsyncSender};
use rkyv::bytecheck::CheckBytes;
use rkyv::de::Pool;
use rkyv::rancor::Strategy;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::{Archive, Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::collections::{hash_map, HashSet};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::{event, instrument, Level, Span};
use uuid::Uuid;

use crate::server::database::ShoalDatabase;
use crate::server::messages::{Answer, LoadedPartition, QueryMetadata, SealReply, ServerMsg};
use crate::server::replication::digest::{hash_partition, PartitionDigest, PendingDigest};
use crate::server::replication::{CommandResult, ResultKind};
use crate::server::tables::persistent::unsorted::{refused_by, refused_write};
use crate::shared::queries::ConditionRefusal;
use crate::server::stage_profile::{StageOp, StageStamps};
use crate::server::tables::partitions::{count_walk_validated, filter_set_for, ArchivedSortedPartition, RecordBytes, SharedRecord, SortedPartition};
use crate::server::tables::storage::fs::{ChainRead, MAX_BASE_RECORDS};
use crate::server::tables::PartitionBytes;
use crate::server::step_clock::CaptureClock;
use crate::server::steps::Steps;
use crate::server::budget::Shed;
use crate::server::tables::walk::{
    aligned, encode_batch, Captured, EncodeBatch, EncodeFit, EncodeRoom, EncodeTook, Folded, COUNT_ROWS,
    FoldRoom, Look, PendingWalk, PieceAsk, SortKeys, StepCopy, StepSerializer, WalkBounds, WalkFolding, WalkPart,
};
use crate::server::tables::sizes::{self, ResidentKey, ResidentSize};
use crate::server::tables::ResidentPartitions;
use crate::server::tables::persistent::{
    adjust_memory_usage, apply_failure, corrupt_archive, eviction_totals, settle_resident_read,
    ParkKey, PartitionLoad, PendingGets, PendingTotal,
};
use crate::server::tables::persistent::order;
use crate::server::tables::persistent::{
    open, read_not_asked, refuse, shed, storage_write, unreadable, ApplyStep, ParkedQueries,
    Parking, RowSink,
};
use crate::server::Conf;
use crate::server::ServerError;
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::stats::{CapturePart, WriteShedCause};
use crate::shared::protocol::peer::Command;
use crate::shared::key_names::KeyEncodings;
use crate::server::shard::inbox::{LoadLevel, QueueLevel};
use crate::shared::queries::{
    SortSelect, SortedAggregate, SortedConditional, SortedExists, SortedGet, SortedQuery, SortedWrite, WriteCondition,
};
use crate::shared::queries::{SortedUpdate, UnsortedGet};
use crate::shared::responses::{Response, ResponseAction, ResponseError};
use crate::shared::traits::{
    RkyvSupport, ShoalProjection, ShoalSortedTable, ShoalTableSupport, TableNameSupport, TableRowFormat,
};
use crate::storage::{
    link_released, FullArchiveMap, IntentReadSupport, LoaderMsg, Loaders, LogFault,
    PendingResponse, RecoveryStats, ShouldPrune, StorageSupport,
};
use crate::tables::partitions::{
    ArchivedMaybeRow, CheckRefused, MaybeLoaded, MaybeRow, PartitionRead, PartitionSupport, Resident, StableBytes,
    ValidatedArchive, ValidatedPieces,
};
use rkyv::util::AlignedVec;

/// Whether an update held to a bound would grow its row past it, never for one held to none
/// ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
///
/// # Arguments
///
/// * `partition` - The partition the update is to
/// * `update` - The update, its values swapped in and back out
/// * `bound` - The largest row it may leave, if it is held to one
fn grows<T: ShoalSortedTable>(
    partition: &mut SortedPartition<T>,
    update: &mut SortedUpdate<T>,
    bound: Option<u64>,
) -> Result<bool, rkyv::rancor::Error> {
    match bound {
        Some(bound) => partition.grows_past(update, bound),
        None => Ok(false),
    }
}

/// Apply an update to a partition during recovery and count it if it was dropped
///
/// [`SortedPartition::update`] answers `None` both for a row a delete already
/// tombstoned and for a row that was never there. Those are very different things -
/// the first is the delete working and the second is data we no longer have - so the
/// miss is classified here instead of being collapsed into one number.
///
/// # Arguments
///
/// * `partition` - The partition to apply this update to
/// * `update` - The update to apply
/// * `stats` - The counts of what this recovery has discarded
pub(crate) fn replay_update<T: ShoalSortedTable>(
    partition: &mut SortedPartition<T>,
    update: &SortedUpdate<T>,
    stats: &mut RecoveryStats,
) -> isize {
    // apply the update to the target row
    match partition.update(update) {
        // our update landed on a live row
        Some(diff) => diff,
        None => {
            // tell a row a delete already took apart from one that is simply gone
            match partition.rows.get(&update.sort_key) {
                // a delete already took this row, so dropping this update costs nothing
                Some(MaybeRow::Tombstone) => stats.updates_after_delete += 1,
                // this rows insert is gone, so this update is data we no longer have
                _ => {
                    tracing::warn!(
                        "Skipping update intent for missing row in partition {}",
                        update.partition_key
                    );
                    stats.orphaned_updates += 1;
                }
            }
            // nothing was updated so this partition did not change size
            0
        }
    }
}

/// Decode one part of a committed command, or the refusal its apply answers with when it does not decode
///
/// # Arguments
///
/// * `archived` - The part, archived
/// * `what` - What the part is, as its refusal names it
fn decode<T>(archived: &<T as Archive>::Archived, what: &str) -> Result<T, ApplyStep>
where
    T: Archive,
    <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
{
    rkyv::deserialize::<T, rkyv::rancor::Error>(archived)
        .map_err(|error| ApplyStep::Refused(format!("the command's {what} does not decode: {error}")))
}

/// The partition a sorted write is to, an insert's through its row
///
/// # Arguments
///
/// * `query` - The write
fn query_key<T: ShoalSortedTable>(query: &SortedQuery<T>) -> u64 {
    match query {
        SortedQuery::Insert { row, .. } => row.get_partition_key(),
        SortedQuery::Delete { key, .. } => *key,
        SortedQuery::Update(update) => update.partition_key,
        SortedQuery::Conditional(conditional) => conditional.partition_key(),
        // a read names several, and proposes no intent to key
        SortedQuery::Get(_) | SortedQuery::Exists(_) | SortedQuery::Aggregate(_) => 0,
    }
}

/// The different types of entries in a shoal intent log
///
/// Every form a build before item 453 logged keeps its bytes: its payloads are the intent-only structs below,
/// whose fields are what the query structs' were then, and `queries_and_intents_archive_to_frozen_bytes` holds
/// them. A write's key's name rides only [`SortedIntents::Named`], appended
/// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
#[derive(Debug, Archive, Serialize, Deserialize)]
#[repr(u8)]
pub enum SortedIntents<T: ShoalSortedTable + RkyvSupport> {
    Insert(T),
    Delete {
        partition_key: u64,
        sort_key: T::Sort,
    },
    Update(SortedUpdateIntent<T>),
    /// A write applied only if its condition holds, judged where it is applied
    ///
    /// Only a tablet group's log carries one: a replicated write is judged at apply, so the
    /// condition rides the command. A standalone table judges the condition before it commits
    /// and logs the plain write it decided on, so its intent log never holds one
    /// ([F68](../../../../docs/src/features/conditional-writes.md)). Appended, since rkyv
    /// derives this enum's encoding from its order.
    Conditional(SortedConditionalIntent<T>),
    /// An update held to the largest row its proposer holds: every copy, and every fold of its log,
    /// refuses it alike when it would grow its row past that bound
    /// ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    ///
    /// Only a tablet group's log carries one, once its cluster has activated
    /// [`ROW_BOUND_WIRE_VERSION`](crate::shared::protocol::ROW_BOUND_WIRE_VERSION), since a build before
    /// it reads none. A standalone table judges an update before it commits and logs the plain update
    /// it decided on. Appended, since rkyv derives this enum's encoding from its order.
    ///
    /// Each bounded intent's payload is boxed, so its variant adds a relative pointer and no more to the enum's
    /// inline size, and every intent of a kind before it archives to the bytes it always did: a log written by
    /// a build before it reads the same, and `queries_and_intents_archive_to_frozen_bytes` holds it.
    Bounded {
        /// The update and the bound it carries
        #[rkyv(with = rkyv::with::AsBox)]
        bounded: BoundedSortedUpdate<T>,
    },
    /// A conditional write held to a row bound as [`SortedIntents::Bounded`] is, which applies to it if
    /// its write is an update (item 378). Appended, its payload boxed.
    BoundedConditional {
        /// The conditional write and the bound it carries
        #[rkyv(with = rkyv::with::AsBox)]
        bounded: BoundedSortedConditional<T>,
    },
    /// A write whose key is named beside its identity, which every copy holds the partition's live rows to at
    /// apply: an insert into another key's partition, and a delete or an update of another key's row, is
    /// refused `KeyCollision` alike on every copy, and an update carries its row bound too
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// Only a tablet group's log carries one, once its cluster has activated
    /// [`KEY_NAMED_WIRE_VERSION`](crate::shared::protocol::KEY_NAMED_WIRE_VERSION), since a build before it
    /// reads none. A standalone table judges a write before it commits and logs the plain intent it decided on.
    /// Appended, its payload boxed.
    Named {
        /// The write, its key's name and its update's bound
        #[rkyv(with = rkyv::with::AsBox)]
        named: NamedSortedIntent<T>,
    },
}

/// Whether a sorted get or exists may read more than one row: it names more than one partition, or more
/// than one sort key of its one, or a range or a whole partition
/// ([O207](../../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
///
/// # Arguments
///
/// * `partition_keys` - The partitions it names
/// * `sort_select` - The rows of each it selects
fn reads_past_one<S>(partition_keys: &[u64], sort_select: &SortSelect<S>) -> bool {
    // one partition and at most one named sort key is one row at most
    partition_keys.len() > 1 || !matches!(sort_select, SortSelect::Keys(keys) if keys.len() <= 1)
}

/// What an exists parked on its partitions' reads is still waiting on, and the lookup it holds their rows to
///
/// A replay reads one partition, so it would otherwise build the whole lookup again for that partition's
/// rows once a partition the exists parked on
/// ([O233](../../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)).
#[derive(Debug)]
struct ParkedExists<S> {
    /// The partitions this exists has yet to hear about
    blocked: Vec<u64>,
    /// The filter's lookup its first execution built
    set: S,
}

/// An update as a plain intent carries it: its fields what an update query's were before item 453, so a log
/// written before it reads the same
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub struct SortedUpdateIntent<T: ShoalSortedTable + RkyvSupport> {
    /// The key to the partition to update data in
    pub partition_key: u64,
    /// The sort key to apply updates too
    pub sort_key: T::Sort,
    /// The updates to apply
    pub update: T::UpdateData,
}

impl<T: ShoalSortedTable> SortedUpdateIntent<T> {
    /// The plain intent of an update query, its key's name dropped
    ///
    /// # Arguments
    ///
    /// * `update` - The update query
    #[must_use]
    pub fn of(update: SortedUpdate<T>) -> Self {
        SortedUpdateIntent {
            partition_key: update.partition_key,
            sort_key: update.sort_key,
            update: update.update,
        }
    }

    /// The update query this plain intent applies, named by nothing, as a plain intent is judged by nothing
    #[must_use]
    pub fn into_query(self) -> SortedUpdate<T> {
        SortedUpdate {
            partition_key: self.partition_key,
            sort_key: self.sort_key,
            update: self.update,
            names: KeyEncodings::default(),
        }
    }
}

/// The write a condition guards as a plain intent carries it, its arms what a conditional query's were before
/// item 453
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub enum SortedWriteIntent<T: ShoalSortedTable + RkyvSupport> {
    /// Insert a row, replacing whatever row is stored under its keys
    Insert {
        /// The key of the partition to insert into, hashed as the row's own key is
        key: u64,
        /// The row to insert
        row: T,
    },
    /// Delete the row stored under a partition key and a sort key
    Delete {
        /// The key of the partition to delete from
        partition_key: u64,
        /// The sort key of the row to delete
        sort_key: T::Sort,
    },
    /// Update the row stored under a partition key and a sort key
    Update(SortedUpdateIntent<T>),
}

impl<T: ShoalSortedTable> SortedWriteIntent<T> {
    /// The plain intent of a guarded write, its key's name dropped
    ///
    /// # Arguments
    ///
    /// * `write` - The write a conditional query guards
    #[must_use]
    pub fn of(write: SortedWrite<T>) -> Self {
        // each arm as its plain intent carries it
        match write {
            SortedWrite::Insert { key, row } => SortedWriteIntent::Insert { key, row },
            SortedWrite::Delete { partition_key, sort_key, .. } => SortedWriteIntent::Delete {
                partition_key,
                sort_key,
            },
            SortedWrite::Update(update) => SortedWriteIntent::Update(SortedUpdateIntent::of(update)),
        }
    }

    /// The guarded write this plain intent applies, named by nothing
    #[must_use]
    pub fn into_query(self) -> SortedWrite<T> {
        // each arm as a query carries it
        match self {
            SortedWriteIntent::Insert { key, row } => SortedWrite::Insert { key, row },
            SortedWriteIntent::Delete { partition_key, sort_key } => SortedWrite::Delete {
                partition_key,
                sort_key,
                names: KeyEncodings::default(),
            },
            SortedWriteIntent::Update(update) => SortedWrite::Update(update.into_query()),
        }
    }

    /// Get the key of the partition this write is to
    pub fn partition_key(&self) -> u64 {
        // every write names its partition, an insert beside its row
        match self {
            SortedWriteIntent::Insert { key, .. } => *key,
            SortedWriteIntent::Delete { partition_key, .. } => *partition_key,
            SortedWriteIntent::Update(update) => update.partition_key,
        }
    }

    /// Get the sort key of the row this write is to
    pub fn sort_key(&self) -> T::Sort {
        // every write names its row, an insert through the row itself
        match self {
            SortedWriteIntent::Insert { row, .. } => row.get_sort(),
            SortedWriteIntent::Delete { sort_key, .. } => sort_key.clone(),
            SortedWriteIntent::Update(update) => update.sort_key.clone(),
        }
    }
}

impl<T: ShoalSortedTable> ArchivedSortedConditionalIntent<T> {
    /// Get the key of the partition this write is to, without deserializing it
    pub fn partition_key(&self) -> u64 {
        // every write names its partition
        match &self.write {
            ArchivedSortedWriteIntent::Insert { key, .. } => key.to_native(),
            ArchivedSortedWriteIntent::Delete { partition_key, .. } => partition_key.to_native(),
            ArchivedSortedWriteIntent::Update(update) => update.partition_key.to_native(),
        }
    }
}

/// A conditional write as a plain intent carries it, its fields what a conditional query's were before item 453
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub struct SortedConditionalIntent<T: ShoalSortedTable + RkyvSupport> {
    /// What the write expects to find stored under its keys
    pub condition: WriteCondition<T>,
    /// The write to apply if the condition holds
    pub write: SortedWriteIntent<T>,
}

impl<T: ShoalSortedTable> SortedConditionalIntent<T> {
    /// The plain intent of a conditional query, its key's name dropped
    ///
    /// # Arguments
    ///
    /// * `conditional` - The conditional query
    #[must_use]
    pub fn of(conditional: SortedConditional<T>) -> Self {
        SortedConditionalIntent {
            condition: conditional.condition,
            write: SortedWriteIntent::of(conditional.write),
        }
    }

    /// The conditional query this plain intent applies, named by nothing
    #[must_use]
    pub fn into_query(self) -> SortedConditional<T> {
        SortedConditional {
            condition: self.condition,
            write: self.write.into_query(),
        }
    }

    /// Get the key of the partition this write is to
    pub fn partition_key(&self) -> u64 {
        self.write.partition_key()
    }
}

/// An update and the largest row it may leave, the payload of a bounded intent
/// ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
#[derive(Debug, Archive, Serialize, Deserialize)]
pub struct BoundedSortedUpdate<T: ShoalSortedTable + RkyvSupport> {
    /// The update
    pub update: SortedUpdateIntent<T>,
    /// The largest row it may leave, the proposer's row bound
    pub bound: u64,
}

/// A conditional write and the largest row its update may leave, the payload of a bounded conditional intent
/// (item 378)
#[derive(Debug, Archive, Serialize, Deserialize)]
pub struct BoundedSortedConditional<T: ShoalSortedTable + RkyvSupport> {
    /// The conditional write
    pub conditional: SortedConditionalIntent<T>,
    /// The largest row its update may leave, the proposer's row bound
    pub bound: u64,
}

/// A write whose key is named beside its identity, the payload of a named intent, which every copy judges by
/// its name at apply ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
///
/// Its own enum rather than the plain intents boxed again, so no named intent holds another; its arms carry
/// the queries themselves, whose names are every table's own.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub enum NamedSortedIntent<T: ShoalSortedTable + RkyvSupport> {
    /// Insert a row, refused if another key's live rows hold its partition
    Insert(T),
    /// Delete the row of a named key, refused if another key's live rows hold its partition
    Delete {
        /// The key of the partition to delete from
        partition_key: u64,
        /// The sort key of the row to delete
        sort_key: T::Sort,
        /// What its key is named by beside its identity
        names: KeyEncodings,
    },
    /// Update the row of a named key, held to a row bound
    Update {
        /// The update, its key's name with it
        update: SortedUpdate<T>,
        /// The largest row it may leave, the proposer's row bound (item 378)
        bound: u64,
    },
    /// A conditional write of a named key, its update held to a row bound
    Conditional {
        /// The conditional write, its key's name with it
        conditional: SortedConditional<T>,
        /// The largest row its update may leave, the proposer's row bound (item 378)
        bound: u64,
    },
}

impl<T: ShoalSortedTable> SortedIntents<T> {
    /// Build the plain intent of the write a condition guarded, once it has held
    ///
    /// # Arguments
    ///
    /// * `write` - The write the condition guarded
    pub fn guarded(write: SortedWrite<T>) -> Self {
        // each guarded write is the plain intent of the same name
        match write {
            SortedWrite::Insert { row, .. } => SortedIntents::Insert(row),
            SortedWrite::Delete { partition_key, sort_key, .. } => SortedIntents::Delete {
                partition_key,
                sort_key,
            },
            SortedWrite::Update(update) => SortedIntents::update(update),
        }
    }

    /// Build the plain intent of the write a plain conditional intent guarded, once it has held
    ///
    /// # Arguments
    ///
    /// * `write` - The write the condition guarded, as its plain intent carries it
    pub fn guarded_intent(write: SortedWriteIntent<T>) -> Self {
        // each guarded write is the plain intent of the same name
        match write {
            SortedWriteIntent::Insert { row, .. } => SortedIntents::Insert(row),
            SortedWriteIntent::Delete { partition_key, sort_key } => SortedIntents::Delete {
                partition_key,
                sort_key,
            },
            SortedWriteIntent::Update(update) => SortedIntents::Update(update),
        }
    }

    /// This intent as the plain intent a fold applies, and the row bound it carried, if any
    ///
    /// A bounded write is its plain twin held to its bound (item 378), and a named write its plain twin too, its
    /// name already judged at apply: a refused one never reaches an archive
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
    #[must_use]
    pub fn unbounded(self) -> (Self, Option<u64>) {
        match self {
            SortedIntents::Bounded { bounded } => (SortedIntents::Update(bounded.update), Some(bounded.bound)),
            SortedIntents::BoundedConditional { bounded } => {
                (SortedIntents::Conditional(bounded.conditional), Some(bounded.bound))
            }
            SortedIntents::Named { named } => match named {
                NamedSortedIntent::Insert(row) => (SortedIntents::Insert(row), None),
                NamedSortedIntent::Delete { partition_key, sort_key, .. } => {
                    (SortedIntents::delete(partition_key, sort_key), None)
                }
                NamedSortedIntent::Update { update, bound } => (SortedIntents::update(update), Some(bound)),
                NamedSortedIntent::Conditional { conditional, bound } => (
                    SortedIntents::Conditional(SortedConditionalIntent::of(conditional)),
                    Some(bound),
                ),
            },
            plain => (plain, None),
        }
    }

    /// Get the key of the partition this intent is to
    pub fn partition_key(&self) -> u64 {
        // every intent names its partition, an insert through its row
        match self {
            SortedIntents::Insert(row) => row.get_partition_key(),
            SortedIntents::Delete { partition_key, .. } => *partition_key,
            SortedIntents::Update(update) => update.partition_key,
            SortedIntents::Conditional(conditional) => conditional.partition_key(),
            SortedIntents::Bounded { bounded } => bounded.update.partition_key,
            SortedIntents::BoundedConditional { bounded } => bounded.conditional.partition_key(),
            SortedIntents::Named { named } => match named {
                NamedSortedIntent::Insert(row) => row.get_partition_key(),
                NamedSortedIntent::Delete { partition_key, .. } => *partition_key,
                NamedSortedIntent::Update { update, .. } => update.partition_key,
                NamedSortedIntent::Conditional { conditional, .. } => conditional.partition_key(),
            },
        }
    }

    /// build an insert intent
    ///
    /// # Arguments
    ///
    /// * `row` - The row to insert
    pub fn insert(row: T) -> Self {
        SortedIntents::Insert(row)
    }

    /// build an delete intent
    ///
    /// # Arguments
    ///
    /// * `partition_key`- The partition key for the row that is being deleted
    /// * `sort_key` - The sort key for the row that is being deleted
    pub fn delete(partition_key: u64, sort_key: T::Sort) -> Self {
        SortedIntents::Delete {
            partition_key,
            sort_key,
        }
    }

    /// build an update intent, its key's name dropped as a plain intent's is
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply
    pub fn update(update: SortedUpdate<T>) -> Self {
        SortedIntents::Update(SortedUpdateIntent::of(update))
    }
}

impl<T: ShoalSortedTable> RkyvSupport for SortedIntents<T> {}

/// A table that stores data both in memory and on disk
#[derive(Debug)]
pub struct PersistentSortedTable<R: ShoalSortedTable, S: StorageSupport, N: TableNameSupport>
where
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
{
    /// The name of this table
    table_name: N,
    /// The rows in this table, each tablet's in a map of its own
    ///
    /// Held by tablet so a question about one tablet reads its partitions and no others
    /// ([F87](../../../../../docs/src/features/tablet-walk.md)).
    pub partitions: ResidentPartitions<MaybeLoaded<SortedPartition<R>>>,
    /// The storage engine backing this table
    storage: S,
    /// The generation this tables intent log is currently accepting writes in
    generation: u64,
    /// The newest generation whose intent log has been compacted into an archive
    ///
    /// A partition may only be evicted once its own generation is covered by this,
    /// since anything newer exists only in an intent log that has not been applied
    /// to an archive yet. Generations start at 1 so 0 means nothing is compacted.
    flushed_generation: u64,
    /// The commits that are still pending storage confirmation
    pending: PendingResponse<R>,
    /// The response data for gets that needed partitions to be loaded from disk
    pending_data: PendingGets,
    /// The partitions each exists query is still waiting to have loaded from disk
    ///
    /// An exists answers with a bool rather than rows, so it only needs to know which of its
    /// partitions it has yet to hear about, and the lookup it holds their rows to (O233). Keyed the
    /// same way as the parked gets, for the same reason
    /// ([Resolved #123](../../../../docs/src/appendix/resolved/parked-get-key.md)).
    pending_exists: HashMap<ParkKey, ParkedExists<R::FilterSet>>,
    /// What each total waiting on a read has come to so far
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    pending_totals: HashMap<ParkKey, PendingTotal>,
    /// The responses for queries that have been flushed to disk
    flushed: Vec<(Uuid, Uuid, u64, Span, StageStamps, Response<R>)>,
    /// The channel to send loader jobs on
    loader_tx: AsyncSender<LoaderMsg<N>>,
    /// A map of queries blocked on partitions being loaded from disk
    blocked: ParkedQueries<SortedQuery<R>>,
    /// The most writes this table holds waiting to be made durable before it sheds one
    max_pending_writes: usize,
    /// The most queries this table holds parked on partition reads before it sheds one
    max_parked_queries: usize,
    /// The largest row a standalone update may leave, judged before it is logged
    /// ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    row_bound: u64,
    /// The partitions a replicated apply asked to have read, and is waiting on
    ///
    /// Kept apart from `blocked`, which holds queries: an apply parks nothing here, the shard
    /// loop holds its batch, and this only stops the same read being asked for twice
    /// ([F40](../../../docs/src/features/replication.md)).
    loading: HashSet<u64>,
    /// The partitions held in place whose pieces the loader is decoding for a write, which replace the held copy
    /// when they land
    /// ([O227](../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
    ///
    /// Kept apart from `loading` and `blocked`, which say only that something is in flight: a decode landing on a
    /// copy held in place replaces it only if it was asked of that copy, where any other read landing on one is
    /// compared with it and dropped.
    decoding: HashSet<u64>,
    /// The level of each read or decode in flight, which every query or apply that waits on it raises its answer to
    /// ([Resolved #513 and #514](../../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
    load_levels: HashMap<u64, LoadLevel>,
    /// The partitions whose in-flight read was made stale by a snapshot install
    ///
    /// A read asked for before an install lands after it with the old generation's bytes; one
    /// of these is asked for again from the new map entry instead of being kept
    /// ([F43](../../../../docs/src/features/node-recovery.md)).
    stale: HashSet<u64>,
    /// The total size of all data on this shard
    memory_usage: Arc<RefCell<usize>>,
    /// The most recently used tables/partitions on this shard
    lru: Arc<RefCell<crate::server::memory::EvictionList<(N, u64)>>>,
    /// What replaying this tables intent logs had to discard
    recovery: RecoveryStats,
}

/// An archived sorted entry: its sort key and its row or tombstone, as a walk reads it in place
type ArchivedEntry<'a, R> = (
    &'a <<R as ShoalSortedTable>::Sort as Archive>::Archived,
    &'a ArchivedMaybeRow<R>,
);

/// A record's or a fragment's rows in sort order, as a walk's fold reads them in place
type ArchivedRows<'a, R> = std::iter::Peekable<Box<dyn Iterator<Item = ArchivedEntry<'a, R>> + 'a>>;

/// The rows of a record or a fragment read in place, in sort order
///
/// # Arguments
///
/// * `record` - The record, validated already
fn archived_rows<'a, R: ShoalSortedTable, B: StableBytes>(record: &'a ValidatedArchive<SortedPartition<R>, B>) -> ArchivedRows<'a, R>
where
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
{
    // its own rows, boxed so a record's and a fragment's read alike
    let rows: Box<dyn Iterator<Item = ArchivedEntry<'a, R>> + 'a> = Box::new(record.archived().rows.iter());
    rows.peekable()
}

/// What an archived partition's rows give a fold next, read one record of its base at a time (O168)
enum DiskNext<'b, R: ShoalSortedTable> {
    /// The next entry, merged and not yet taken
    Entry(ArchivedEntry<'b, R>),
    /// Nothing more: every record of the base and every fragment is read past
    Done,
    /// The record of the base read now is read past and another is left, which is needed before the
    /// next entry is known
    NeedRecord,
}

/// An archived partition's rows in sort order, read in place from the records it is written in: one
/// record of its base or a piece at a time, with each fragment's laid over them, the newest record
/// holding a key winning and a tombstone left for the reader to hide its key by
/// ([F133](../../../../docs/src/features/bounded-records.md))
///
/// What a fold of the records would hold, without the fold: a piece holds rows no record before it
/// holds, so the pieces are read one after another, and a fragment's row or tombstone replaces
/// whatever the records before it hold at its key, as `fold_fragment` replaces it. Since
/// [O168](../../../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made)
/// it is made over one record of the base at a time, and says when that record is read past and the
/// next is needed, so its fold lets each record go once it has read past it. The fragments' rows,
/// which lie over every record, are kept by the fold across every record. Since
/// [Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md) it says too
/// when its next entry is the one row of a record of one live row past a step's bytes, no fragment
/// holding its key, which its fold hands out where it lies; and since
/// [item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md) when it is the one
/// row of such a fragment, the newest holding its key, which its fold hands out where it lies once it
/// is done with every fragment.
struct DiskRows<'b, 'f: 'b, R: ShoalSortedTable> {
    /// The rows of the record of the base read now, none for a partition with no archive
    base: Option<ArchivedRows<'b, R>>,
    /// Whether a record of the base is left after this one
    more: bool,
    /// Whether the record of the base read now is one live row past a step's bytes (item 377)
    lone: bool,
    /// Each fragment's rows, oldest first, read across every record of the base
    fragments: &'b mut Vec<ArchivedRows<'f, R>>,
    /// Whether each fragment, oldest first, is one live row past a step's bytes (item 481)
    fragments_lone: &'b [bool],
    /// The next entry, merged and not yet taken
    head: Option<ArchivedEntry<'b, R>>,
    /// Where the next entry lies if it is a lone row handed out there: the record read now, which no
    /// fragment holds it over (item 377), or the newest fragment holding its key (item 481)
    head_kept: Option<Kept>,
}

impl<'b, 'f: 'b, R: ShoalSortedTable> DiskRows<'b, 'f, R>
where
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
{
    /// The rows of one record of a partition's base, with its fragments' laid over them
    ///
    /// # Arguments
    ///
    /// * `base` - The record of the base or the piece read now, validated already, none for a
    ///   partition with no archive
    /// * `more` - Whether a record of the base is left after it
    /// * `lone` - Whether that record is one live row past a step's bytes (item 377)
    /// * `fragments` - Each fragment's rows, oldest first, as the records before it left them
    /// * `fragments_lone` - Whether each fragment, oldest first, is one live row past a step's bytes
    ///   (item 481)
    fn new<B: StableBytes>(
        base: Option<&'b ValidatedArchive<SortedPartition<R>, B>>,
        more: bool,
        lone: bool,
        fragments: &'b mut Vec<ArchivedRows<'f, R>>,
        fragments_lone: &'b [bool],
    ) -> Self {
        DiskRows {
            base: base.map(archived_rows),
            more,
            lone,
            fragments,
            fragments_lone,
            head: None,
            head_kept: None,
        }
    }

    /// Merge the next entry into the head if none is waiting there, or say the next record of the
    /// base is needed first
    ///
    /// Returns false once the record read now is read past and another is left: no entry is known
    /// until that one's first row is, and the head is empty, so nothing of this record is held.
    fn fill(&mut self) -> bool {
        // an entry waiting is the next one
        if self.head.is_some() {
            return true;
        }
        // the record's next key, or the next record's, which is needed when this one is read past
        let base_next = self.base.as_mut().and_then(|base| base.peek().map(|(sort, _)| *sort));
        if base_next.is_none() && self.more {
            return false;
        }
        // the lowest key any record holds next
        let mut lowest = base_next;
        for fragment in self.fragments.iter_mut() {
            if let Some((sort, _)) = fragment.peek() {
                if lowest.is_none_or(|lowest| *sort < lowest) {
                    lowest = Some(*sort);
                }
            }
        }
        let Some(lowest) = lowest else {
            return true;
        };
        // every record holding it moves past it, and the newest one's entry is the one read
        let mut chosen = self.base.as_mut().and_then(|base| base.next_if(|(sort, _)| *sort == lowest));
        // the base's own row, unless a fragment holds its key too, is a lone record's (item 377)
        let mut kept = (chosen.is_some() && self.lone).then_some(Kept::Record);
        for (at, fragment) in self.fragments.iter_mut().enumerate() {
            if let Some(entry) = fragment.next_if(|(sort, _)| *sort == lowest) {
                // the newest fragment holding the key is the one read, and a lone row's if it is one
                // (item 481)
                chosen = Some(entry);
                let lone = self.fragments_lone.get(at).copied().unwrap_or(false);
                kept = lone.then_some(Kept::Fragment(at));
            }
        }
        self.head = chosen;
        self.head_kept = kept;
        true
    }

    /// Where the entry the last peek saw lies, if it is a lone row its fold hands out there rather than
    /// writing it again: the record of the base read now, one live row past a step's bytes that no
    /// fragment holds the key of (item 377), or a fragment of one such row, the newest holding its key
    /// (item 481)
    fn head_kept(&self) -> Option<Kept> {
        // set by the merge that chose the head, and cleared when it is taken
        self.head.and(self.head_kept)
    }

    /// The next entry, without taking it, or that there is none, or that the next record of the base
    /// is needed first
    fn peek(&mut self) -> DiskNext<'b, R> {
        // merged once, and kept until taken
        if !self.fill() {
            return DiskNext::NeedRecord;
        }
        match self.head {
            Some(entry) => DiskNext::Entry(entry),
            None => DiskNext::Done,
        }
    }

    /// Take the entry the last peek saw
    fn take(&mut self) {
        // the head is the entry peeked
        self.head = None;
        self.head_kept = None;
    }
}

/// A part's own rows as a fold holds them: as its step wrote them until the fold reaches the part,
/// validated once it has, and let go once the fold is done with it
/// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
enum HeldPart<R: ShoalSortedTable> {
    /// Not reached yet, as its step wrote them
    Unread(StepCopy),
    /// Validated once, as the fold reached the part
    Read(ValidatedArchive<SortedPartition<R>, StepCopy>),
    /// No rows of its own, or let go once the fold was done with them
    Gone,
}

impl<R: ShoalSortedTable> HeldPart<R> {
    /// A part's rows as its step wrote them, or none once its partition was resident no longer
    ///
    /// # Arguments
    ///
    /// * `rows` - Its rows
    fn of(rows: Option<StepCopy>) -> Self {
        // nothing to hold for a part whose rest is its archive's
        match rows {
            Some(rows) => HeldPart::Unread(rows),
            None => HeldPart::Gone,
        }
    }

    /// Its rows, once validated
    fn archive(&self) -> Option<&ValidatedArchive<SortedPartition<R>, StepCopy>> {
        // only rows the fold reached and validated are read
        match self {
            HeldPart::Read(archive) => Some(archive),
            HeldPart::Unread(_) | HeldPart::Gone => None,
        }
    }

    /// Let its rows go, handing them back if they were validated
    fn take(&mut self) -> Option<ValidatedArchive<SortedPartition<R>, StepCopy>> {
        // whatever it held is gone after
        match std::mem::replace(self, HeldPart::Gone) {
            HeldPart::Read(archive) => Some(archive),
            HeldPart::Unread(_) | HeldPart::Gone => None,
        }
    }
}

/// Where a fold had got to in a part, kept from one record of the base to the next while the part's
/// rows are read again from where they lie, so nothing borrows a part across records and the fold
/// can let each part go as it passes it
/// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
#[derive(Debug, Default, Clone, Copy)]
struct PartState {
    /// Whether what lies at or before its start was passed over
    started: bool,
    /// How many of its own rows the fold has taken or passed over
    consumed: usize,
    /// The place among the fold's pieces its lone row is handed out at, once it is
    kept: Option<usize>,
}

/// Whether an archived partition is one live row past a step's bytes, which a fold hands out where it
/// lies, never deserialized and written again: a part, a record of the base
/// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)), or a fragment
/// over them ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md))
///
/// A smaller row is merged into a piece with its neighbours, as every row was, so a page's pieces stay
/// a step's bytes. Its `check_disk` is handed out as it lies, as an archived record's always is
/// ([F134](../../../../docs/src/features/walked-records-uncopied.md)): a load sets it from what the
/// archive holds, never from a walk.
///
/// # Arguments
///
/// * `archived` - The partition, validated already
/// * `bytes` - Its archived bytes
fn lone_row<R: ShoalSortedTable>(archived: &ArchivedSortedPartition<R>, bytes: usize) -> bool {
    // past a step, one row, and live
    bytes >= crate::server::steps::STEP
        && archived.rows.len() == 1
        && archived.rows.iter().all(|(_, row)| matches!(row, ArchivedMaybeRow::Row(_)))
}

/// The part a fold reads now, its bounds and its own rows, made for each record of the base the fold
/// reads it beside from its held rows and where the fold had got to in them (O168, item 377)
struct PartRows<'p, R: ShoalSortedTable> {
    /// Whether its rows are new rows over the partition's archive, which lies under them
    overlay: bool,
    /// The archived sort key it starts after, none for the partition's first part
    after: Option<&'p <<R as ShoalSortedTable>::Sort as Archive>::Archived>,
    /// The archived sort key it ends at, none for the partition's last part
    last: Option<&'p <<R as ShoalSortedTable>::Sort as Archive>::Archived>,
    /// Its own rows past those the fold has taken or passed over, none once the partition was
    /// resident no longer
    own: Option<ArchivedRows<'p, R>>,
    /// Whether its own rows are one live row past a step's bytes, which the fold hands out where it
    /// lies (item 377)
    lone: bool,
    /// Where the fold has got to in it
    state: PartState,
}

impl<'p, R: ShoalSortedTable> PartRows<'p, R>
where
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
    for<'a> <<R as ShoalSortedTable>::Sort as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    for<'a> <R as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    /// A part's bounds in archived sort keys, each validated, and its own rows from where the fold
    /// had got to in them
    ///
    /// # Arguments
    ///
    /// * `part` - The part, its bounds
    /// * `own` - Its own rows, validated once as the fold first reached them, none for a part with none
    /// * `state` - Where the fold had got to in it
    ///
    /// # Errors
    ///
    /// What does not validate.
    fn new(
        part: &'p WalkPart,
        own: Option<&'p ValidatedArchive<SortedPartition<R>, StepCopy>>,
        state: PartState,
    ) -> Result<Self, rkyv::rancor::Error> {
        // each bound validated as the fold reads the part
        let after = match &part.after {
            Some(bytes) => Some(<R::Sort as RkyvSupport>::access(bytes)?),
            None => None,
        };
        let last = match &part.last {
            Some(bytes) => Some(<R::Sort as RkyvSupport>::access(bytes)?),
            None => None,
        };
        // its rows past those the fold has taken or passed over, read where they lie
        let lone = own.is_some_and(|own| lone_row(own.archived(), own.len()));
        let own = own.map(|own| {
            let rows: Box<dyn Iterator<Item = ArchivedEntry<'p, R>> + 'p> =
                Box::new(own.archived().rows.iter().skip(state.consumed));
            rows.peekable()
        });
        Ok(PartRows {
            overlay: part.overlay,
            after,
            last,
            own,
            lone,
            state,
        })
    }

    /// Whether a key lies past the part's start
    ///
    /// # Arguments
    ///
    /// * `sort` - The key
    fn past_start(&self, sort: &<<R as ShoalSortedTable>::Sort as Archive>::Archived) -> bool {
        // past where it starts after, or anywhere for the first part
        self.after.is_none_or(|after| sort > after)
    }

    /// Whether a key lies within the part's end
    ///
    /// # Arguments
    ///
    /// * `sort` - The key
    fn within(&self, sort: &<<R as ShoalSortedTable>::Sort as Archive>::Archived) -> bool {
        // at or before where it ends, or anywhere for the last part
        self.last.is_none_or(|last| sort <= last)
    }

    /// Pass over its own rows at or before its start, an earlier part's
    fn pass_own_start(&mut self) {
        // its bound read before its rows are borrowed
        let after = self.after;
        if let Some(rows) = self.own.as_mut() {
            // each passed over counted, so the part is read again from past it
            while rows.next_if(|(sort, _)| after.is_some_and(|after| *sort <= after)).is_some() {
                self.state.consumed += 1;
            }
        }
    }

    /// Its next own row within its end, without taking it
    fn own_next(&mut self) -> Option<ArchivedEntry<'p, R>> {
        // its bound read before its rows are borrowed
        let last = self.last;
        self.own
            .as_mut()
            .and_then(|rows| rows.peek().copied())
            .filter(|(sort, _)| last.is_none_or(|last| *sort <= last))
    }

    /// Take its next own row
    fn take_own(&mut self) {
        // the row own_next saw, counted so the part is read again from past it
        if let Some(rows) = self.own.as_mut() {
            if rows.next().is_some() {
                self.state.consumed += 1;
            }
        }
    }
}

/// What a lone row past a step a fold's merge hands out where it lies is held in (item 377)
#[derive(Debug, Clone, Copy)]
enum Kept {
    /// The part the merge reads now, its own one row
    Part,
    /// The record of the base the merge reads now, its one row
    Record,
    /// A fragment over the base, by its place among them oldest first, its one row
    /// ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md))
    Fragment(usize),
}

/// Where a fold's merge stopped over one record of a partition's base (O168)
enum Merged {
    /// The record is read past, and the next is needed to go on
    NeedRecord,
    /// Every part is done
    Done,
    /// The budget shed a piece the merge made
    Shed(Shed),
}

/// One piece a fold hands out, in its place among the others: one it made, or a lone row past a step
/// handed out where it lies, its bytes placed once the fold lets go of what it read them from
/// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
enum PieceSlot {
    /// A piece the fold made, or a lone row's bytes once placed
    Bytes(RecordBytes),
    /// A lone row's place, its bytes not placed yet
    Kept,
}

/// The pieces a fold of a walked partition has made, and the one it fills (M23)
struct FoldedPieces<R: ShoalSortedTable> {
    /// The partition's key
    key: u64,
    /// The piece being filled, its live rows alone
    piece: SortedPartition<R>,
    /// The bytes its rows take, as a partition counts them
    counted: usize,
    /// The live rows of every piece
    rows: u32,
    /// The pieces, in sort order, a lone row's among them where it lies (item 377)
    pieces: Vec<PieceSlot>,
    /// The live rows of each piece made, beside it (F132)
    piece_rows: Vec<u32>,
}

impl<R: ShoalSortedTable> FoldedPieces<R>
where
    SortedPartition<R>: RkyvSupport,
{
    /// No piece made, and an empty one to fill
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    fn new(key: u64) -> Self {
        // a piece holds the partition's rows whole, so nothing of it is left on disk to merge
        let mut piece = SortedPartition::new(key);
        piece.check_disk = false;
        FoldedPieces {
            key,
            piece,
            counted: 0,
            rows: 0,
            pieces: Vec::new(),
            piece_rows: Vec::new(),
        }
    }

    /// Add a live row to the piece being filled, and say whether it holds a step's bytes now
    ///
    /// # Arguments
    ///
    /// * `sort` - The row's sort key
    /// * `row` - The row
    fn push(&mut self, sort: R::Sort, row: R) -> bool {
        // counted as the partition counts a row, its slot of a node included
        self.counted += std::mem::size_of::<(R::Sort, MaybeRow<R>)>()
            + SortedPartition::<R>::key_heap(&sort)
            + SortedPartition::<R>::row_heap(&row);
        self.piece.rows.insert(sort, MaybeRow::Row(row));
        self.rows += 1;
        self.counted >= crate::server::steps::STEP
    }

    /// Make the piece being filled, and start another
    ///
    /// Returns the bytes the piece took, which the page's steps count.
    ///
    /// # Errors
    ///
    /// Fails if the piece cannot be serialized.
    fn make(&mut self) -> Result<usize, ServerError> {
        // counted again from its rows, then encoded
        let mut piece = std::mem::replace(&mut self.piece, SortedPartition::new(self.key));
        self.piece.check_disk = false;
        self.counted = 0;
        piece.strip_tombstones();
        // its live rows, which a scan's answer names in the piece's chunk (F132)
        let live = u32::try_from(piece.rows.len()).map_err(|_| {
            ServerError::GlommioGeneric(format!(
                "a piece of walked partition {:016x} holds more rows than a chunk can name",
                self.key
            ))
        })?;
        let bytes = RkyvSupport::serialize(&piece)?;
        let made = bytes.len();
        self.pieces.push(PieceSlot::Bytes(RecordBytes::from(bytes)));
        self.piece_rows.push(live);
        Ok(made)
    }

    /// Keep a place among the pieces for a lone live row handed out where it lies, after every piece
    /// made before it, the piece being filled made first with [`Self::make_rest`] (item 377)
    ///
    /// Returns its place, which [`Self::place`] fills once the fold lets go of what holds its bytes.
    fn keep(&mut self) -> usize {
        // one live row, after every piece before it
        self.pieces.push(PieceSlot::Kept);
        self.piece_rows.push(1);
        self.rows += 1;
        self.pieces.len() - 1
    }

    /// Place a lone row's bytes at the place kept for them (item 377)
    ///
    /// # Arguments
    ///
    /// * `at` - The place [`Self::keep`] kept
    /// * `bytes` - The row's bytes, as a partition of it alone
    ///
    /// # Errors
    ///
    /// A place never kept, or filled already, which no fold asks.
    fn place(&mut self, at: usize, bytes: RecordBytes) -> Result<(), ServerError> {
        // only a place kept and not yet filled takes them
        match self.pieces.get_mut(at) {
            Some(slot @ PieceSlot::Kept) => {
                *slot = PieceSlot::Bytes(bytes);
                Ok(())
            }
            _ => Err(ServerError::GlommioGeneric(format!(
                "walked partition {:016x}'s lone row was placed where no place was kept",
                self.key
            ))),
        }
    }

    /// Make the piece left part filled, if it holds a row, and say the bytes it took, which its fold
    /// draws for as it drew for every piece before it (O168)
    ///
    /// # Errors
    ///
    /// Fails if the piece cannot be serialized.
    fn make_rest(&mut self) -> Result<Option<usize>, ServerError> {
        // nothing left part filled makes no piece
        if self.piece.rows.is_empty() {
            return Ok(None);
        }
        self.make().map(Some)
    }

    /// The partition's live rows, every piece, and each piece's live rows, or none if no row lived;
    /// the piece left part filled is made first with [`Self::make_rest`]
    ///
    /// # Errors
    ///
    /// A lone row's place never filled, which no fold leaves (item 377).
    fn finish(self) -> Result<Option<(u32, Vec<RecordBytes>, Vec<u32>)>, ServerError> {
        // no row lived, so nothing is handed out
        if self.rows == 0 {
            return Ok(None);
        }
        // every piece made, the last among them, and every lone row placed
        let key = self.key;
        let pieces = self
            .pieces
            .into_iter()
            .map(|slot| match slot {
                PieceSlot::Bytes(bytes) => Ok(bytes),
                PieceSlot::Kept => Err(ServerError::GlommioGeneric(format!(
                    "walked partition {key:016x}'s lone row was never placed"
                ))),
            })
            .collect::<Result<Vec<RecordBytes>, ServerError>>()?;
        Ok(Some((self.rows, pieces, self.piece_rows)))
    }
}

#[cfg_attr(feature = "hotpath", hotpath::measure_all)]
impl<R: ShoalSortedTable + 'static, S: StorageSupport, N: TableNameSupport>
    PersistentSortedTable<R, S, N>
where
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
    <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: rkyv::Deserialize<
        <R as ShoalTableSupport>::UpdateData,
        Strategy<Pool, rkyv::rancor::Error>,
    >,
    <<R as ShoalSortedTable>::Sort as Archive>::Archived:
        rkyv::Deserialize<<R as ShoalSortedTable>::Sort, Strategy<Pool, rkyv::rancor::Error>>,
    <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
    for<'a> <<R as ShoalSortedTable>::Sort as Archive>::Archived: rkyv::bytecheck::CheckBytes<
        Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
    for<'a> <R as Archive>::Archived: rkyv::bytecheck::CheckBytes<
        Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
    for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    /// Fold a shard's intent logs of this table into its archives, with no table built
    ///
    /// The rehome's first step ([F47](../../../../docs/src/features/local-rehome.md)): what a
    /// start would replay and then compact, done without the replay, so a vanished executor's
    /// data is archives and a map before it is copied.
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The name of the shard whose logs are folded
    /// * `shard_table_name` - The table, as the shard's messages name it
    /// * `conf` - The Shoal config
    pub async fn fold_intents(
        shard_name: &str,
        shard_table_name: <S::Database as ShoalDatabase>::TableNames,
        conf: &Conf,
    ) -> Result<u64, ServerError> {
        // the engine does the folding; this only names the partition and row types
        S::fold_intents::<SortedPartition<R>, R>(shard_name, shard_table_name, conf).await
    }

    /// Write every archived partition some shards hold of this table as one snapshot file
    ///
    /// The export of a standalone node, after a fold
    /// ([F49](../../../../docs/src/features/backup-and-recovery.md)); an ephemeral table
    /// refuses, since nothing of it is on disk. Returns the manifest of the file written.
    ///
    /// # Arguments
    ///
    /// * `shard_names` - The shards whose archives are exported
    /// * `conf` - The Shoal config
    /// * `path` - The file to write
    /// * `provenance` - Where the export is made and which file format it is written in
    /// * `group` - The group the file is written under, which a restore ignores
    /// * `table_fingerprint` - The table's own fingerprint
    pub async fn export_archives(
        shard_names: &[String],
        conf: &Conf,
        path: &std::path::Path,
        provenance: &crate::server::replication::snapshot::SnapshotProvenance,
        group: crate::shared::identity::GroupId,
        table_fingerprint: u64,
    ) -> Result<crate::server::replication::snapshot::SnapshotManifest, ServerError> {
        // the engine does the export; this only names the partition and row types
        S::export_archives::<SortedPartition<R>, R>(shard_names, conf, path, provenance, group, table_fingerprint).await
    }

    /// Create a persistent shoal table
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The id of the shard that owns this table
    /// * `conf` - The Shoal config
    #[instrument(name = "PersistentTable::new", skip_all, fields(shard_name, table_name = ?table_name), err(Debug))]
    pub async fn new(
        shard_name: &str,
        table_name: N,
        shard_table_name: <S::Database as ShoalDatabase>::TableNames,
        shard_archive_map: &FullArchiveMap<N>,
        loader_channels: &mut HashMap<
            Loaders,
            (AsyncSender<LoaderMsg<N>>, AsyncReceiver<LoaderMsg<N>>),
        >,
        conf: &Conf,
        medium_priority: TaskQueueHandle,
        merge_priority: TaskQueueHandle,
        memory_usage: &Arc<RefCell<usize>>,
        lru: &Arc<RefCell<crate::server::memory::EvictionList<(N, u64)>>>,
        shard_local_tx: &AsyncSender<ServerMsg<S::Database>>,
    ) -> Result<Self, ServerError> {
        // make sure we have a loader channel for filesystems
        let (loader_tx, _) = loader_channels
            .entry(S::loader_kind())
            .or_insert_with(|| kanal::unbounded_async());
        // build our table
        let mut table = Self {
            table_name,
            partitions: ResidentPartitions::new(),
            storage: S::new::<SortedPartition<R>, R, N>(
                shard_name,
                table_name,
                shard_table_name,
                shard_archive_map,
                conf,
                medium_priority,
                merge_priority,
                shard_local_tx,
            )
            .await?,
            // this matches the generation our storage engine starts in
            generation: 1,
            flushed_generation: 0,
            pending: PendingResponse::<R>::with_capacity(100),
            pending_data: PendingGets::with_capacity(500),
            pending_exists: HashMap::with_capacity(500),
            pending_totals: HashMap::new(),
            flushed: Vec::with_capacity(1000),
            loader_tx: loader_tx.clone(),
            blocked: ParkedQueries::with_capacity(1000),
            max_pending_writes: conf.networking.max_pending_writes,
            max_parked_queries: conf.networking.max_parked_queries,
            row_bound: conf.row_bound(),
            loading: HashSet::new(),
            decoding: HashSet::new(),
            load_levels: HashMap::new(),
            stale: HashSet::new(),
            memory_usage: memory_usage.clone(),
            lru: lru.clone(),
            // nothing has been replayed yet so nothing has been discarded
            recovery: RecoveryStats::default(),
        };
        // load our intent log, keeping what replaying it had to discard
        table.recovery = table
            .storage
            .read_intents(
                conf,
                table.generation,
                &mut table.partitions,
                &mut table.memory_usage,
            )
            .await?;
        // compact our intent log
        let progress = table.storage.compact_if_needed::<R>(true).await?;
        // that rotation sealed the generation we just replayed, so our new writes
        // belong to the generation it opened rather than the one we replayed into
        table.generation = progress.generation;
        Ok(table)
    }

    /// Get the storage engine kind
    pub fn loader_kind(&self) -> Loaders {
        S::loader_kind()
    }

    /// Get what replaying this tables intent logs had to discard
    pub fn recovery_stats(&self) -> RecoveryStats {
        self.recovery
    }

    /// The bytes this table's partition index holds, estimated from its capacity
    ///
    /// Each tablet's map is sized for the most partitions it held at once until an eviction
    /// shrinks it, and those buckets are memory no eviction budget counts
    /// ([cluster testing](../../../../docs/src/cluster-testing/performance.md#memory-at-ten-times-the-dataset)).
    #[must_use]
    pub fn index_bytes(&self) -> usize {
        // the tablets' index and every tablet's buckets
        self.partitions.index_bytes()
    }

    /// The channel this table's compactor takes jobs on, if it has one
    pub fn compaction_sink(&self) -> Option<AsyncSender<crate::storage::CompactionJob>> {
        self.storage.compaction_sink()
    }

    /// Spawn the loader for this storage engine type
    pub async fn spawn_loader(
        &self,
        table_map: &FullArchiveMap<<S::Database as ShoalDatabase>::TableNames>,
        loader_rx: &AsyncReceiver<LoaderMsg<<S::Database as ShoalDatabase>::TableNames>>,
        shard_local_tx: &AsyncSender<ServerMsg<S::Database>>,
    ) -> Result<(), ServerError> {
        // spawn the loader for our storage engine
        self.storage
            .spawn_loader(&table_map, loader_rx, shard_local_tx)
            .await
    }

    /// Load this partition from disk if needed
    ///
    /// The generation returned alongside any unblocked queries is the generation our
    /// caller will mark this partition evictable at. That has to be the newest
    /// compacted generation and not the one we are writing in: the queries we are
    /// about to release can modify this partition, and their intents would land in
    /// an intent log that has not been compacted yet.
    ///
    /// This is where an archives bytes are validated, once, so a corrupt archive fails the
    /// read that produced it rather than the first query that happens to touch it.
    pub async fn load_partition(
        &mut self,
        loaded: LoadedPartition,
    ) -> Result<PartitionLoad<SortedQuery<R>>, ServerError> {
        // remember which partition this is, since the load is consumed below
        let partition_id = loaded.partition_id;
        // a read an apply asked for has landed, whatever else was waiting on it
        self.loading.remove(&partition_id);
        // and the span of the read that produced it, for the same reason
        let read_span = loaded.span.clone();
        // a read a snapshot install made stale is asked for again from the new map entry, and
        // whatever waits on it keeps waiting; a partition the install removed releases them
        // to answer without a read ([F43](../../../../docs/src/features/node-recovery.md))
        if self.stale.remove(&partition_id) {
            // asked again as a merge if rows are still held over the archive, which an install's eviction
            // leaves none of (O201), and decoded for the writes waiting on a decode of a copy held in place the
            // install evicted (O227)
            let held = self.decoding.remove(&partition_id);
            let merge = self.merges_on_load(partition_id) || held;
            if self
                .storage
                // at the level of the read it replaces, its answer still raised to what waits on it (F174, Resolved
                // #513 and #514)
                .load_partition(self.table_name, partition_id, &read_span, merge, loaded.level.clone(), &self.loader_tx)
                .await?
            {
                self.loading.insert(partition_id);
                self.load_levels.insert(partition_id, loaded.level);
                return Ok(PartitionLoad::Idle);
            }
            return Ok(PartitionLoad::Failed(
                self.fail_partition(partition_id, &read_span, None)
                    .unwrap_or_default(),
            ));
        }
        // nothing waits on its read any longer to raise it
        self.load_levels.remove(&partition_id);
        // whether this is the decode a write asked of a copy held in place, which replaces that copy (O227)
        let held = self.decoding.remove(&partition_id);
        // overlay any existing loaded partition data on this newly loaded partition
        match self.partitions.entry(loaded.partition_id) {
            hash_map::Entry::Occupied(mut entry) => match entry.get_mut() {
                // the decode a write asked of this very copy replaces it, held loaded, and releases the writes
                // parked on it, which replay over the decoded rows
                // ([O227](../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
                MaybeLoaded::Accessible(resident) if held => {
                    // what the held copy was charged at
                    let held_len = Resident::len(resident);
                    // the loader's decoded copy taken back as this table's type, or the pieces as they came
                    // deserialized here, where the map had no decode
                    let partition = match decode_read::<R>(loaded.data) {
                        Ok(partition) => partition,
                        Err(error) => {
                            event!(
                                Level::ERROR,
                                msg = "A held partition's decode could not be read back",
                                table = %self.table_name,
                                partition_id,
                                error = ?error,
                            );
                            // the held copy stays as it was, evictable again, and the writes parked on it
                            // answer with the failure
                            self.lru.borrow_mut().put((self.table_name, partition_id), held_len);
                            return Ok(PartitionLoad::Failed(
                                self.fail_partition(
                                    partition_id,
                                    &read_span,
                                    Some(&corrupt_archive(self.table_name, partition_id)),
                                )
                                .unwrap_or_default(),
                            ));
                        }
                    };
                    let mut partition = partition;
                    // it is the whole partition from disk, so there is nothing more on disk to load
                    partition.check_disk = false;
                    let size = partition.size();
                    // generation zero, since every row of it is on disk already: it can be evicted as soon as
                    // nothing waits on it, as a folded chain can
                    entry.insert(MaybeLoaded::Loaded {
                        partition: Box::new(partition),
                        generation: 0,
                    });
                    // the counter moves from the held copy's bytes to the decoded rows' size
                    adjust_memory_usage(&self.memory_usage, size.cast_signed() - held_len.cast_signed());
                    // off the eviction list until the writes parked on it have replayed
                    self.lru
                        .borrow_mut()
                        .pop(&(self.table_name, loaded.partition_id));
                    return Ok(self.release_loaded(partition_id, &read_span));
                }
                // an archive resident already is another copy of the extent we just read, from a
                // second read that raced the first, so keep it and drop ours - both arms are
                // named, since a pattern that quietly did not match is how this was once silent
                // ([Resolved #30](../../../../docs/src/appendix/resolved/resident-copy-collision.md))
                MaybeLoaded::Accessible(resident) => {
                    // compare the two record by record, saying so if they disagree; nothing is
                    // kept or charged. A merge's copy the loader decoded, or a chain's it folded, holds no
                    // bytes to compare, and goes as it came (O201, O228)
                    if !matches!(loaded.data, PartitionRead::Decoded(_)) {
                        let held: Vec<&[u8]> = resident.pieces().iter().map(ValidatedArchive::as_bytes).collect();
                        settle_resident_read(self.table_name, partition_id, &held, &loaded.data.records());
                    }
                }
                // if this partition is loaded then insert its current rows ontop of this loaded data
                MaybeLoaded::Loaded { partition, .. } => {
                    // get the current size of this partition
                    let old_size = partition.size();
                    // a merge's pieces the loader decoded, a step each, and a chain's it folded so, come
                    // counted, so only our rows are replayed over them; any other read is deserialized here
                    // and recounted (O201, O228)
                    let counted = matches!(loaded.data, PartitionRead::Decoded(_));
                    // access and deserialize our loaded partitions data
                    //
                    // this is where a corrupt archive shows up on the merge path, and it has to
                    // release the queries parked on it rather than propagate: an error out of
                    // here ends the shard, and every one of those queries is parked on a
                    // `blocked` entry that only a completed load ever drains
                    let merged = decode_read::<R>(loaded.data);
                    let new = match merged {
                        Ok(new) => new,
                        Err(error) => {
                            event!(
                                Level::ERROR,
                                msg = "A loaded partition could not be read back",
                                table = %self.table_name,
                                partition_id,
                                error = ?error,
                            );
                            // answer the queries parked on this read with the failure
                            return Ok(PartitionLoad::Failed(
                                self.fail_partition(
                                    partition_id,
                                    &read_span,
                                    Some(&corrupt_archive(self.table_name, partition_id)),
                                )
                                .unwrap_or_default(),
                            ));
                        }
                    };
                    // replay our in memory rows ontop of the copy we just read from disk, its size kept
                    // by our rows' deltas where the loader counted it, and recounted where it did not
                    if counted {
                        partition.merge_counted(new);
                    } else {
                        partition.merge_from_disk(new);
                    }
                    // calculate the difference in our partition size
                    let diff = partition.size().cast_signed() - old_size.cast_signed();
                    // merging in the disk copy can only grow this partition since our in
                    // memory rows win every collision, but apply the diff signed anyway so
                    // drift in the delta maintained sizes can never wrap our counter
                    adjust_memory_usage(&self.memory_usage, diff);
                    // remove this partition from our cache until any blocked queries have completed
                    self.lru
                        .borrow_mut()
                        .pop(&(self.table_name, loaded.partition_id));
                }
            },
            // this partition does not have any already loaded data
            hash_map::Entry::Vacant(entry) => {
                // a chain folded into one partition was deserialized to be folded, so it is
                // held loaded rather than read in place; generation zero, since every row of it
                // is on disk already and it can be evicted as soon as nothing waits on it
                // ([F61](../../../../docs/src/features/fragmented-partitions.md)); a partition
                // in pieces is held as its records lie, each validated apart (F133)
                let validated = match loaded.data {
                    // validate this one record once, here, instead of on every query that reads it
                    PartitionRead::Whole(PartitionBytes::Record(read)) => {
                        hotpath::measure_block!("ValidatedArchive::new", {
                            ValidatedArchive::new(read).map(|archive| vec![archive])
                        })
                    }
                    // each piece was checked in the loader's task, a step between each, so each is
                    // made an archive here without validating it again
                    // ([O165](../../../../docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call))
                    PartitionRead::Pieces(pieces) => pieces
                        .into_iter()
                        .map(ValidatedArchive::from_checked)
                        .collect::<Result<Vec<_>, _>>(),
                    // and a merge's pieces the loader decoded under rows evicted since its read was asked
                    // are held loaded as they came, rather than thrown away and read again (O201), as is a
                    // chain of pieces the loader decoded and folded a step a record, which the loop no longer
                    // validates or deserializes whole (O228)
                    read @ (PartitionRead::Whole(PartitionBytes::Folded(_)) | PartitionRead::Decoded(_)) => {
                        let decoded = decode_read::<R>(read);
                        let mut partition = match decoded {
                            Ok(partition) => partition,
                            Err(error) => {
                                event!(
                                    Level::ERROR,
                                    msg = "A folded or decoded partition could not be read back",
                                    table = %self.table_name,
                                    partition_id,
                                    error = ?error,
                                );
                                return Ok(PartitionLoad::Failed(
                                    self.fail_partition(
                                        partition_id,
                                        &read_span,
                                        Some(&corrupt_archive(self.table_name, partition_id)),
                                    )
                                    .unwrap_or_default(),
                                ));
                            }
                        };
                        // the whole partition is here, so there is nothing more on disk to load
                        partition.check_disk = false;
                        let size = partition.size();
                        entry.insert(MaybeLoaded::Loaded {
                            partition: Box::new(partition),
                            generation: 0,
                        });
                        *self.memory_usage.borrow_mut() += size;
                        self.lru
                            .borrow_mut()
                            .pop(&(self.table_name, loaded.partition_id));
                        return Ok(self.release_loaded(partition_id, &read_span));
                    }
                };
                // a corrupt archive releases the queries parked on it rather than propagating
                //
                // returning the error here would end the shard, and would leave every query
                // parked on this partition in `blocked`, which only a completed load drains
                let archive = match validated.map(ValidatedPieces::from_pieces) {
                    Ok(Some(archive)) => archive,
                    // a read of no records is no partition, refused as one that does not validate
                    Ok(None) => {
                        event!(
                            Level::ERROR,
                            msg = "A loaded partition was read as no records",
                            table = %self.table_name,
                            partition_id,
                        );
                        return Ok(PartitionLoad::Failed(
                            self.fail_partition(
                                partition_id,
                                &read_span,
                                Some(&corrupt_archive(self.table_name, partition_id)),
                            )
                            .unwrap_or_default(),
                        ));
                    }
                    Err(error) => {
                        event!(
                            Level::ERROR,
                            msg = "A loaded partition failed validation",
                            table = %self.table_name,
                            partition_id,
                            error = ?error,
                        );
                        // answer the queries parked on this read with the failure
                        return Ok(PartitionLoad::Failed(
                            self.fail_partition(
                                partition_id,
                                &read_span,
                                Some(&corrupt_archive(self.table_name, partition_id)),
                            )
                            .unwrap_or_default(),
                        ));
                    }
                };
                // get the size of our data, which is only charged once it is known to be good
                let size = Resident::len(&archive);
                // wrap our raw data so that we can access it only when needed
                let wrapped = MaybeLoaded::Accessible(archive);
                // insert our newly loaded and wrapped data
                entry.insert(wrapped);
                // increment our memory usage
                *self.memory_usage.borrow_mut() += size;
                // remove this partition from our cache until any blocked queries have completed
                self.lru
                    .borrow_mut()
                    .pop(&(self.table_name, loaded.partition_id));
            }
        }
        // get the queries that were blocked on this partition
        Ok(self.release_loaded(partition_id, &read_span))
    }

    /// Whether a read of a partition asked for now is for a merge under rows this table holds over its
    /// archive, whose pieces the loader decodes a step each rather than handing them on to be held in place
    /// ([O201](../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
    ///
    /// Only a hint: whatever the partition is when the read lands, the landing takes the read as it
    /// came.
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The partition
    fn merges_on_load(&self, partition_key: u64) -> bool {
        // rows written before its archive was read are held alone over it
        matches!(
            self.partitions.get(&partition_key),
            Some(MaybeLoaded::Loaded { partition, .. }) if partition.check_disk
        )
    }

    /// Release the queries parked on a partition whose read has landed
    ///
    /// # Arguments
    ///
    /// * `partition_id` - The partition that was read
    /// * `read_span` - The span of the read, which the released queries are linked to
    fn release_loaded(&mut self, partition_id: u64, read_span: &Span) -> PartitionLoad<SortedQuery<R>> {
        // get the queries that were blocked on this partition
        match self.blocked.take(&partition_id) {
            Some(unblocked) => {
                // put every query this read released in the same trace as the read
                link_released(&unblocked, read_span);
                PartitionLoad::Loaded(unblocked, self.flushed_generation)
            }
            // no query replays to have it marked evictable after, as a released one's `MarkEvictable` does, so
            // a read an apply asked for is listed here, where it lands, if nothing it holds is newer than its archive
            // ([item 504](../../../../docs/src/appendix/resolved/apply-reads-left-unlisted.md))
            None => {
                self.list_if_evictable(partition_id);
                PartitionLoad::Idle
            }
        }
    }

    /// Put a resident partition on the eviction list if nothing it holds is newer than the archives
    ///
    /// For a read that lands with no query parked on it, which an apply asks for: its batch waits in its group,
    /// not on this table, so no replay is followed by the `MarkEvictable` that lists a partition a get's read
    /// landed for. A write the resumed apply makes takes it off again, as every write does
    /// ([item 504](../../../../docs/src/appendix/resolved/apply-reads-left-unlisted.md)).
    ///
    /// # Arguments
    ///
    /// * `partition_id` - The partition whose read landed
    fn list_if_evictable(&mut self, partition_id: u64) {
        // a copy held in place, or one loaded at a generation already compacted
        if let Some(partition) = self.partitions.get(&partition_id) {
            if partition.is_evictable(self.flushed_generation) {
                let size = partition.size();
                self.lru.borrow_mut().put((self.table_name, partition_id), size);
            }
        }
    }

    /// Release the queries parked on a partition that could not be read
    ///
    /// A load completing is the only thing that drains `blocked`, so without this a failed
    /// read leaves every query it was carrying parked forever and their clients waiting on
    /// responses that nothing will ever produce.
    ///
    /// Each released query is marked to answer without that read, because the entry it failed
    /// on is still in the archive map for every failure except a pruned partition - so a replay
    /// that consulted disk again would park on the same failure and never terminate.
    ///
    /// # Arguments
    ///
    /// * `partition_id` - The partition that could not be read
    /// * `read` - The span of the read that gave up, which the queries it releases are linked to
    /// * `error` - What the released queries should answer with, if this was a failure at all
    #[instrument(name = "PersistentTable::fail_partition", skip(self, read, error))]
    pub fn fail_partition(
        &mut self,
        partition_id: u64,
        read: &Span,
        error: Option<&ResponseError>,
    ) -> Option<Vec<(QueryMetadata, SortedQuery<R>)>> {
        // a read an apply asked for gave up, whatever else was waiting on it
        self.loading.remove(&partition_id);
        // and nothing waits on it any longer to raise it (Resolved #513 and #514)
        self.load_levels.remove(&partition_id);
        // and a decode a write asked of a copy held in place, which leaves that copy as it was, evictable
        // again (O227)
        if self.decoding.remove(&partition_id) {
            if let Some(held @ MaybeLoaded::Accessible(_)) = self.partitions.get(&partition_id) {
                let size = held.size();
                self.lru.borrow_mut().put((self.table_name, partition_id), size);
            }
        }
        // a read that found the partition in no archive is the answer a lookup on the loop gives
        // for one it rules out, and is remembered the same way: since the map is paged, the
        // loader is what reads the index page that says so
        // ([F76](../../../../docs/src/features/paged-archive-map.md))
        if error.is_none() {
            self.mark_absent_from_disk(partition_id);
        }
        // take the queries that were parked on this partition
        let blocked = self.blocked.take(&partition_id);
        // a marking while the read was in flight passed the partition over for the read's landing, and a read
        // that failed is followed by no marking, so it is listed here if nothing it holds is newer than its
        // archive (item 506)
        self.list_if_evictable(partition_id);
        let mut blocked = blocked?;
        // log how many queries this release let go: a read that failed is a warning, and a
        // partition no archive holds is no failure at all, only what a paged map learns by
        // reading a page, as the loader logs it (item 318)
        match error {
            Some(error) => event!(
                Level::WARN,
                msg = "Releasing queries parked on a partition that could not be read",
                table = %self.table_name,
                partition_id,
                released = blocked.len(),
                code = error.code,
            ),
            None => event!(
                Level::DEBUG,
                msg = "Releasing queries parked on a partition no archive holds",
                table = %self.table_name,
                partition_id,
                released = blocked.len(),
            ),
        }
        // mark each of them to answer without the read that just failed
        for (meta, _) in &mut blocked {
            meta.skip_disk = Some(partition_id);
            // and to answer with the failure rather than with what they can still see
            //
            // a partition that was pruned carries no failure, because a query replayed
            // against one really has found everything there is to find
            meta.failed = error.cloned();
        }
        // put every query this failure released in the same trace as the read that failed
        link_released(&blocked, read);
        Some(blocked)
    }

    /// Block a query on a partition being loaded from disk
    ///
    /// Says whether this query was parked, whether this partition has no data on disk to wait
    /// for, in which case the caller should answer now, or whether it was shed because this
    /// table already holds `max_parked_queries` parked queries. A query is only ever shed
    /// before anything was pushed or asked for, and only when `may_shed` says no part of it
    /// is parked already ([Resolved #15](../../../../docs/src/appendix/resolved/backlog-bounds.md)).
    ///
    /// A read already in flight for this partition - one a parked query asked for, or one a
    /// replicated apply asked for through `request_load` - is waited on rather than asked for
    /// again, so at most one read of a partition is ever outstanding.
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The key of the partition this query needs
    /// * `meta` - The metadata for the query to park
    /// * `query` - The query to replay once this partition has been loaded
    /// * `may_shed` - Whether this query has parked nothing yet, so it may still be shed
    #[instrument(name = "PersistentTable::block_on_load", skip_all)]
    async fn block_on_load(
        &mut self,
        partition_key: u64,
        meta: &QueryMetadata,
        query: SortedQuery<R>,
        may_shed: bool,
    ) -> Parking {
        // a write's read has its pieces decoded by the loader, a step each, since the write deserializes them
        // whatever it finds (O227)
        let decode = query.is_write();
        // a query released by a failed load answers without the read that just failed, since
        // asking for it again would only park this query on the same failure - unless another
        // read of it is already in flight, which it queues behind like any other query
        if meta.skip_disk == Some(partition_key) && !self.blocked.contains_key(&partition_key) {
            return Parking::Absent;
        }
        // a table holding as many parked queries as it may sheds this one before it parks,
        // rather than growing the parked set by arrival rate times read latency
        if may_shed && self.blocked.len() >= self.max_parked_queries {
            return Parking::Shed;
        }
        // if this partition already has blocked queries then a load is in flight
        // for it, so queue behind that load rather than requesting it again, its answer raised to this query's level
        // ([Resolved #514](../../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
        let Err(query) = self.blocked.join(partition_key, meta, query) else {
            self.raise_load(partition_key, QueueLevel::of(meta.latency));
            return Parking::Parked;
        };
        // a read a replicated apply asked for is in flight too, and its landing drains
        // `blocked` like any other, so park behind it rather than asking for a second read
        // that would land on the copy the first one made resident
        // ([Resolved #121](../../../../docs/src/appendix/resolved/resident-copy-collision.md))
        if self.loading.contains(&partition_key) {
            // park this query behind the read the apply already requested, which an apply's answer is already above
            self.blocked.park(partition_key, meta, query);
            self.raise_load(partition_key, QueueLevel::of(meta.latency));
            return Parking::Parked;
        }
        // the read runs in the task queue of the query's level, and its answer waits at the highest level that parks
        // on it (F174, Resolved #514)
        let level = LoadLevel::new(meta.latency);
        // try to load this partition from disk if it exists
        let will_load = match self
            .storage
            .load_partition(
                self.table_name,
                partition_key,
                // the read this asks for belongs in the trace of the query that parks on it
                &meta.span,
                // a merge under rows held over the archive has its pieces decoded by the loader (O201), and so
                // does a write's read (O227)
                self.merges_on_load(partition_key) || decode,
                level.clone(),
                &self.loader_tx,
            )
            .await
        {
            Ok(will_load) => will_load,
            // the loader could not take the request, so nothing was parked and nothing will land
            Err(error) => return read_not_asked(self.table_name, partition_key, &error),
        };
        // if this partition has no data on disk then there is nothing to wait for
        if !will_load {
            // and nothing will be until this shard writes it, at which point what it writes
            // is what this partition is already holding - so remember this answer instead of
            // asking again on every query that touches this partition
            self.mark_absent_from_disk(partition_key);
            return Parking::Absent;
        }
        // park this query until its partition has been loaded from disk, its read's level kept for what parks after
        self.blocked.park(partition_key, meta, query);
        self.load_levels.insert(partition_key, level);
        Parking::Parked
    }

    /// Raise the level a read or decode in flight is answered at to a waiter's
    /// ([Resolved #513 and #514](../../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
    ///
    /// # Arguments
    ///
    /// * `key` - The partition whose read is in flight
    /// * `level` - The level of what now waits on it
    fn raise_load(&self, key: u64, level: QueueLevel) {
        // a read this table asked for, raised if the waiter is above everything before it
        if let Some(load) = self.load_levels.get(&key) {
            load.raise(level);
        }
    }

    /// Whether a partition is held in place in more than one piece, which a write has the loader decode a step at a
    /// time rather than deserializing it whole on the shard's loop
    /// ([O227](../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
    ///
    /// A partition of one record is one bounded deserialization, which a write takes on the loop as it always has.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition
    fn held_in_pieces(&self, key: u64) -> bool {
        // more than one record held where it lies
        matches!(self.partitions.get(&key), Some(MaybeLoaded::Accessible(read)) if read.pieces().len() > 1)
    }

    /// Ask the loader to decode a partition held in place in pieces, a step each, saying whether it will (O227)
    ///
    /// Each piece goes by handle with what its validation found, so nothing is read or validated again. The decode
    /// is recorded, so its landing replaces the held copy, and the partition leaves the eviction list until it lands,
    /// so the copy decoded is the copy it replaces.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition
    /// * `span` - The span of the write asking for it, which the decode hangs off
    /// * `level` - The level its copy waits at, raised by whatever waits on it (Resolved #513 and #514)
    async fn ask_decode(&mut self, key: u64, span: &Span, level: LoadLevel) -> Result<bool, ServerError> {
        // each held piece by handle, as its validation found it
        let pieces = match self.partitions.get(&key) {
            Some(MaybeLoaded::Accessible(read)) => read.pieces().iter().map(ValidatedArchive::checked_again).collect(),
            _ => return Ok(false),
        };
        // the loader decodes them, if this engine has one to
        if !self
            .storage
            .decode_resident(self.table_name, key, span, pieces, level.clone(), &self.loader_tx)
            .await?
        {
            return Ok(false);
        }
        // its landing replaces the held copy, which nothing evicts until then, and what waits on it raises it
        self.decoding.insert(key);
        self.load_levels.insert(key, level);
        self.lru.borrow_mut().pop(&(self.table_name, key));
        Ok(true)
    }

    /// Park a write on the decode of a partition held in place in pieces, asking for it unless a read or decode of
    /// the partition is in flight already, which the write waits on instead (O227)
    ///
    /// Says `Absent` where no loader could be asked, and the caller deserializes the pieces itself, as every write
    /// did before O227. A write released by a failed decode carries `skip_disk` for its partition, which its caller
    /// reads to deserialize them itself rather than park again.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition
    /// * `meta` - The metadata for the write to park
    /// * `query` - The write to replay once the decoded copy has replaced the held one
    /// * `may_shed` - Whether this write has parked nothing yet, so it may still be shed
    #[instrument(name = "PersistentTable::park_on_decode", skip_all)]
    async fn park_on_decode(
        &mut self,
        key: u64,
        meta: &QueryMetadata,
        query: SortedQuery<R>,
        may_shed: bool,
    ) -> Parking {
        // a table holding as many parked queries as it may sheds this one before it parks
        if may_shed && self.blocked.len() >= self.max_parked_queries {
            return Parking::Shed;
        }
        // a read or decode of this partition in flight already is waited on, which replays this write as it lands,
        // its answer raised to this write's level (Resolved #514)
        let Err(query) = self.blocked.join(key, meta, query) else {
            self.raise_load(key, QueueLevel::of(meta.latency));
            return Parking::Parked;
        };
        if self.loading.contains(&key) {
            self.blocked.park(key, meta, query);
            self.raise_load(key, QueueLevel::of(meta.latency));
            return Parking::Parked;
        }
        // the held pieces handed to the loader, decoded a step each, at this write's level
        match self.ask_decode(key, &meta.span, LoadLevel::new(meta.latency)).await {
            Ok(true) => {
                // park this write until the decoded copy has replaced the held one
                self.blocked.park(key, meta, query);
                Parking::Parked
            }
            // no loader to decode with, so the caller deserializes them
            Ok(false) => Parking::Absent,
            // the loader could not take the request, so nothing was parked and nothing will land
            Err(error) => read_not_asked(self.table_name, key, &error),
        }
    }

    /// Shed a query that would have parked past this table's bound
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata of the query being shed
    fn shed_parked<P>(
        &self,
        meta: QueryMetadata,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // say which table and which bound, never anything about the partition
        shed(
            meta,
            format!(
                "{} holds {} queries parked on partition reads and this one was not parked behind them",
                self.table_name, self.max_parked_queries
            ),
        )
    }

    /// Shed a write the device has not kept up with
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata of the write being shed
    fn shed_pending<P>(
        &self,
        meta: QueryMetadata,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // say which table and which bound, and count it as a write this shard shed
        // ([item 357](../../../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
        let why = format!(
            "{} holds {} writes waiting to be made durable and this one was not committed behind them",
            self.table_name, self.max_pending_writes
        );
        crate::server::sheds::note(WriteShedCause::PendingWrites, &why);
        shed(meta, why)
    }

    /// Shed a write that would have parked on a partition read past the bound, counted as a write
    /// this shard shed ([item 357](../../../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata of the write being shed
    fn shed_parked_write<P>(
        &self,
        meta: QueryMetadata,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // counted under its cause before it is answered as any parked query is
        crate::server::sheds::note(
            WriteShedCause::Parked,
            &format!(
                "{} holds {} queries parked on partition reads and this write was not parked behind them",
                self.table_name, self.max_parked_queries
            ),
        );
        self.shed_parked(meta)
    }

    /// Record that storage has told us a partition has nothing on disk
    ///
    /// A sorted partition starts out assuming it may have rows in an archive nobody has read
    /// yet, and only a completed read ever cleared that. A read that found no archive at all
    /// cleared nothing, so the partition asked again on every get - and, because a partition
    /// that might have rows on disk can never be answered in place, never took the borrowing
    /// path [F27](../../../docs/src/features/grouped-responses.md) built for it
    /// ([Resolved #80](../../../docs/src/appendix/resolved/never-flushed-partitions.md)).
    ///
    /// This is only sound because **every row that reaches an archive passed through this copy
    /// first**: an archive is built by compacting this shard's own intent log over this
    /// partition's previous archive, and every intent in that log was applied to the partition
    /// in memory when it was accepted. A partition dropped from memory takes this answer with
    /// it, since eviction removes the whole entry and the next write rebuilds it from
    /// [`SortedPartition::new`], which assumes disk again. The same argument starts a partition
    /// whole ([`SortedPartition::whole`]) where its first write finds nothing of it resident and the
    /// archive map rules its key out
    /// ([O210](../../../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive)).
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The partition storage had nothing for
    fn mark_absent_from_disk(&mut self, partition_key: u64) {
        // a partition we are not holding has nowhere to record this
        //
        // an accessible partition is already the copy from disk and never asks in the first
        // place, so a loaded one is the only kind that can be told this
        if let Some(MaybeLoaded::Loaded { partition, .. }) = self.partitions.get_mut(&partition_key)
        {
            // nothing is on disk, so nothing is left for a read to find
            partition.check_disk = false;
        }
    }

    /// Cast and handle a serialized query
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata for this query
    /// * `query` - The query to execute
    // every argument skipped: the query's metadata and its seal were recorded with `Debug` on
    // every query, formatted by the console layer at the default level, and the span this hangs
    // off already names the query ([O75](../../../../../docs/src/appendix/optimizations.md#o75-every-query-formatted-its-metadata-into-a-tracing-span))
    #[instrument(name = "PersistentTable::handle", skip_all)]
    pub async fn handle<P: ShoalProjection<Row = R>>(
        &mut self,
        mut meta: QueryMetadata,
        query: SortedQuery<R>,
        seal: SealReply<P>,
    ) -> Option<(Uuid, Uuid, StageStamps, Answer<Response<P>>)> {
        // tag this record with what kind of query it came from
        //
        // this is the only layer that knows for certain which op ran, and the kinds are kept
        // apart because pooling them makes a percentile report where the boundary between
        // two distributions landed rather than anything about either one
        meta.stamps.set_op(match &query {
            SortedQuery::Insert { .. } => StageOp::Insert,
            // a total reads what a get does, and is profiled with them (F195)
            SortedQuery::Get(_) | SortedQuery::Aggregate(_) => StageOp::Get,
            SortedQuery::Delete { .. } => StageOp::Delete,
            SortedQuery::Update(_) => StageOp::Update,
            SortedQuery::Exists(_) => StageOp::Exists,
            // a conditional write is profiled as the write it guards
            SortedQuery::Conditional(conditional) => match &conditional.write {
                SortedWrite::Insert { .. } => StageOp::Insert,
                SortedWrite::Delete { .. } => StageOp::Delete,
                SortedWrite::Update(_) => StageOp::Update,
            },
        });
        // note how this tables intent log is made durable, since a table acknowledging on a
        // landed write has no fdatasync stage and a report showing one would be fiction
        meta.stamps.set_durability(self.storage.durability());
        // keep the failure this query was released with, if a read it was parked on gave up
        let failed = meta.failed.take();
        // a query names every key it reads or writes beside its identity; one that does not is refused before
        // it reads or logs anything ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
        if let Some(error) = query.names_error() {
            let refused = refuse(meta, ResponseError::new(ErrorCode::InvalidRequest, error.to_string()));
            return apply_failure(open(refused), failed);
        }
        // a write the device has not kept up with is shed before it is committed, rather than
        // growing the pending queue by arrival rate times fsync latency. A write released from a
        // parked read is judged again here, which is sound: it has committed nothing yet
        // ([Resolved #15](../../../../docs/src/appendix/resolved/backlog-bounds.md)); a test may
        // shed a table's writes on this path for a while, as one at its bound is
        // ([item 357](../../../../docs/src/appendix/resolved/preload-sheds-waited-out.md))
        if matches!(
            query,
            SortedQuery::Insert { .. }
                | SortedQuery::Delete { .. }
                | SortedQuery::Update(_)
                | SortedQuery::Conditional(_)
        ) && (self.pending.len() >= self.max_pending_writes
            || crate::server::faults::writes_shed(|| self.table_name.table_id().0))
        {
            return apply_failure(open(self.shed_pending(meta)), failed);
        }
        // execute the correct query type
        let answered = match query {
            // insert a row into this partition
            SortedQuery::Insert { row, .. } => open(self.insert(meta, row).await),
            // get a row from this partition
            //
            // the only query that can answer with rows, and so the only one that can answer
            // with rows it did not have to copy first
            SortedQuery::Get(get) => self.get(meta, &get, seal).await,
            // delete a row from this partition
            SortedQuery::Delete { key, sort_key, names } => open(self.delete(meta, key, sort_key, names).await),
            // update a row in this partition
            SortedQuery::Update(update) => open(self.update(meta, update).await),
            // check if data exists in this partition
            SortedQuery::Exists(exists) => open(self.exists(meta, &exists).await),
            // fold this partition's rows into a total, which answers with why a read it waited on failed
            // itself, since other partitions of it may still be being read
            SortedQuery::Aggregate(total) => open(self.aggregate(meta, &total, failed.clone()).await),
            // write a row only if the row stored under its keys is as expected
            SortedQuery::Conditional(conditional) => {
                open(self.conditional(meta, conditional).await)
            }
        };
        // swap the answer this execution produced for the failure it was released with
        //
        // this is done in one place rather than at every site that builds a response, so the
        // `end` flag and the index stay exactly what this query would have answered with. a
        // query still parked on another partition produces nothing here and carries the
        // failure onward, which is what keeps it to exactly one response per index
        apply_failure(answered, failed)
    }

    /// Judge an insert against what this copy holds of its partition: its resident live rows' key, else the
    /// archive map's memory, else a read; a partition is its first key's
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// Says beside its judgment whether nothing of the partition is resident and the archive map rules it out, so
    /// nothing of it is anywhere and the partition the insert starts is whole
    /// ([O210](../../../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive)).
    ///
    /// # Arguments
    ///
    /// * `row` - The row inserted
    /// * `id` - Its partition's identity
    /// * `skip_disk` - Whether a read of the partition was tried already and found nothing
    fn judge_insert_named(&self, row: &R, id: u64, skip_disk: bool) -> (order::NamedJudged, bool) {
        order::with_names(|name, held| {
            // the inserted key's name, and the key a resident partition's live rows are
            row.key_name(id, name);
            let (resident, live, whole) = match self.partitions.get(&id) {
                Some(partition) => {
                    let live = partition.live_key_name(held).is_some();
                    // an archive is the whole partition, and a loaded one is unless it is new rows over an
                    // archive not yet read
                    let whole = match partition {
                        MaybeLoaded::Loaded { partition, .. } => !partition.check_disk,
                        MaybeLoaded::Accessible(_) => true,
                    };
                    (true, live, whole)
                }
                None => (false, false, false),
            };
            // the archive map asked only where nothing resident answers
            let may_hold = !live && !whole && !skip_disk && self.storage.may_hold_archived(id);
            // a partition nothing resident holds that the map rules out unasked for a read is nowhere at all; one
            // a read was tried for is not judged so, since the read may have failed (Resolved #80)
            let absent = !resident && !skip_disk && !may_hold;
            let judged = order::judge_named_insert(name, live.then_some(held.as_slice()), whole, may_hold, skip_disk);
            (judged, absent)
        })
    }

    /// Whether a partition a write starts is whole: nothing of it is anywhere, so every row a merge later archives
    /// of it passes through the copy first, rather than new rows over an archive not yet read
    /// ([O210](../../../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive))
    ///
    /// # Arguments
    ///
    /// * `absent` - Whether the write's judgment found nothing of it resident and the archive map ruled it out
    fn starts_whole(&self, absent: bool) -> bool {
        // a test may have this table start every partition over the disk, as every one started before O210
        absent && !crate::server::faults::sorted_partitions_start_over_disk(self.table_name.table_id().0)
    }

    /// Start a partition for a write's first row, whole or as new rows over an archive not yet read
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `whole` - Whether nothing of it is anywhere, as [`Self::starts_whole`] judged
    fn start_partition(key: u64, whole: bool) -> SortedPartition<R> {
        if whole {
            // nothing on disk to read under it
            SortedPartition::whole(key)
        } else {
            // an archive of its key may hold rows this copy lacks until it is read
            SortedPartition::new(key)
        }
    }

    /// Insert some data into a partition in this shards table
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this insert query
    /// * `row` - The row to insert
    #[instrument(name = "PersistentTable::insert", skip_all)]
    async fn insert<P>(
        &mut self,
        mut meta: QueryMetadata,
        row: R,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // get our partition key
        let key = row.get_partition_key();
        // a partition is its first key's: an insert of another key's row is refused by name before anything is
        // logged, read first where the partition may hold that key's rows on disk
        // ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
        let skip_disk = meta.skip_disk == Some(key);
        let (judged, absent) = self.judge_insert_named(&row, key, skip_disk);
        match judged {
            order::NamedJudged::Collision => {
                order::note_key_collision(self.table_name, key);
                return refused_write(meta, ConditionRefusal::KeyCollision);
            }
            order::NamedJudged::Put => (),
            // a test holding new rows over an archive not yet read lets its table's inserts in without the read
            order::NamedJudged::NeedsLoad if crate::server::faults::sorted_inserts_blind(self.table_name.table_id().0) => (),
            order::NamedJudged::NeedsLoad => {
                // the row is cloned only here: a read that finds nothing hands the query back
                let blocked = SortedQuery::Insert { key, row: row.clone() };
                match self.block_on_load(key, &meta, blocked, true).await {
                    Parking::Parked => return None,
                    Parking::Shed => return self.shed_parked_write(meta),
                    Parking::Failed(error) => return refuse(meta, error),
                    // nothing is stored under this key, so the key is new here
                    Parking::Absent => (),
                }
            }
        }
        // a partition held in place in pieces is decoded by the loader, a step each, before this row joins it, where it
        // was deserialized whole below, on the loop; a write a failed decode released deserializes it below
        // ([O227](../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
        if !skip_disk && self.held_in_pieces(key) {
            let blocked = SortedQuery::Insert { key, row: row.clone() };
            match self.park_on_decode(key, &meta, blocked, true).await {
                // the write replays over the decoded copy
                Parking::Parked => return None,
                // too many queries are parked on this table to park another
                Parking::Shed => return self.shed_parked_write(meta),
                // the decode could not be asked for, so this write answers with why
                Parking::Failed(error) => return refuse(meta, error),
                // no loader to decode with, so the pieces are deserialized below, as before
                Parking::Absent => (),
            }
        }
        // a partition this row starts is whole where nothing of it is anywhere, judged before its slot is held
        // ([O210](../../../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive))
        let whole = self.starts_whole(absent);
        // wrap our row in an insert intent
        let intent = SortedIntents::Insert(row);
        // find the partition this row joins, once, and hold it across the commit
        let slot = self.partitions.entry(key);
        // a partition resident only as its archive has to become rows before this row can join
        // it, and that happens before the commit so a copy that cannot be read commits nothing
        let archived = match &slot {
            Entry::Occupied(occupied) => match occupied.get() {
                MaybeLoaded::Accessible(read) => {
                    match deserialize_resident(read) {
                        Ok(partition) => Some(partition),
                        Err(error) => return unreadable(meta, self.table_name, key, &error),
                    }
                }
                MaybeLoaded::Loaded { .. } => None,
            },
            Entry::Vacant(_) => None,
        };
        // persist this new row to storage, or refuse it having changed nothing
        let pos = match self.storage.commit(&intent).await {
            Ok(pos) => pos,
            Err(error) => return storage_write(meta, self.table_name, key, &error),
        };
        // record that this writes synchronous work is finished
        //
        // a write returns nothing to the shard, so it stamps this itself rather than having
        // `handle_query` do it. Everything `commit` blocked on - the write behind
        // backpressure in particular - lands in this stage rather than in a durability one.
        meta.stamps.mark_exec_done();
        // extract our row from our intent
        let row = match intent {
            SortedIntents::Insert(row) => row,
            // SAFETY we just wrapped this in an insert intent before
            _ => unsafe { std::hint::unreachable_unchecked() },
        };
        // insert this row into its partition, starting one if this is the partitions first row
        let (size_diff, action) = match (slot, archived) {
            // the archives rows, read above, become the partition this row joins
            (Entry::Occupied(mut occupied), Some(mut partition)) => {
                // since this partition was accessible it was the full partition from disk, so
                // we don't need to check disk again - the flag an archive carries is whatever
                // the compactor happened to write and says nothing about this copy
                partition.check_disk = false;
                // insert this new row into our loaded partition
                let inserted = partition.insert(row);
                // replace our accessible partition with the loaded one
                occupied.insert(MaybeLoaded::Loaded {
                    partition: Box::new(partition),
                    generation: self.generation,
                });
                inserted
            }
            // a partition already holding its rows takes this one as it is
            (Entry::Occupied(mut occupied), None) => match occupied.get_mut() {
                MaybeLoaded::Loaded {
                    partition,
                    generation,
                } => {
                    // this partitions newest data is now in the log we are writing to, so
                    // it can't be evicted until that log has been compacted
                    *generation = self.generation;
                    partition.insert(row)
                }
                // an accessible partition always has its archive read above
                MaybeLoaded::Accessible(_) => {
                    unreachable!("an accessible partition was read before its commit")
                }
            },
            // a partition we have never seen starts with this row
            (Entry::Vacant(vacant), _) => {
                // start an empty partition, whole where nothing of it is on disk, and insert this row into it
                let mut partition = Self::start_partition(key, whole);
                let inserted = partition.insert(row);
                vacant.insert(MaybeLoaded::Loaded {
                    partition: Box::new(partition),
                    generation: self.generation,
                });
                inserted
            }
        };
        // add this action to our pending queue
        self.pending.add(meta, pos, action);
        // do a saturating add on our memory usage
        let new_size = self.memory_usage.borrow().saturating_add_signed(size_diff);
        // adjust our total shards memory usage
        *self.memory_usage.borrow_mut() = new_size;
        // remove this partition from our lru cache as its no longer evictable
        self.lru.borrow_mut().pop(&(self.table_name, key));
        // An insert never returns anything immediately
        None
    }

    /// Get some rows from some partitions
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this insert query
    /// * `get` - The get parameters to use
    #[instrument(name = "PersistentTable::get", skip_all)]
    async fn get<P: ShoalProjection<Row = R>>(
        &mut self,
        meta: QueryMetadata,
        get: &SortedGet<R>,
        seal: SealReply<P>,
    ) -> Option<(Uuid, Uuid, StageStamps, Answer<Response<P>>)> {
        // a get this shard can answer out of the rows it is already holding is serialized where
        // they lie, rather than copied into a response and serialized from that
        if self.can_answer_in_place(&meta, get) {
            return Some(self.get_sealed::<P>(meta, get, seal));
        }
        // the key this get parks under, which every replay of it carries
        let key = ParkKey::of(&meta);
        // a get that parked on an earlier execution is never shed, since part of it is held
        //
        // this is read before `resume`, which takes the parked state out
        let fresh = !self.pending_data.is_parked(&key);
        // whether this execution has parked this get on any partition yet
        let mut parked_any = false;
        // pick this get up where its last execution left off, or start it fresh
        //
        // a get blocked on a partition is replayed once that partition has been read, so the
        // rows it already found have to outlive the execution that found them
        let mut pending = match self
            .pending_data
            .resume::<P, R::FilterSet>(&key, &get.partition_keys, get.limit)
        {
            Ok(pending) => pending,
            // another get parked under this key, and it is left to finish
            Err(error) => return open(refuse(meta, error)),
        };
        // the archived forms of this gets keys, built the first time a partition of it is
        // being read in place - a get every one of whose partitions is resident builds none
        let mut seek = None;
        // the get's filter held for lookup once for every row it reads, if it may read more than one
        // (O207): the lookup its first execution built, kept while it was parked, so a replay of one
        // partition never builds it again (O233)
        let set = pending.take_set().unwrap_or_else(|| {
            filter_set_for::<R>(get.filters.as_deref(), reads_past_one(&get.partition_keys, &get.sort_select))
        });
        // check each of the partition keys this execution was handed
        for partition_key in &get.partition_keys {
            // find where this partitions rows belong in the answer
            let Some(rank) = pending.rank(*partition_key) else {
                // we have already read this partition, so it has nothing left to give
                continue;
            };
            // once the partitions named before this one hold every row this get asked for,
            // nothing this one holds can reach the answer, so it is not worth reading at all
            if pending.filled_before(rank) {
                pending.fill(rank, Vec::new());
                continue;
            }
            // work out whether we hold this partition and whether it might have rows on disk
            let (resident, check_disk) = match self.partitions.get(partition_key) {
                // a loaded partition may still have rows in an archive we have not read yet
                Some(MaybeLoaded::Loaded { partition, .. }) => (true, partition.check_disk),
                // an accessible partition is already the copy from disk, unless writes are parked on its decode,
                // which this get parks behind so it reads what they write (O227)
                Some(MaybeLoaded::Accessible(_)) => (true, self.decoding.contains(partition_key)),
                // a partition we have never seen may still be on disk
                None => (false, true),
            };
            // read this partition from disk if it might hold rows we do not have
            if check_disk {
                // build a query for just this blocked partition
                let blocked_get = SortedQuery::Get(get.to_blocked(*partition_key));
                // park this get if this partition has to be read from disk first
                //
                // a partition being read fills its own slot when this get is replayed for it, and
                // a get is only shed while no part of it is parked
                let may_shed = fresh && !parked_any;
                match self
                    .block_on_load(*partition_key, &meta, blocked_get, may_shed)
                    .await
                {
                    // leave this slot empty for the replay to fill
                    Parking::Parked => {
                        parked_any = true;
                        continue;
                    }
                    // nothing of this get is parked, so what it found so far is dropped
                    Parking::Shed => return open(self.shed_parked(meta)),
                    // this partition could not be read, which this get answers with once
                    // nothing of it is parked
                    Parking::Failed(error) => {
                        pending.fail(rank, error);
                        continue;
                    }
                    Parking::Absent => (),
                }
            }
            // get the rows this get asked for from this partition
            //
            // these rows are this partitions alone, so the limit stops each partition after
            // its own first `limit` rows rather than stopping the get at the first partition
            // that happens to fill it
            let mut rows = RowSink::default();
            // a partition we have never seen and that is not on disk has no rows to give
            if resident {
                // SAFETY: we looked this partition up above and have not touched the map since
                if let Some(partition) = self.partitions.get(partition_key) {
                    partition.get_by(get, &set, &mut seek, &mut rows);
                }
            }
            // this get has to outlive the scan that found these rows, so they are taken as owned
            // rows here rather than pointed at
            pending.fill(rank, rows.into_owned());
        }
        // hold this get until every partition it named has been read
        if pending.is_pending() {
            // remember what we have found so far, and the lookup it was held to, for the replay to carry
            // on from (O233)
            pending.keep_set(set);
            self.pending_data.park(key, pending);
            // we have blocked partitions so return None
            return None;
        }
        // a partition this get named could not be read, so it answers with why
        if let Some(error) = pending.take_failure() {
            return open(refuse(meta, error));
        }
        // fold our slots into the rows this get answers with, keeping which partition each
        // run came from so the gather never has to ask a row where it belongs
        let data = pending.finish();
        // add this data to our response
        let action = if data.is_empty() {
            // this query did not find data
            ResponseAction::Get(None)
        } else {
            // this query found data
            ResponseAction::Get(Some(data))
        };
        // cast this action to a response
        let response = Response {
            id: meta.id,
            index: meta.index,
            data: action,
            end: meta.end,
        };
        Some((meta.client, meta.id, meta.stamps, Answer::Open(response)))
    }

    /// Whether this get can be answered out of the rows this shard is already holding
    ///
    /// Four things stop it, and each of them for the same reason: the rows would have to outlive
    /// the scan that found them.
    ///
    /// * a **share of a split get** travels to the shard collecting it, to be merged there;
    /// * a **parked get** is picked back up on a later execution, carrying what it already found;
    /// * a get naming a partition that **is not resident** is about to park on reading it;
    /// * so is one naming a resident partition that **may still have rows on disk**.
    ///
    /// The last two are read out of the map with the same expression the scan below uses, so the
    /// decision and the scan cannot come to different conclusions about the same partition.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata of the get being executed
    /// * `get` - The get being executed
    fn can_answer_in_place(&self, meta: &QueryMetadata, get: &SortedGet<R>) -> bool {
        // a share of a split get is owed to another shard rather than to a client
        if meta.gather.is_some() {
            return false;
        }
        // a get that has already parked holds rows from an execution that has ended
        if self.pending_data.is_parked(&ParkKey::of(&meta)) {
            return false;
        }
        // and none of the partitions it names may still have rows we have not read
        get.partition_keys
            .iter()
            .all(|key| !self.partition_needs_disk(key))
    }

    /// Whether a partition this get named might still have rows on disk
    ///
    /// The one place either path decides this, so that
    /// [`Self::can_answer_in_place`] and the scan it guards cannot disagree about a partition.
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The partition to judge
    fn partition_needs_disk(&self, partition_key: &u64) -> bool {
        match self.partitions.get(partition_key) {
            // a loaded partition may still have rows in an archive we have not read yet
            Some(MaybeLoaded::Loaded { partition, .. }) => partition.check_disk,
            // an accessible partition is already the copy from disk, though one whose decode writes are parked on
            // is answered only behind them (O227)
            Some(MaybeLoaded::Accessible(_)) => self.decoding.contains(partition_key),
            // a partition we have never seen may still be on disk
            None => true,
        }
    }

    /// Answer a get out of the rows this shard is already holding
    ///
    /// The rows never become owned values: they are pointed at where the partitions hold them,
    /// and the reply is serialized from those pointers while the scan's borrow is still alive.
    /// That is [O2](../../../docs/src/appendix/optimizations.md)'s resident half — a row a get
    /// returns is copied once, into the buffer that goes to the client, rather than once into a
    /// response and again into that buffer.
    ///
    /// A partition that is still an archive is the exception, and the half of that entry this
    /// does not close: what it holds is `Archived<R>`, and there is no `R` to point at, so those
    /// rows are built as they always were. A get mixing the two answers with the rows it can
    /// borrow and the rows it had to build, side by side.
    ///
    /// Only [`Self::can_answer_in_place`] may send a get here, and it is the reason nothing in
    /// this function can park, block or take `&mut self`.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata of the get being answered
    /// * `get` - The get to answer
    /// * `seal` - How to serialize the reply into the response kind this table answers in
    fn get_sealed<'a, P: ShoalProjection<Row = R>>(
        &'a self,
        mut meta: QueryMetadata,
        get: &'a SortedGet<R>,
        seal: SealReply<P>,
    ) -> (Uuid, Uuid, StageStamps, Answer<Response<P>>) {
        // the archived forms of this gets keys, built the first time one is needed
        let mut seek = None;
        // the get's filter held for lookup once for every row it reads, if it may read more than one
        // (O207)
        let set = filter_set_for::<R>(get.filters.as_deref(), reads_past_one(&get.partition_keys, &get.sort_select));
        // point at the rows each named partition holds, in the order they were named
        let mut sink = RowSink::default();
        for partition_key in &get.partition_keys {
            // once we hold every row this get asked for, nothing later can reach the answer
            if get.limit_reached(sink.len()) {
                break;
            }
            // a partition that needs a disk read cannot be here - can_answer_in_place checked
            if let Some(partition) = self.partitions.get(partition_key) {
                partition.get_by(get, &set, &mut seek, &mut sink);
            }
            // close this partitions run, whether or not it gave anything
            sink.close_group(*partition_key);
        }
        // build the answer out of what we found, still where we found it
        let mut rows = sink.rows();
        if let Some(limit) = get.limit {
            rows.truncate(limit);
        }
        let action = if rows.is_empty() {
            ResponseAction::Get(None)
        } else {
            ResponseAction::Get(Some(rows))
        };
        // this get's synchronous work ends here, before the serialize rather than after it
        meta.stamps.mark_exec_done();
        // serialize the reply while the rows are still where this scan found them
        let sealed = seal(Response {
            id: meta.id,
            index: meta.index,
            data: action,
            end: meta.end,
        });
        // record what serializing this response cost, the same stage `Shard::reply` stamps
        meta.stamps.mark_replied();
        // a reply that cannot be serialized is answered as a failure rather than dropped
        let answer = match sealed {
            Ok(bytes) => Answer::Sealed(bytes),
            Err(error) => Answer::Open(Response {
                id: meta.id,
                index: meta.index,
                data: ResponseAction::Error(ResponseError::new(
                    ErrorCode::Internal,
                    format!("a response could not be serialized: {error}"),
                )),
                end: meta.end,
            }),
        };
        (meta.client, meta.id, meta.stamps, answer)
    }

    /// Check if data exists in some partitions
    ///
    /// The rows are checked by `MaybeLoaded::exists`, which covers both of the ways a
    /// partition can be held, so this only has to decide which partitions to read. An
    /// exists naming sort keys asks about those rows alone; one naming none asks whether
    /// its partitions hold any row at all.
    ///
    /// A partition that might still have rows on disk is read before it is answered
    /// about, even when this exists names sort keys. A named row missing from the copy in
    /// memory says nothing about the copy in an archive.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this exists query
    /// * `exists_query` - The exists parameters to use
    #[instrument(name = "PersistentTable::exists", skip_all)]
    async fn exists<P>(
        &mut self,
        meta: QueryMetadata,
        exists_query: &SortedExists<R>,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // pick up the partitions this exists is still waiting on, or start it fresh
        // an exists that parked on an earlier execution is never shed, since part of it is held
        let fresh = !self.pending_exists.contains_key(&ParkKey::of(&meta));
        let (mut blocked, kept) = match self.pending_exists.remove(&ParkKey::of(&meta)) {
            // carry on with the partitions this exists has yet to read, and the lookup it built
            Some(parked) => (parked.blocked, Some(parked.set)),
            // this query has never been executed before so instance sane defaults
            None => (Vec::default(), None),
        };
        // the archived forms of this exists keys, built the first time a partition of it is
        // being read in place - an exists whose partitions are all resident builds none
        let mut seek = None;
        // the exists's filter held for lookup once for every row it reads, if it may read more than one
        // (O207): the lookup its first execution built, kept while it was parked, so a replay of one
        // partition never builds it again (O233)
        let set = kept.unwrap_or_else(|| {
            filter_set_for::<R>(
                exists_query.filters.as_deref(),
                reads_past_one(&exists_query.partition_keys, &exists_query.sort_select),
            )
        });
        // check each of the partition keys this execution was handed
        for partition_key in &exists_query.partition_keys {
            // work out whether we hold this partition and whether it might have rows on disk
            let (resident, check_disk) = match self.partitions.get(partition_key) {
                // a loaded partition may still have rows in an archive we have not read yet
                Some(MaybeLoaded::Loaded { partition, .. }) => (true, partition.check_disk),
                // an accessible partition is already the copy from disk, unless writes are parked on its decode,
                // which this exists parks behind so it answers about what they write (O227)
                Some(MaybeLoaded::Accessible(_)) => (true, self.decoding.contains(partition_key)),
                // a partition we have never seen may still be on disk
                None => (false, true),
            };
            // read this partition from disk if it might hold rows we do not have
            if check_disk {
                // build a query for just this blocked partition
                let blocked_exists = SortedQuery::Exists(exists_query.to_blocked(*partition_key));
                // park this exists if this partition has to be read from disk first
                //
                // a partition being read is answered about when this exists is replayed for it
                // and it is only shed while no part of it is parked
                let may_shed = fresh && blocked.is_empty();
                match self
                    .block_on_load(*partition_key, &meta, blocked_exists, may_shed)
                    .await
                {
                    // remember that we are still waiting on this partition
                    Parking::Parked => {
                        blocked.push(*partition_key);
                        continue;
                    }
                    // nothing of this exists is parked, so it is answered as shed
                    Parking::Shed => return self.shed_parked(meta),
                    // the read could not be asked for, so this query answers with why
                    Parking::Failed(error) => return refuse(meta, error),
                    Parking::Absent => (),
                }
            }
            // this partition has been read so it is no longer one we are waiting on
            blocked.retain(|key| key != partition_key);
            // a partition we have never seen and that is not on disk has no rows to check
            if resident {
                // SAFETY: we looked this partition up above and have not touched the map since
                if let Some(partition) = self.partitions.get(partition_key) {
                    // check whether this partition holds any of the rows we were asked about
                    if partition.exists_by(exists_query, &set, &mut seek) {
                        // this partition holds a row this exists named
                        let response = Response {
                            id: meta.id,
                            index: meta.index,
                            data: ResponseAction::Exists(true),
                            end: meta.end,
                        };
                        return Some((meta.client, meta.id, meta.stamps, response));
                    }
                }
            }
        }
        // hold this exists until every partition it named has been read
        if !blocked.is_empty() {
            // remember what we are still waiting on, and the lookup it was held to, for the replay to
            // carry on from (O233)
            self.pending_exists
                .insert(ParkKey::of(&meta), ParkedExists { blocked, set });
            return None;
        }
        // none of the partitions we read held any of the rows this exists named
        let response = Response {
            id: meta.id,
            index: meta.index,
            data: ResponseAction::Exists(false),
            end: meta.end,
        };
        Some((meta.client, meta.id, meta.stamps, response))
    }

    /// Fold the rows a get would answer with into a total, and answer with that alone
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    ///
    /// A partition that might still have rows on disk is read before it is folded, as a get's is.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this query
    /// * `total` - The get whose rows are folded, and what is asked of them
    /// * `failed` - Why the read this query was parked on gave up, if it did
    #[instrument(name = "PersistentTable::aggregate", skip_all)]
    async fn aggregate<P>(
        &mut self,
        meta: QueryMetadata,
        total: &SortedAggregate<R>,
        failed: Option<ResponseError>,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // pick this total up where its last execution left it, or start it fresh
        let key = ParkKey::of(&meta);
        let parked = self.pending_totals.remove(&key);
        // one that parked on an earlier execution is never shed, since part of it is held
        let fresh = parked.is_none();
        let mut pending = match parked {
            Some(pending) => pending,
            None => match PendingTotal::start::<R>(&total.terms) {
                Ok(pending) => pending,
                Err(error) => return refuse(meta, error),
            },
        };
        // a partition that could not be read fails the total, once the rest of it has been read
        if let Some(error) = failed {
            pending.fail(error);
        }
        let get = &total.get;
        // the archived forms of its keys, built the first time a partition of it is read in place
        let mut seek = None;
        // its filter held for lookup once for every row it reads, if it may read more than one (O207)
        let set = filter_set_for::<R>(get.filters.as_deref(), reads_past_one(&get.partition_keys, &get.sort_select));
        // fold each of the partitions this execution was handed
        for partition_key in &get.partition_keys {
            pending.arrived(*partition_key);
            // work out whether we hold this partition and whether it might have rows on disk
            let (resident, check_disk) = match self.partitions.get(partition_key) {
                // a loaded partition may still have rows in an archive we have not read yet
                Some(MaybeLoaded::Loaded { partition, .. }) => (true, partition.check_disk),
                // an accessible partition is already the copy from disk
                Some(MaybeLoaded::Accessible(_)) => (true, false),
                // a partition we have never seen may still be on disk
                None => (false, true),
            };
            // read this partition from disk if it might hold rows we do not have
            if check_disk {
                // the total of just this partition, which is what is replayed once it is read
                let blocked = SortedQuery::Aggregate(Box::new(SortedAggregate {
                    get: get.to_blocked(*partition_key),
                    terms: total.terms.clone(),
                }));
                // it is only shed while no part of it is parked
                let may_shed = fresh && !pending.is_waiting();
                match self.block_on_load(*partition_key, &meta, blocked, may_shed).await {
                    // its replay folds it
                    Parking::Parked => {
                        pending.wait_for(*partition_key);
                        continue;
                    }
                    // nothing of this total is parked, so what it came to so far is dropped
                    Parking::Shed => return self.shed_parked(meta),
                    // the read could not be asked for, so this total answers with why
                    Parking::Failed(error) => {
                        pending.fail(error);
                        continue;
                    }
                    Parking::Absent => (),
                }
            }
            // a partition we have never seen and that is not on disk has no rows to fold
            if resident {
                if let Some(partition) = self.partitions.get(partition_key) {
                    pending.fold(|total| partition.fold_by(get, &set, &mut seek, total));
                }
            }
        }
        // hold this total until every partition it named has been read
        if pending.is_waiting() {
            self.pending_totals.insert(key, pending);
            return None;
        }
        pending.answer(meta)
    }

    /// Delete a row from this table
    ///
    /// Deletes only succeed if the row exists. If the partition is loaded but
    /// has `check_disk` set to true and the row isn't found, the partition will
    /// be loaded from disk first. If the row doesn't exist after loading, returns false.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this delete query
    /// * `key` - The key to the partition to delete data from
    /// * `sort` - The sort key to delete
    /// * `names` - What its key is named by beside its identity
    ///   ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    #[instrument(name = "PersistentTable::delete", skip_all)]
    async fn delete<P>(
        &mut self,
        mut meta: QueryMetadata,
        key: u64,
        sort: R::Sort,
        names: KeyEncodings,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // a partition is its first key's: a delete of another key's is refused by name, nothing logged, and one
        // of a partition not resident is judged when it replays over the read (item 453)
        if let Some(partition) = self.partitions.get(&key) {
            if !partition.is_named(&names) {
                order::note_key_collision(self.table_name, key);
                return refused_write(meta, ConditionRefusal::KeyCollision);
            }
        }
        // a partition held in place in pieces is decoded by the loader, a step each, before this delete replays over
        // it, where it was deserialized whole below, on the loop (O227)
        if meta.skip_disk != Some(key) && self.held_in_pieces(key) {
            let blocked = SortedQuery::Delete {
                key,
                sort_key: sort.clone(),
                names: names.clone(),
            };
            match self.park_on_decode(key, &meta, blocked, true).await {
                // the write replays over the decoded copy
                Parking::Parked => return None,
                // too many queries are parked on this table to park another
                Parking::Shed => return self.shed_parked_write(meta),
                // the decode could not be asked for, so this write answers with why
                Parking::Failed(error) => return refuse(meta, error),
                // no loader to decode with, so the pieces are deserialized below, as before
                Parking::Absent => (),
            }
        }
        // get the partition we want to delete from
        match self.partitions.get_mut(&key) {
            Some(maybe_loaded) => {
                // check if this partition is fully loaded in memory or not
                match maybe_loaded {
                    // the partition is at least partially deserialized and loaded into memory
                    MaybeLoaded::Loaded {
                        partition,
                        generation,
                    } => {
                        // try to remove the target row
                        if let Some((size_diff, removed)) = partition.remove(&sort) {
                            // we were able to delete this row so build the delete intent
                            let intent = SortedIntents::<R>::delete(key, sort);
                            // commit it to the intent to the intent log
                            let pos = match self.storage.commit(&intent).await {
                                Ok(pos) => pos,
                                Err(error) => {
                                    // nothing of this delete was committed, so its row goes back
                                    let sort = match intent {
                                        SortedIntents::Delete { sort_key, .. } => sort_key,
                                        // SAFETY we just wrapped this in a delete intent before
                                        _ => unsafe { std::hint::unreachable_unchecked() },
                                    };
                                    partition.restore(sort, removed, size_diff);
                                    return storage_write(meta, self.table_name, key, &error);
                                }
                            };
                            // record that this writes synchronous work is finished
                            //
                            // a write returns nothing to the shard, so it stamps this itself rather than having
                            // `handle_query` do it. Everything `commit` blocked on - the write behind
                            // backpressure in particular - lands in this stage rather than in a durability one.
                            meta.stamps.mark_exec_done();
                            // we were able to delete data
                            let action = ResponseAction::Delete(true);
                            // add this to the pending query until its commit is flushed
                            self.pending.add(meta, pos, action);
                            // subtract this deleted rows memory usage from our total usage
                            let new_size = self.memory_usage.borrow().saturating_sub(size_diff);
                            // update the current memory usage
                            *self.memory_usage.borrow_mut() = new_size;
                            // the tombstone we just wrote is the only thing shadowing this
                            // rows archived copy, so this partition can't be evicted until
                            // the log holding our delete intent has been compacted
                            *generation = self.generation;
                            // remove from LRU cache since partition was just modified
                            self.lru.borrow_mut().pop(&(self.table_name, key));
                            // we can't acknowledge this delete until its intent is flushed
                            return None;
                        } else if partition.check_disk {
                            // we couldn't find the row to delete but it may be on on disk
                            let blocked_delete = SortedQuery::Delete {
                                key,
                                sort_key: sort,
                                names,
                            };
                            // park this delete if this partition has to be read from disk
                            // first, so it can be retried once we hold the archived copy
                            match self.block_on_load(key, &meta, blocked_delete, true).await {
                                // theres nothing to respond with yet
                                Parking::Parked => return None,
                                // too many queries are parked on this table to park another
                                Parking::Shed => return self.shed_parked_write(meta),
                                // the read could not be asked for, so this query answers with why
                                Parking::Failed(error) => return refuse(meta, error),
                                Parking::Absent => (),
                            }
                        }
                        // Tthis row doesn't exist and so can't be deleted
                        let response = Response {
                            id: meta.id,
                            index: meta.index,
                            data: ResponseAction::Delete(false),
                            end: meta.end,
                        };
                        Some((meta.client, meta.id, meta.stamps, response))
                    }
                    // this partition is loaded from disk but not deserialized
                    MaybeLoaded::Accessible(read) => {
                        // every record of this partition's data, joined (F133)
                        // deserialize our partition so we can modify it
                        let mut partition = match deserialize_resident(read) {
                            Ok(partition) => partition,
                            Err(error) => return unreadable(meta, self.table_name, key, &error),
                        };
                        // since this partition is accessible it must have been the full partition from disk
                        // so we don't need to check disk again
                        partition.check_disk = false;
                        // try to remove the target row
                        if let Some((size_diff, _)) = partition.remove(&sort) {
                            // we were able to delete this row so build the delete intent
                            let intent = SortedIntents::<R>::delete(key, sort);
                            // commit it to the intent to the intent log, or refuse it with the
                            // accessible copy untouched, since only our deserialized one changed
                            let pos = match self.storage.commit(&intent).await {
                                Ok(pos) => pos,
                                Err(error) => {
                                    return storage_write(meta, self.table_name, key, &error)
                                }
                            };
                            // record that this writes synchronous work is finished
                            //
                            // a write returns nothing to the shard, so it stamps this itself rather than having
                            // `handle_query` do it. Everything `commit` blocked on - the write behind
                            // backpressure in particular - lands in this stage rather than in a durability one.
                            meta.stamps.mark_exec_done();
                            // we were able to delete data
                            let action = ResponseAction::Delete(true);
                            // add this to the pending query until its commit is flushed
                            self.pending.add(meta, pos, action);
                            // subtract this deleted rows memory usage from our total usage
                            let new_size = self.memory_usage.borrow().saturating_sub(size_diff);
                            // update the current memory usage
                            *self.memory_usage.borrow_mut() = new_size;
                            // remove from LRU cache since partition was just modified
                            self.lru.borrow_mut().pop(&(self.table_name, key));
                            // convert to Loaded state since we've deserialized it
                            *maybe_loaded = MaybeLoaded::Loaded {
                                partition: Box::new(partition),
                                generation: self.generation,
                            };
                            // we can't acknowledge this delete until its intent is flushed
                            None
                        } else {
                            // row wasn't found but we deserialized this partition so keep it
                            *maybe_loaded = MaybeLoaded::Loaded {
                                partition: Box::new(partition),
                                generation: self.generation,
                            };
                            // build the failed delete response
                            let response = Response {
                                id: meta.id,
                                index: meta.index,
                                data: ResponseAction::Delete(false),
                                end: meta.end,
                            };
                            Some((meta.client, meta.id, meta.stamps, response))
                        }
                    }
                }
            }
            None => {
                // we don't have this partition loaded so try to load it
                let blocked_delete = SortedQuery::Delete {
                    key,
                    sort_key: sort,
                    names,
                };
                // this partition exists and is being loaded
                match self.block_on_load(key, &meta, blocked_delete, true).await {
                    Parking::Parked => None,
                    // too many queries are parked on this table to park another
                    Parking::Shed => self.shed_parked_write(meta),
                    // the read could not be asked for, so this query answers with why
                    Parking::Failed(error) => refuse(meta, error),
                    Parking::Absent => {
                        // build the failed delete response
                        let response = Response {
                            id: meta.id,
                            index: meta.index,
                            data: ResponseAction::Delete(false),
                            end: meta.end,
                        };
                        Some((meta.client, meta.id, meta.stamps, response))
                    }
                }
            }
        }
    }

    /// Apply a write only if the row stored under its keys is as its writer expects
    ///
    /// The condition is judged against the row at the write's sort key and nothing else in
    /// its partition. A partition that does not hold the row and may have it on disk is read
    /// first, the same way a delete finds its row. A refused write answers at once with why and
    /// commits nothing; a write whose condition holds is handed to the plain insert, delete or
    /// update, which commits it as the plain intent, so the intent log records what was decided
    /// rather than the question ([F68](../../../../docs/src/features/conditional-writes.md)).
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this conditional query
    /// * `conditional` - The write and the condition it is applied under
    #[instrument(name = "PersistentTable::conditional", skip_all)]
    async fn conditional<P>(
        &mut self,
        meta: QueryMetadata,
        conditional: SortedConditional<R>,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // get the keys of the row this write is to
        let key = conditional.partition_key();
        let sort = conditional.write.sort_key();
        // a partition is its first key's, judged before the condition against what is resident; one read from
        // disk below is judged again by the write it guards (item 453)
        let collides = match (&conditional.write, self.partitions.get(&key)) {
            (SortedWrite::Insert { row, .. }, _) => {
                self.judge_insert_named(row, key, meta.skip_disk == Some(key)).0 == order::NamedJudged::Collision
            }
            (SortedWrite::Delete { names, .. }, Some(partition)) => !partition.is_named(names),
            (SortedWrite::Update(update), Some(partition)) => !partition.is_named(&update.names),
            (_, None) => false,
        };
        if collides {
            order::note_key_collision(self.table_name, key);
            return refused_write(meta, ConditionRefusal::KeyCollision);
        }
        // a partition held in place in pieces is decoded by the loader, a step each, before this write is judged
        // against it, where it was deserialized whole below, on the loop (O227)
        if meta.skip_disk != Some(key) && self.held_in_pieces(key) {
            let blocked = SortedQuery::Conditional(conditional.clone());
            match self.park_on_decode(key, &meta, blocked, true).await {
                // the write replays over the decoded copy
                Parking::Parked => return None,
                // too many queries are parked on this table to park another
                Parking::Shed => return self.shed_parked_write(meta),
                // the decode could not be asked for, so this write answers with why
                Parking::Failed(error) => return refuse(meta, error),
                // no loader to decode with, so the pieces are deserialized below, as before
                Parking::Absent => (),
            }
        }
        // judge the condition against the row as we hold it, if we can tell without a read
        let judged = match self.partitions.get(&key) {
            // a partition holding rows can tell unless it lacks the row and may have it on disk
            Some(MaybeLoaded::Loaded { partition, .. }) => {
                partition.judge(&sort, &conditional.condition)
            }
            // a partition resident as its archive holds every row it has
            Some(MaybeLoaded::Accessible(read)) => {
                match deserialize_resident(read) {
                    Ok(partition) => Some(partition.judge_whole(&sort, &conditional.condition)),
                    Err(error) => return unreadable(meta, self.table_name, key, &error),
                }
            }
            // a partition we do not hold may be on disk
            None => None,
        };
        // read the partition from disk first if the row may be there
        let judged = match judged {
            Some(judged) => judged,
            None => {
                // build the query to replay once this partition has been loaded
                let blocked = SortedQuery::Conditional(conditional.clone());
                // block this query if this partition has data on disk to load
                match self.block_on_load(key, &meta, blocked, true).await {
                    // wait for this partition to be loaded and this query replayed
                    Parking::Parked => return None,
                    // too many queries are parked on this table to park another
                    Parking::Shed => return self.shed_parked_write(meta),
                    // the read could not be asked for, so this query answers with why
                    Parking::Failed(error) => return refuse(meta, error),
                    // nothing on disk holds the row, so it is not stored anywhere
                    Parking::Absent => conditional.condition.judge(None),
                }
            }
        };
        // a write whose condition did not hold answers why and changes nothing
        if let Err(reason) = judged {
            // build the refusal this write answers with
            let response = Response {
                id: meta.id,
                index: meta.index,
                data: ResponseAction::Refused(reason),
                end: meta.end,
            };
            return Some((meta.client, meta.id, meta.stamps, response));
        }
        // the condition held, so commit the write it guarded as the plain write it is
        match conditional.write {
            SortedWrite::Insert { row, .. } => self.insert(meta, row).await,
            SortedWrite::Delete {
                partition_key,
                sort_key,
                names,
            } => self.delete(meta, partition_key, sort_key, names).await,
            SortedWrite::Update(update) => self.update(meta, update).await,
        }
    }

    /// Update a row in this table
    ///
    /// Updates only succeed if the row exists. If the partition is loaded but
    /// has `check_disk` set to true and the row isn't found, the partition will
    /// be loaded from disk first. If the row doesn't exist after loading, returns false.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this update query
    /// * `update` - The update to apply to a row in this table
    #[instrument(name = "PersistentTable::update", skip_all)]
    async fn update<P>(
        &mut self,
        mut meta: QueryMetadata,
        mut update: SortedUpdate<R>,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // a partition is its first key's: an update of another key's row is refused by name, nothing logged, and
        // one of a partition not resident is judged when it replays over the read (item 453)
        if let Some(partition) = self.partitions.get(&update.partition_key) {
            if !partition.is_named(&update.names) {
                order::note_key_collision(self.table_name, update.partition_key);
                return refused_write(meta, ConditionRefusal::KeyCollision);
            }
        }
        // a partition held in place in pieces is decoded by the loader, a step each, before this update replays over
        // it, where it was deserialized whole below, on the loop (O227)
        if meta.skip_disk != Some(update.partition_key) && self.held_in_pieces(update.partition_key) {
            let blocked = SortedQuery::Update(update.clone());
            match self.park_on_decode(update.partition_key, &meta, blocked, true).await {
                // the write replays over the decoded copy
                Parking::Parked => return None,
                // too many queries are parked on this table to park another
                Parking::Shed => return self.shed_parked_write(meta),
                // the decode could not be asked for, so this write answers with why
                Parking::Failed(error) => return refuse(meta, error),
                // no loader to decode with, so the pieces are deserialized below, as before
                Parking::Absent => (),
            }
        }
        // get the partition we want to update
        match self.partitions.get_mut(&update.partition_key) {
            Some(maybe_loaded) => {
                // check if this partition is fully loaded in memory or not
                match maybe_loaded {
                    // the partition is at least partialy deserialzied and loaded into memory
                    MaybeLoaded::Loaded {
                        partition,
                        generation,
                    } => {
                        // find the target row if its loaded, leaving it as it is until its
                        // update has been committed
                        if let Some(row) = partition.live_row_mut(&update.sort_key) {
                            // we were able to find this row so get its partitions key
                            let key = update.partition_key;
                            // an update that would grow its row past the node's row bound is refused
                            // by name before it is logged, the row it measured left as it was (item 378)
                            match crate::server::tables::partitions::row_grows_past(row, &mut update.update, self.row_bound) {
                                Ok(false) => (),
                                Ok(true) => return refused_write(meta, ConditionRefusal::RowTooLarge),
                                // a row whose archive cannot be measured could not be logged either
                                Err(error) => {
                                    return storage_write(meta, self.table_name, key, &ServerError::from(error))
                                }
                            }
                            // wrap our update in an update intent
                            let intent = SortedIntents::<R>::update(update);
                            // commit this intent to storage, or refuse it with the row untouched
                            let pos = match self.storage.commit(&intent).await {
                                Ok(pos) => pos,
                                Err(error) => {
                                    return storage_write(meta, self.table_name, key, &error)
                                }
                            };
                            // take our update back out of its intent, as the update it applies
                            let update = match intent {
                                SortedIntents::Update(update) => update.into_query(),
                                // SAFETY we just wrapped this in an update intent before
                                _ => unsafe { std::hint::unreachable_unchecked() },
                            };
                            // apply the committed update to its row
                            let diff = SortedPartition::update_row(row, &update);
                            // and add the change in its size to its partition
                            partition.resize(diff);
                            // record that this writes synchronous work is finished
                            //
                            // a write returns nothing to the shard, so it stamps this itself rather than having
                            // `handle_query` do it. Everything `commit` blocked on - the write behind
                            // backpressure in particular - lands in this stage rather than in a durability one.
                            meta.stamps.mark_exec_done();
                            // we were able to update data
                            let action = ResponseAction::Update(true);
                            // add this to our pending queries until its commit is flushed
                            self.pending.add(meta, pos, action);
                            // this partitions newest data is only in the log we are writing
                            // to, so it can't be evicted until that log has been compacted
                            *generation = self.generation;
                            // remove this partition from our lru cache as its no longer evictable
                            self.lru.borrow_mut().pop(&(self.table_name, key));
                            // do a saturating add on our memory usage
                            let new_size = self.memory_usage.borrow().saturating_add_signed(diff);
                            // adjust our total shards memory usage
                            *self.memory_usage.borrow_mut() = new_size;
                            return None;
                        } else if partition.check_disk {
                            // we don't have this partition loaded so try to load it from disk
                            let partition_key = update.partition_key;
                            // park this update if this partition has to be read from disk first
                            match self
                                .block_on_load(
                                    partition_key,
                                    &meta,
                                    SortedQuery::Update(update),
                                    true,
                                )
                                .await
                            {
                                // wait for this partition to get loaded
                                Parking::Parked => return None,
                                // too many queries are parked on this table to park another
                                Parking::Shed => return self.shed_parked_write(meta),
                                // the read could not be asked for, so this query answers with why
                                Parking::Failed(error) => return refuse(meta, error),
                                Parking::Absent => (),
                            }
                        }
                        // this partition doesn't exist in disk or in memory
                        let response = Response {
                            id: meta.id,
                            index: meta.index,
                            data: ResponseAction::Update(false),
                            end: meta.end,
                        };
                        Some((meta.client, meta.id, meta.stamps, response))
                    }
                    // this partition is loaded from disk but not deserialized
                    MaybeLoaded::Accessible(read) => {
                        // every record of this partition's data, joined (F133)
                        // deserialize our partition so we can update it
                        let mut partition = match deserialize_resident(read) {
                            Ok(partition) => partition,
                            Err(error) => {
                                return unreadable(
                                    meta,
                                    self.table_name,
                                    update.partition_key,
                                    &error,
                                )
                            }
                        };
                        // since this partition is accessible it must have been the full partition
                        // from disk so we don't need to check disk again
                        partition.check_disk = false;
                        // an update that would grow its row past the node's row bound is refused by
                        // name before it is logged, the archive left as it lies (item 378)
                        match partition.grows_past(&mut update, self.row_bound) {
                            Ok(false) => (),
                            Ok(true) => return refused_write(meta, ConditionRefusal::RowTooLarge),
                            Err(error) => {
                                let key = update.partition_key;
                                return storage_write(meta, self.table_name, key, &ServerError::from(error));
                            }
                        }
                        // try to update this partitions data
                        if let Some(diff) = partition.update(&update) {
                            // we were able to update this partition so get its key
                            let key = update.partition_key;
                            // wrap our update in an update intent
                            let intent = SortedIntents::<R>::update(update);
                            // commit this intent to storage, or refuse it with the accessible
                            // copy untouched, since only our deserialized one changed
                            let pos = match self.storage.commit(&intent).await {
                                Ok(pos) => pos,
                                Err(error) => {
                                    return storage_write(meta, self.table_name, key, &error)
                                }
                            };
                            // record that this writes synchronous work is finished
                            //
                            // a write returns nothing to the shard, so it stamps this itself rather than having
                            // `handle_query` do it. Everything `commit` blocked on - the write behind
                            // backpressure in particular - lands in this stage rather than in a durability one.
                            meta.stamps.mark_exec_done();
                            // we were able to update data
                            let action = ResponseAction::Update(true);
                            // add this to our pending queries until its commit is flushed
                            self.pending.add(meta, pos, action);
                            // remove this partition from our lru cache as its no longer evictable
                            self.lru.borrow_mut().pop(&(self.table_name, key));
                            // do a saturating add on our memory usage
                            let new_size = self.memory_usage.borrow().saturating_add_signed(diff);
                            // adjust our total shards memory usage
                            *self.memory_usage.borrow_mut() = new_size;
                            // convert to Loaded state since we've deserialized it
                            *maybe_loaded = MaybeLoaded::Loaded {
                                partition: Box::new(partition),
                                generation: self.generation,
                            };
                            None
                        } else {
                            // this row wasn't found but we deserialized this row so keep it
                            // to avoid future deserialization costs
                            *maybe_loaded = MaybeLoaded::Loaded {
                                partition: Box::new(partition),
                                generation: self.generation,
                            };
                            // build the failed update response
                            let response = Response {
                                id: meta.id,
                                index: meta.index,
                                data: ResponseAction::Update(false),
                                end: meta.end,
                            };
                            Some((meta.client, meta.id, meta.stamps, response))
                        }
                    }
                }
            }
            None => {
                // we don't have this partition loaded so try to load it
                let partition_key = update.partition_key;
                // this partition exists and is being loaded
                match self
                    .block_on_load(partition_key, &meta, SortedQuery::Update(update), true)
                    .await
                {
                    Parking::Parked => None,
                    // too many queries are parked on this table to park another
                    Parking::Shed => self.shed_parked_write(meta),
                    // the read could not be asked for, so this query answers with why
                    Parking::Failed(error) => refuse(meta, error),
                    Parking::Absent => {
                        // Partition doesn't exist - update fails
                        let response = Response {
                            id: meta.id,
                            index: meta.index,
                            data: ResponseAction::Update(false),
                            end: meta.end,
                        };
                        // wait for this partition to get loaded
                        Some((meta.client, meta.id, meta.stamps, response))
                    }
                }
            }
        }
    }

    /// The intent a write proposes through its tablet group, serialized once
    ///
    /// A read has no intent and proposes nothing.
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    /// * `form` - Which form of its intent it is proposed as: an update carries the largest row it may leave
    ///   once its cluster has activated the wire that reads it
    ///   ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md)), and a write names its key once
    ///   its cluster reads that ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// # Errors
    ///
    /// Fails if the intent cannot be archived, which fails this write and nothing else.
    pub fn build_intent(
        &self,
        query: &SortedQuery<R>,
        form: crate::server::tables::IntentForm,
    ) -> Result<Option<(u64, Vec<u8>)>, ServerError> {
        use crate::server::tables::IntentForm;
        // a write names its key beside its identity, or is refused by name before it is proposed (item 453)
        if let Some(error) = query.names_error() {
            return Err(ServerError::Shoal(crate::server::errors::ShoalError::OrderEntry(error)));
        }
        let (key, intent) = match (form, query) {
            // a read proposes nothing
            (_, SortedQuery::Get(_) | SortedQuery::Exists(_) | SortedQuery::Aggregate(_)) => return Ok(None),
            // a write names its key once every member reads a named intent (item 453)
            (IntentForm::Named(bound), query) => {
                let named = match query {
                    SortedQuery::Insert { row, .. } => NamedSortedIntent::Insert(row.clone()),
                    SortedQuery::Delete { key, sort_key, names } => NamedSortedIntent::Delete {
                        partition_key: *key,
                        sort_key: sort_key.clone(),
                        names: names.clone(),
                    },
                    SortedQuery::Update(update) => NamedSortedIntent::Update { update: update.clone(), bound },
                    SortedQuery::Conditional(conditional) => NamedSortedIntent::Conditional {
                        conditional: conditional.clone(),
                        bound,
                    },
                    SortedQuery::Get(_) | SortedQuery::Exists(_) | SortedQuery::Aggregate(_) => return Ok(None),
                };
                (query_key(query), SortedIntents::Named { named })
            }
            (form, SortedQuery::Insert { row, .. }) => {
                let _ = form;
                (row.get_partition_key(), SortedIntents::Insert(row.clone()))
            }
            (_, SortedQuery::Delete { key, sort_key, .. }) => {
                (*key, SortedIntents::<R>::delete(*key, sort_key.clone()))
            }
            // an update carries the bound every copy holds it to, once the cluster reads one (item 378)
            (form, SortedQuery::Update(update)) => (
                update.partition_key,
                match form.bound() {
                    Some(bound) => SortedIntents::Bounded {
                        bounded: BoundedSortedUpdate {
                            update: SortedUpdateIntent::of(update.clone()),
                            bound,
                        },
                    },
                    None => SortedIntents::<R>::update(update.clone()),
                },
            ),
            // a conditional write carries its condition to every replica, which judges it at
            // apply in committed order, and an update under one its bound too
            (form, SortedQuery::Conditional(conditional)) => (
                conditional.partition_key(),
                match (form.bound(), &conditional.write) {
                    (Some(bound), SortedWrite::Update(_)) => SortedIntents::BoundedConditional {
                        bounded: BoundedSortedConditional {
                            conditional: SortedConditionalIntent::of(conditional.clone()),
                            bound,
                        },
                    },
                    _ => SortedIntents::Conditional(SortedConditionalIntent::of(conditional.clone())),
                },
            ),
        };
        // archive it once, for every replica's log and state machine
        let payload = RkyvSupport::serialize(&intent)?;
        Ok(Some((key, payload.to_vec())))
    }

    /// Apply a committed command to this table, deriving its result from the state it finds
    ///
    /// The replicated twin of `insert`, `delete` and `update`: the same mutation of the same
    /// partition, the same `bool` computed the same way, with nothing committed to storage,
    /// since the shard's WAL already holds the command and the group already committed it
    /// ([F40](../../../docs/src/features/replication.md)). A partition a delete or an update
    /// needs from disk is asked for through [`Self::request_load`] by the caller, which applies
    /// again with `skip_disk` set once the read lands or turns out to have nothing.
    ///
    /// # Arguments
    ///
    /// * `command` - The command
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether to answer without reading, because a read was already tried
    pub fn apply(&mut self, command: &Command, generation: u64, skip_disk: bool) -> ApplyStep {
        // the generation the partition is stamped with is the WAL's
        self.generation = generation;
        self.storage.observe_generation(generation);
        // an archive is accessed at its alignment, which a command's payload does not promise
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(command.payload.len());
        aligned.extend_from_slice(&command.payload);
        // validated: the bytes crossed a process boundary
        let intent = match SortedIntents::<R>::access(&aligned) {
            Ok(intent) => intent,
            Err(error) => {
                return ApplyStep::Refused(format!(
                    "the command's payload is not a sorted intent: {error}"
                ))
            }
        };
        // a plain intent names no key and is applied unjudged, as a build before item 453 applies it; a named
        // intent is judged by the name it carries on every copy alike
        // decode what this command asks for and apply it
        match intent {
            ArchivedSortedIntents::Insert(archived) => match decode::<R>(archived, "row") {
                // add this row to its partition
                Ok(row) => self.apply_insert(row, false, generation, skip_disk),
                Err(refused) => refused,
            },
            ArchivedSortedIntents::Delete { partition_key, sort_key } => match decode::<R::Sort>(sort_key, "sort key") {
                // delete the row, reading its partition first if it may be on disk
                Ok(sort) => self.apply_delete(partition_key.to_native(), sort, None, generation, skip_disk),
                Err(refused) => refused,
            },
            ArchivedSortedIntents::Update(archived) => match decode::<SortedUpdateIntent<R>>(archived, "update") {
                // update the row, reading its partition first if it may be on disk
                Ok(update) => self.apply_update(update.into_query(), None, false, generation, skip_disk),
                Err(refused) => refused,
            },
            ArchivedSortedIntents::Conditional(archived) => {
                match decode::<SortedConditionalIntent<R>>(archived, "conditional write") {
                    // judge it and apply the write it guarded, held to no row bound
                    Ok(conditional) => {
                        self.apply_conditional(conditional.into_query(), None, false, generation, skip_disk)
                    }
                    Err(refused) => refused,
                }
            }
            ArchivedSortedIntents::Bounded { bounded } => {
                // decode the update this command carries, and the bound it carries beside it
                let bound = bounded.bound.to_native();
                match decode::<SortedUpdateIntent<R>>(&bounded.update, "update") {
                    // update the row unless it would grow past the bound it carries (item 378)
                    Ok(update) => self.apply_update(update.into_query(), Some(bound), false, generation, skip_disk),
                    Err(refused) => refused,
                }
            }
            ArchivedSortedIntents::BoundedConditional { bounded } => {
                // decode the write and the condition it is applied under, and the bound beside them
                let bound = bounded.bound.to_native();
                match decode::<SortedConditionalIntent<R>>(&bounded.conditional, "conditional write") {
                    // judge it and apply the write it guarded, an update held to the bound it carries (item 378)
                    Ok(conditional) => {
                        self.apply_conditional(conditional.into_query(), Some(bound), false, generation, skip_disk)
                    }
                    Err(refused) => refused,
                }
            }
            // a named write is judged by the name it carries (item 453)
            ArchivedSortedIntents::Named { named } => match decode::<NamedSortedIntent<R>>(&**named, "named write") {
                Ok(NamedSortedIntent::Insert(row)) => self.apply_insert(row, true, generation, skip_disk),
                Ok(NamedSortedIntent::Delete { partition_key, sort_key, names }) => {
                    self.apply_delete(partition_key, sort_key, Some(&names), generation, skip_disk)
                }
                Ok(NamedSortedIntent::Update { update, bound }) => {
                    self.apply_update(update, Some(bound), true, generation, skip_disk)
                }
                Ok(NamedSortedIntent::Conditional { conditional, bound }) => {
                    self.apply_conditional(conditional, Some(bound), true, generation, skip_disk)
                }
                Err(refused) => refused,
            },
        }
    }

    /// Whether a named write of another key's resident partition is refused; one not resident is judged once a
    /// read makes it so, which the write's own path asks for where its row may be on disk
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's identity
    /// * `names` - What the write names its key by
    fn refuse_resident_unnamed(&self, key: u64, names: &KeyEncodings) -> Option<ApplyStep> {
        match self.partitions.get(&key) {
            // another key's live rows hold it
            Some(partition) if !partition.is_named(names) => {
                order::note_key_collision(self.table_name, key);
                Some(refused_by(ConditionRefusal::KeyCollision))
            }
            _ => None,
        }
    }

    /// Whether a named write of another key's partition is refused, judged against what this copy holds, or
    /// the read it needs first ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's identity
    /// * `names` - What the write names its key by
    /// * `skip_disk` - Whether a read of its partition was tried already
    fn refuse_unnamed(&self, key: u64, names: &KeyEncodings, skip_disk: bool) -> Option<ApplyStep> {
        match self.partitions.get(&key) {
            // another key's live rows hold it
            Some(partition) if !partition.is_named(names) => {
                order::note_key_collision(self.table_name, key);
                Some(refused_by(ConditionRefusal::KeyCollision))
            }
            // its live rows are this key's, or it holds none that a read could not add to
            Some(_) => None,
            // the partition may be on disk, which only a read can say
            None if !skip_disk => Some(ApplyStep::NeedsLoad(key)),
            None => None,
        }
    }

    /// Judge a committed conditional write against the state every earlier command left, and apply
    /// the write it guarded if its condition holds ([F68](../../../../docs/src/features/conditional-writes.md))
    ///
    /// # Arguments
    ///
    /// * `conditional` - The conditional write
    /// * `bound` - The largest row its update may leave, if it is held to one
    ///   ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    /// * `named` - Whether its key is held to its name, as a named intent's is
    ///   ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether a read of its partition was tried already
    fn apply_conditional(
        &mut self,
        conditional: SortedConditional<R>,
        bound: Option<u64>,
        named: bool,
        generation: u64,
        skip_disk: bool,
    ) -> ApplyStep {
        // get the keys of the row this write is to
        let key = conditional.partition_key();
        let sort = conditional.write.sort_key();
        // a named write of another key's partition is refused by name before its condition, whatever another
        // key's row would say to it (item 453)
        if named {
            let refused = match &conditional.write {
                SortedWrite::Insert { row, .. } => match self.judge_insert_named(row, key, skip_disk).0 {
                    order::NamedJudged::Collision => {
                        order::note_key_collision(self.table_name, key);
                        Some(refused_by(ConditionRefusal::KeyCollision))
                    }
                    order::NamedJudged::NeedsLoad => Some(ApplyStep::NeedsLoad(key)),
                    order::NamedJudged::Put => None,
                },
                SortedWrite::Delete { names, .. } => self.refuse_unnamed(key, names, skip_disk),
                SortedWrite::Update(update) => self.refuse_unnamed(key, &update.names, skip_disk),
            };
            if let Some(refused) = refused {
                return refused;
            }
        }
        // a partition held in place in pieces has the loader decode it, a step each, before the condition is judged against it, where it was
        // deserialized whole below, on the loop; a resumed apply deserializes it below (O227)
        if !skip_disk && self.held_in_pieces(key) {
            return ApplyStep::NeedsLoad(key);
        }
        // judge the condition against the state every earlier command left
        let judged = match self.partitions.get(&key) {
            // a partition holding rows judges the row where it lies, unless it does not
            // hold the row and may have it on disk
            Some(MaybeLoaded::Loaded { partition, .. }) => {
                match partition.judge(&sort, &conditional.condition) {
                    Some(judged) => judged,
                    None if !skip_disk => return ApplyStep::NeedsLoad(key),
                    // a read was tried and found nothing, so no row is stored here
                    None => conditional.condition.judge(None),
                }
            }
            // a partition resident as its archive holds every row it has
            Some(MaybeLoaded::Accessible(read)) => {
                match deserialize_resident(read) {
                    Ok(partition) => partition.judge_whole(&sort, &conditional.condition),
                    Err(error) => {
                        return ApplyStep::Refused(format!(
                            "the resident archive does not decode: {error}"
                        ))
                    }
                }
            }
            // the row may be on disk, which only a read can say
            None if !skip_disk => return ApplyStep::NeedsLoad(key),
            // a read was tried and found nothing, so no row is stored here
            None => conditional.condition.judge(None),
        };
        // a write whose condition did not hold is refused and changes nothing
        if let Err(reason) = judged {
            return ApplyStep::Done(CommandResult {
                kind: ResultKind::Refused(reason),
                ok: false,
            });
        }
        // the condition held, so apply the write it guarded as the plain write it is, judged as it was
        match conditional.write {
            SortedWrite::Insert { row, .. } => self.apply_insert(row, named, generation, skip_disk),
            SortedWrite::Delete {
                partition_key,
                sort_key,
                names,
            } => {
                let names = named.then_some(&names);
                self.apply_delete(partition_key, sort_key, names, generation, skip_disk)
            }
            SortedWrite::Update(update) => self.apply_update(update, bound, named, generation, skip_disk),
        }
    }

    /// Apply a committed insert, adding its row to its partition
    ///
    /// # Arguments
    ///
    /// * `row` - The row to insert
    /// * `named` - Whether it is judged against another key's partition, as a named insert is, reading the
    ///   partition first where it may hold that key's rows on disk
    ///   ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether a read of its partition was tried already
    fn apply_insert(&mut self, row: R, named: bool, generation: u64, skip_disk: bool) -> ApplyStep {
        let key = row.get_partition_key();
        // a named insert into another key's partition is refused alike on every copy, and its judgment says
        // whether nothing of the partition is anywhere; an unnamed one, below wire 26, asks nothing of the map
        let mut absent = false;
        if named {
            let (judged, ruled_out) = self.judge_insert_named(&row, key, skip_disk);
            match judged {
                order::NamedJudged::Collision => {
                    order::note_key_collision(self.table_name, key);
                    return refused_by(ConditionRefusal::KeyCollision);
                }
                order::NamedJudged::NeedsLoad => return ApplyStep::NeedsLoad(key),
                order::NamedJudged::Put => (),
            }
            absent = ruled_out;
        }
        // a partition held in place in pieces has the loader decode it, a step each, before this row joins it, where it was
        // deserialized whole below, on the loop; a resumed apply deserializes it below (O227)
        if !skip_disk && self.held_in_pieces(key) {
            return ApplyStep::NeedsLoad(key);
        }
        // a partition this row starts is whole where nothing of it is anywhere
        // ([O210](../../../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive))
        let whole = self.starts_whole(absent);
        let entry = self
            .partitions
            .entry(key)
            .or_insert_with(|| MaybeLoaded::Loaded {
                partition: Box::new(Self::start_partition(key, whole)),
                generation,
            });
        let (size_diff, _) = match entry {
            MaybeLoaded::Loaded {
                partition,
                generation: stamped,
            } => {
                *stamped = generation;
                partition.insert(row)
            }
            MaybeLoaded::Accessible(read) => {
                let mut partition = match deserialize_resident(read) {
                    Ok(partition) => partition,
                    Err(error) => {
                        return ApplyStep::Refused(format!(
                            "the resident archive does not decode: {error}"
                        ))
                    }
                };
                partition.check_disk = false;
                let (_, action) = partition.insert(row);
                // the archive's bytes were charged; the deserialized partition's size
                // is what an eviction releases, so the counter moves by the difference
                // between the two rather than by the row alone (item 196)
                let before = entry.size();
                *entry = MaybeLoaded::Loaded {
                    partition: Box::new(partition),
                    generation,
                };
                (entry.size().cast_signed() - before.cast_signed(), action)
            }
        };
        adjust_memory_usage(&self.memory_usage, size_diff);
        self.lru.borrow_mut().pop(&(self.table_name, key));
        ApplyStep::Done(CommandResult {
            kind: ResultKind::Insert,
            ok: true,
        })
    }

    /// Apply a committed delete of the row at a sort key
    ///
    /// # Arguments
    ///
    /// * `key` - The key of the partition to delete from
    /// * `sort` - The sort key of the row to delete
    /// * `names` - What its key is named by, where it is held to it, as a named delete is
    ///   ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether to answer without reading, because a read was already tried
    fn apply_delete(
        &mut self,
        key: u64,
        sort: R::Sort,
        names: Option<&KeyEncodings>,
        generation: u64,
        skip_disk: bool,
    ) -> ApplyStep {
        // a named delete of another key's partition is refused alike on every copy, its frame kept out of every
        // archive: a compactor would fold it by its identity over the other key's row
        if let Some(refused) = names.and_then(|names| self.refuse_resident_unnamed(key, names)) {
            return refused;
        }
        // a partition held in place in pieces has the loader decode it, a step each, before this delete replays over it, where it was
        // deserialized whole below, on the loop; a resumed apply deserializes it below (O227)
        if !skip_disk && self.held_in_pieces(key) {
            return ApplyStep::NeedsLoad(key);
        }
        let deleted = match self.partitions.get_mut(&key) {
            Some(MaybeLoaded::Loaded {
                partition,
                generation: stamped,
            }) => match partition.remove(&sort) {
                Some((size, _)) => {
                    adjust_memory_usage(&self.memory_usage, -(size.cast_signed()));
                    *stamped = generation;
                    true
                }
                None if partition.check_disk && !skip_disk => return ApplyStep::NeedsLoad(key),
                None => false,
            },
            Some(entry @ MaybeLoaded::Accessible(_)) => {
                let MaybeLoaded::Accessible(read) = &*entry else {
                    unreachable!()
                };
                let mut partition = match deserialize_resident(read) {
                    Ok(partition) => partition,
                    Err(error) => {
                        return ApplyStep::Refused(format!(
                            "the resident archive does not decode: {error}"
                        ))
                    }
                };
                partition.check_disk = false;
                let removed = partition.remove(&sort);
                let before = entry.size();
                *entry = MaybeLoaded::Loaded {
                    partition: Box::new(partition),
                    generation,
                };
                adjust_memory_usage(
                    &self.memory_usage,
                    entry.size().cast_signed() - before.cast_signed(),
                );
                removed.is_some()
            }
            None if !skip_disk => return ApplyStep::NeedsLoad(key),
            None => false,
        };
        if deleted {
            self.lru.borrow_mut().pop(&(self.table_name, key));
        }
        ApplyStep::Done(CommandResult {
            kind: ResultKind::Delete,
            ok: deleted,
        })
    }

    /// Apply a committed update to the row at a sort key
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply
    /// * `bound` - The largest row it may leave, if it is held to one: an update that would grow its row
    ///   past it is refused by name, the same on every copy
    ///   ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    /// * `named` - Whether its key is held to its name, as a named update's is
    ///   ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether to answer without reading, because a read was already tried
    fn apply_update(
        &mut self,
        mut update: SortedUpdate<R>,
        bound: Option<u64>,
        named: bool,
        generation: u64,
        skip_disk: bool,
    ) -> ApplyStep {
        let key = update.partition_key;
        // a named update of another key's partition is refused alike on every copy
        if named {
            if let Some(refused) = self.refuse_resident_unnamed(key, &update.names) {
                return refused;
            }
        }
        // a partition held in place in pieces has the loader decode it, a step each, before this update replays over it, where it was
        // deserialized whole below, on the loop; a resumed apply deserializes it below (O227)
        if !skip_disk && self.held_in_pieces(key) {
            return ApplyStep::NeedsLoad(key);
        }
        let updated = match self.partitions.get_mut(&key) {
            Some(MaybeLoaded::Loaded {
                partition,
                generation: stamped,
            }) => match grows(partition, &mut update, bound) {
                // an update that would grow its row past its bound changes nothing (item 378)
                Ok(true) => return refused_by(ConditionRefusal::RowTooLarge),
                Err(error) => return ApplyStep::Refused(format!("the row cannot be measured: {error}")),
                Ok(false) => match partition.update(&update) {
                Some(diff) => {
                    adjust_memory_usage(&self.memory_usage, diff);
                    *stamped = generation;
                    true
                }
                None if partition.check_disk && !skip_disk => return ApplyStep::NeedsLoad(key),
                None => false,
                },
            },
            Some(entry @ MaybeLoaded::Accessible(_)) => {
                let MaybeLoaded::Accessible(read) = &*entry else {
                    unreachable!()
                };
                let mut partition = match deserialize_resident(read) {
                    Ok(partition) => partition,
                    Err(error) => {
                        return ApplyStep::Refused(format!(
                            "the resident archive does not decode: {error}"
                        ))
                    }
                };
                partition.check_disk = false;
                // an update that would grow its row past its bound changes nothing, the archive left as
                // it lies (item 378)
                match grows(&mut partition, &mut update, bound) {
                    Ok(true) => return refused_by(ConditionRefusal::RowTooLarge),
                    Err(error) => return ApplyStep::Refused(format!("the row cannot be measured: {error}")),
                    Ok(false) => (),
                }
                let updated = partition.update(&update).is_some();
                let before = entry.size();
                *entry = MaybeLoaded::Loaded {
                    partition: Box::new(partition),
                    generation,
                };
                adjust_memory_usage(
                    &self.memory_usage,
                    entry.size().cast_signed() - before.cast_signed(),
                );
                updated
            }
            None if !skip_disk => return ApplyStep::NeedsLoad(key),
            None => false,
        };
        if updated {
            self.lru.borrow_mut().pop(&(self.table_name, key));
        }
        ApplyStep::Done(CommandResult {
            kind: ResultKind::Update,
            ok: updated,
        })
    }

    /// Ask for a partition a replicated apply needs, saying whether a read is coming
    ///
    /// Returns true if the partition is on disk and a read was requested, or is already in
    /// flight; false if storage has nothing for it, in which case the partition is marked so
    /// nothing asks again.
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The partition
    /// * `span` - The span the read hangs off
    pub async fn request_load(
        &mut self,
        partition_key: u64,
        span: &Span,
    ) -> Result<bool, ServerError> {
        // a read already asked for, by an apply or by a query, is one to wait on, its answer raised to System, where the
        // apply waits ([Resolved #513](../../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
        if self.loading.contains(&partition_key) || self.blocked.contains_key(&partition_key) {
            self.raise_load(partition_key, QueueLevel::System);
            return Ok(true);
        }
        // a partition held in place in pieces has the loader decode the pieces it holds, a step each, with nothing
        // read ([O227](../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
        if self.held_in_pieces(partition_key) && self.ask_decode(partition_key, span, LoadLevel::apply()).await? {
            self.loading.insert(partition_key);
            return Ok(true);
        }
        // every apply writes, so its read has its pieces decoded by the loader, a step each, as a merge's are
        // (O201, O227)
        let level = LoadLevel::apply();
        let will_load = self
            .storage
            // an apply's, run at Standard and answered at System (F174, Resolved #513)
            .load_partition(self.table_name, partition_key, span, true, level.clone(), &self.loader_tx)
            .await?;
        if will_load {
            self.loading.insert(partition_key);
            self.load_levels.insert(partition_key, level);
        } else {
            self.mark_absent_from_disk(partition_key);
        }
        Ok(will_load)
    }

    /// Hash the applied state, for a fixture comparing replicas at a common boundary
    ///
    /// Every live row hashed as its partition key and its archived bytes, and the hashes
    /// summed, so the digest is of the set of rows and not of their order or of which shard
    /// holds them: a table dealt over two executors and the same rows on one digest the same,
    /// which is what an import is judged by
    /// ([F49](../../../../docs/src/features/backup-and-recovery.md)). Tombstones and
    /// archives alike are folded in as rows, so a resident copy and one still in its archive
    /// hash the same. A partition that is not resident is read from its archive, so a replica
    /// holding nothing in memory hashes the same state as one that applied every write itself
    /// ([F43](../../../../docs/src/features/node-recovery.md)). A partition a write started
    /// before its archive was read holds only its new rows, so the archived rows it does not
    /// shadow are counted with it, as a read merges them
    /// ([item 241](../../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)).
    /// Returns how many rows there are and the hash.
    ///
    /// # Errors
    ///
    /// Fails if an archived partition cannot be read.
    pub async fn digest(&self) -> Result<(u64, u64), ServerError> {
        // every key, resident or archived, in one order on every replica
        let mut keys: Vec<u64> = self.partitions.keys().copied().collect();
        keys.extend(self.storage.archived_keys().await?);
        keys.sort_unstable();
        keys.dedup();
        let mut rows = 0u64;
        let mut acc = 0u64;
        for key in keys {
            // a resident partition as it is, an archived one read back whole
            let owned;
            let partition: &SortedPartition<R> = match self.partitions.get(&key) {
                Some(MaybeLoaded::Loaded { partition, .. }) => {
                    // an overlay's archived rows are its too, each one it holds no row or
                    // tombstone of; the digest is a sum, so their order is not in it
                    if partition.check_disk && self.storage.may_hold_archived(key) {
                        if let Some(read) = self.storage.load_partition_direct(key).await? {
                            let archived = <SortedPartition<R> as RkyvSupport>::access(&read)?;
                            if let Ok(disk) = SortedPartition::<R>::deserialize(archived) {
                                for (sort, row) in &disk.rows {
                                    if !partition.rows.contains_key(sort) {
                                        Self::digest_row(key, row, &mut rows, &mut acc)?;
                                    }
                                }
                            }
                        }
                    }
                    partition
                }
                Some(MaybeLoaded::Accessible(read)) => {
                    owned = deserialize_resident(read).ok();
                    match &owned {
                        Some(partition) => partition,
                        None => continue,
                    }
                }
                // not resident: the archive's copy is the state
                None => {
                    let Some(read) = self.storage.load_partition_direct(key).await? else {
                        continue;
                    };
                    let archived = <SortedPartition<R> as RkyvSupport>::access(&read)?;
                    owned = SortedPartition::<R>::deserialize(archived).ok();
                    match &owned {
                        Some(partition) => partition,
                        None => continue,
                    }
                }
            };
            for row in partition.rows.values() {
                Self::digest_row(key, row, &mut rows, &mut acc)?;
            }
        }
        Ok((rows, acc))
    }

    /// Count one row into a digest and add its hash, or nothing if it is a tombstone
    ///
    /// # Arguments
    ///
    /// * `key` - The row's partition key
    /// * `row` - The row
    /// * `rows` - How many live rows the digest has counted
    /// * `acc` - The digest's sum of its rows' hashes
    ///
    /// # Errors
    ///
    /// Fails if the row cannot be serialized.
    fn digest_row(key: u64, row: &MaybeRow<R>, rows: &mut u64, acc: &mut u64) -> Result<(), ServerError> {
        // a tombstone is no row
        if let MaybeRow::Row(row) = row {
            *rows += 1;
            let bytes = RkyvSupport::serialize(row)?;
            // the row's own hash, summed: the order and the shard are not in it
            let mut fold = Vec::with_capacity(8 + bytes.len());
            fold.extend_from_slice(&key.to_le_bytes());
            fold.extend_from_slice(&bytes);
            *acc = acc.wrapping_add(gxhash::gxhash64(&fold, 0));
        }
        Ok(())
    }

    /// Take a canonical cut of some tablets: hash what is resident, collect what is archived
    ///
    /// The loop's half of a scrub ([F44](../../../../docs/src/features/repair.md)): every
    /// resident partition of the tablets is hashed here, as its key, its live row count and
    /// every live row re-serialized in sort-key order, and every archived partition that is not
    /// resident is collected with a handle to read it by. A resident copy shadows the archived
    /// one, since it is the newer. A partition a write started before its archive was read holds
    /// only its new rows, so unless its storage rules an archived copy out it is serialized as an
    /// overlay and its archived records collected beside it, to be merged off the loop as a read
    /// merges them ([item 241](../../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)).
    /// Unlike [`Self::digest`] this reads nothing from disk on the loop and never sees archive
    /// bytes as such, so two replicas with the same rows agree however their archives lie and
    /// whichever of their partitions are resident.
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    ///
    /// # Errors
    ///
    /// Fails if an overlay cannot be serialized, or an archive a collected record is in cannot be
    /// opened.
    pub async fn canonical_cut(&self, tablets: &[u16]) -> Result<PendingDigest, ServerError> {
        let mut resident_keys = HashSet::new();
        let mut resident = BTreeMap::new();
        let mut overlays = BTreeMap::new();
        // every resident partition of the tablets, hashed as the rows it holds in sort order,
        // read from those tablets' maps alone
        let held = tablets
            .iter()
            .filter_map(|tablet| self.partitions.tablet_map(*tablet))
            .flat_map(|map| map.iter());
        for (key, entry) in held {
            // new rows over an archive not read yet are copied, and their key left to the
            // archived half, which collects its records for the fold; nothing is read here
            if let MaybeLoaded::Loaded { partition, .. } = entry {
                if partition.check_disk && self.storage.may_hold_archived(*key) {
                    overlays.insert(*key, RkyvSupport::serialize(&**partition)?);
                    continue;
                }
            }
            // a resident copy is the state whatever the archive holds
            resident_keys.insert(*key);
            let owned;
            let partition: &SortedPartition<R> = match entry {
                MaybeLoaded::Loaded { partition, .. } => partition,
                MaybeLoaded::Accessible(read) => {
                    owned = deserialize_resident(read).ok();
                    match &owned {
                        Some(partition) => partition,
                        None => continue,
                    }
                }
            };
            if let Some(digest) = Self::hash_rows(*key, partition)? {
                resident.insert(*key, digest);
            }
        }
        // what is archived and not resident, an overlay's records among it, with the handles to
        // read it by
        let archived = self.storage.archived_cut(tablets, &resident_keys).await?;
        Ok(PendingDigest {
            resident,
            overlays,
            archived,
            hasher: Self::hash_cut,
            // a sorted table declares no order, so its cut checks no index
            order: None,
        })
    }

    /// Hash a partition's live rows canonically, in sort-key order
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    /// * `partition` - The partition
    fn hash_rows(
        key: u64,
        partition: &SortedPartition<R>,
    ) -> Result<Option<PartitionDigest>, ServerError> {
        // every live row re-serialized, in the order the partition keeps them
        let rows: Vec<AlignedVec> = partition
            .rows
            .values()
            .filter_map(|row| match row {
                MaybeRow::Row(row) => Some(RkyvSupport::serialize(row)),
                MaybeRow::Tombstone => None,
            })
            .collect::<Result<_, _>>()?;
        Ok(hash_partition(
            key,
            rows.iter().map(|bytes| bytes.as_slice()),
        ))
    }

    /// Hash one partition a cut read canonically: its archived record, a resident overlay merged
    /// over it, or the overlay alone
    ///
    /// Each is read back as the rows it holds, never hashed as it lies, and an overlay is merged
    /// over its archived rows by the rule a read merges them by, its own rows and tombstones the
    /// newer, so every way a partition can lie ends in [`Self::hash_rows`] and hashes the same
    /// ([item 241](../../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)).
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    /// * `archived` - The record's payload, verified, if its archive holds one
    /// * `overlay` - The overlay the cut serialized, if the partition was one
    fn hash_cut(
        key: u64,
        archived: Option<&[u8]>,
        overlay: Option<&[u8]>,
    ) -> Result<Option<PartitionDigest>, ServerError> {
        // a record read back as the rows it holds
        let read = |bytes: &[u8]| -> Result<SortedPartition<R>, ServerError> {
            let access = <SortedPartition<R> as RkyvSupport>::access(bytes)?;
            Ok(SortedPartition::<R>::deserialize(access)?)
        };
        let partition = match (archived, overlay) {
            (None, None) => return Ok(None),
            // an archived record alone is the partition
            (Some(archived), None) => read(archived)?,
            // an overlay's rows over its archived ones, if its archive holds any
            (archived, Some(overlay)) => {
                let mut partition = read(overlay)?;
                if let Some(archived) = archived {
                    partition.merge_from_disk(read(archived)?);
                }
                partition
            }
        };
        Self::hash_rows(key, &partition)
    }

    /// Every resident partition of some tablets, as its key and archived bytes
    ///
    /// What a volatile group's snapshot is cut from
    /// ([F43](../../../../docs/src/features/node-recovery.md)); a partition with no live row
    /// is not there.
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    #[must_use]
    pub fn snapshot_partitions(&self, tablets: &[u16]) -> Vec<(u64, Vec<u8>)> {
        let mut records = Vec::new();
        // the tablets' maps alone
        let held = tablets
            .iter()
            .filter_map(|tablet| self.partitions.tablet_map(*tablet))
            .flat_map(|map| map.iter());
        for (key, entry) in held {
            let bytes = match entry {
                MaybeLoaded::Loaded { partition, .. } => {
                    if !partition
                        .rows
                        .values()
                        .any(|row| matches!(row, MaybeRow::Row(_)))
                    {
                        continue;
                    }
                    rkyv::to_bytes::<rkyv::rancor::Error>(&**partition).map(|bytes| bytes.to_vec())
                }
                // one record is its bytes as they lie, and a partition in pieces one partition of
                // every piece's rows, since a snapshot's record is a whole partition (F133)
                MaybeLoaded::Accessible(read) => match read.pieces() {
                    [one] => Ok(one.as_bytes().to_vec()),
                    _ => deserialize_resident(read).and_then(|partition| {
                        rkyv::to_bytes::<rkyv::rancor::Error>(&partition).map(|bytes| bytes.to_vec())
                    }),
                },
            };
            match bytes {
                Ok(bytes) => records.push((*key, bytes)),
                Err(error) => {
                    event!(Level::WARN, msg = "a partition could not be serialized for a snapshot", key, %error)
                }
            }
        }
        records.sort_by_key(|(key, _)| *key);
        records
    }

    /// Capture one page of a walk of a tablet: its resident partitions and its archive's view
    ///
    /// Runs on the loop with nothing awaited, so what is captured and the archive's view are of
    /// one moment, the page's boundary; the returned page is read off the loop
    /// ([F87](../../../../docs/src/features/tablet-walk.md)). A partition written before it was
    /// read holds only its new rows (`check_disk`), so it is captured as an overlay and merged
    /// over its archived rows when the page is read, never taken as the whole partition.
    ///
    /// # Arguments
    ///
    /// * `bounds` - What the page asks for
    ///
    /// # Errors
    ///
    /// Fails if a resident partition cannot be serialized.
    pub fn walk(&self, bounds: &WalkBounds) -> Result<PendingWalk, ServerError> {
        // a walk of named keys reads a declared order's partitions, which only an unsorted table keeps
        // ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
        if bounds.keys.is_some() {
            return Err(ServerError::GlommioGeneric(
                "a walk of named partitions reads an unsorted table, which declares an order".into(),
            ));
        }
        // the tablet's own map, and nothing of any other tablet
        let map = self.partitions.tablet_map(bounds.tablet);
        // the capture's clock of its parts, by the wall, from its keys to its view
        // ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
        let mut clock = CaptureClock::start();
        let keys = map.into_iter().flat_map(|map| map.keys().copied());
        // its resident partitions in the range, in order, until the page's bounds are met, from where
        // the page before it left the tablet's keys while no key was added since (F150)
        let place = self.partitions.saved_place(bounds.tablet);
        // the rows a count's capture may still step through on the loop to count its partitions (O184)
        let mut count_left = COUNT_ROWS;
        let (resident, end, looked_up) = PendingWalk::capture_saving(bounds, place, keys, &mut clock, |key| {
            let Some(entry) = map.and_then(|map| map.get(&key)) else {
                return Ok(None);
            };
            // a planned page names its partitions by the size the table counts and copies
            // nothing: an overlay as an overlay, a whole partition by whether any row of it lives,
            // each encoded later in a step of the loop (M23)
            if bounds.plan {
                let estimate = entry.size() as u64;
                // a count's partition is counted where it lies, within its capture's rows, and planned
                // past them; new rows over an archive are counted as an overlay, which the merge plans
                // after all where its view holds an archived record of it
                // ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
                if bounds.counts {
                    if let Some(counted) = Self::count_resident(entry, estimate, &mut count_left) {
                        return Ok(Some(counted));
                    }
                }
                return Ok(Some(match entry {
                    MaybeLoaded::Loaded { partition, .. } if partition.check_disk => Captured::Planned {
                        overlay: true,
                        live: partition.live_row_values().next().is_some(),
                        estimate,
                    },
                    MaybeLoaded::Loaded { partition, .. } => {
                        if partition.live_row_values().next().is_some() {
                            Captured::Planned {
                                overlay: false,
                                live: true,
                                estimate,
                            }
                        } else {
                            Captured::Shadow
                        }
                    }
                    MaybeLoaded::Accessible(read) => {
                        if resident_has_live_row(read) {
                            Captured::Planned {
                                overlay: false,
                                live: true,
                                estimate,
                            }
                        } else {
                            Captured::Shadow
                        }
                    }
                }));
            }
            // truncation cannot happen: a page bounds a partition's rows far below u32
            #[allow(clippy::cast_possible_truncation)]
            let captured = match entry {
                MaybeLoaded::Loaded { partition, .. } => {
                    StepSerializer::with(|serializer| Self::capture_loaded(partition, serializer))?
                }
                // an archive held in memory is the partition as its archive holds it
                MaybeLoaded::Accessible(read) => match read.pieces() {
                    [one] => {
                        let archived = one.archived();
                        let live = archived.live_row_values().count();
                        if live == 0 {
                            Captured::Shadow
                        } else {
                            Captured::Whole {
                                rows: live as u32,
                                bytes: StepCopy::from(aligned(one.as_bytes())),
                                strip: live != archived.rows.len(),
                            }
                        }
                    }
                    // a partition in pieces is captured whole as a loaded one is, which only a
                    // capture asked for - a backup's - ever copies on the loop (F133)
                    _ => {
                        let partition = deserialize_resident(read).map_err(|error| {
                            ServerError::GlommioGeneric(format!(
                                "a resident partition of {} does not decode: {error}",
                                self.table_name
                            ))
                        })?;
                        StepSerializer::with(|serializer| Self::capture_loaded(&partition, serializer))?
                    }
                },
            };
            Ok(Some(captured))
        })?;
        // the archive's view of the same range, taken with nothing awaited since the capture
        let archived = self.storage.archived_walk(bounds.start, end, &bounds.read_on);
        // the view's time, the last of the timed parts, and what the plan and the view took
        clock.ended(CapturePart::View);
        let (delta_entries, runs) = archived.taken();
        let parts = clock.parts(resident.len(), delta_entries, runs, archived.took_ns());
        let page = PendingWalk::new(
            bounds.clone(),
            end,
            resident,
            archived,
            Self::walk_fold,
            Self::walk_pieces,
        )
        .with_sort_keys(SortKeys {
            order: Self::walk_order,
            span: Self::walk_span,
        })
        .with_looked_up(looked_up)
        .with_parts(parts);
        // a count's archived partition whose slot names its live rows is taken from there and never
        // read, as an unsorted one is
        // ([O203](../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
        Ok(if bounds.counts {
            page.with_entry_rows(Self::entry_rows)
        } else {
            page
        })
    }

    /// An archived partition's live rows from its entry alone: those its slot names, where nothing was
    /// written over its base and pieces, and none for anything else, which is read
    /// ([O203](../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    ///
    /// A merge removes a deleted row outright and prunes an emptied piece or partition, so a base and its
    /// pieces hold no tombstone and their count is every row a read of them hands out. A fragment lays rows
    /// and tombstones over them that only a fold of it can count, so a chain with one is read.
    ///
    /// # Arguments
    ///
    /// * `chain` - Where the page's view says the partition's records are
    fn entry_rows(chain: &crate::server::tables::storage::fs::map::ChainEntry) -> Option<u32> {
        // the count its writer kept, where nothing lies over the records it counted
        chain.rows.filter(|_| chain.fragments.is_empty())
    }

    /// Capture a loaded partition whole, as a page's capture takes it: new rows over an archive
    /// not read yet as an overlay, merged with it off the loop, and a whole partition with its
    /// tombstones taken out off the loop if it has any
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition
    /// * `serializer` - The step's serializer, which writes it into a buffer reserved at its counted
    ///   size (O188)
    ///
    /// # Errors
    ///
    /// Fails if the partition cannot be serialized.
    fn capture_loaded(partition: &SortedPartition<R>, serializer: &mut StepSerializer<'_>) -> Result<Captured, ServerError> {
        // new rows over an archive not read yet are merged with it off the loop, written into a buffer
        // reserved at the size the table counts it by, which is more than it archives to (O188)
        if partition.check_disk {
            return Ok(Captured::Overlay {
                bytes: serializer.serialize(partition, partition.size())?,
                live: partition.live_row_values().next().is_some(),
                rows: u32::try_from(partition.rows.len()).unwrap_or(u32::MAX),
            });
        }
        // a whole partition, its tombstones taken out off the loop if it has any
        let live = partition.live_row_values().count();
        if live == 0 {
            return Ok(Captured::Shadow);
        }
        // truncation cannot happen: a page bounds a partition's rows far below u32
        #[allow(clippy::cast_possible_truncation)]
        Ok(Captured::Whole {
            rows: live as u32,
            bytes: serializer.serialize(partition, partition.size())?,
            strip: live != partition.rows.len(),
        })
    }

    /// An encode step of some planned partitions, each as a fresh lookup of its key finds it: the
    /// first as [`walk_piece`](Self::walk_piece) takes it, and each after it whole into the room the
    /// step has left, or not at all; their archives' views are their page's to take after the step,
    /// never the step's (M23, [F137](../../../../docs/src/features/encode-steps-together.md))
    ///
    /// # Arguments
    ///
    /// * `batch` - What the step asks for
    /// * `out` - Where each key's answer goes
    ///
    /// # Errors
    ///
    /// Fails if the first's cursor does not validate, or a partition cannot be serialized.
    pub fn encode_batch(
        &self,
        batch: &EncodeBatch,
        out: &mut Vec<Option<Captured>>,
    ) -> Result<EncodeTook, ServerError> {
        // the tablet's own map, and nothing of any other tablet
        let map = self.partitions.tablet_map(batch.tablet);
        encode_batch(
            batch,
            out,
            |key| map.and_then(|map| map.get(&key)),
            Self::walk_piece,
            Self::walk_whole,
        )
    }

    /// An encode step of some planned partitions for a page whose spec filters or projects, taken as
    /// [`encode_batch`](Self::encode_batch) takes them: a sorted table holds no row to its page's spec on the
    /// loop, so its page's task filters and projects every row as before
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C holds an unsorted table's)
    ///
    /// # Arguments
    ///
    /// * `batch` - What the step asks for
    /// * `out` - Where each key's answer goes
    ///
    /// # Errors
    ///
    /// Fails as [`encode_batch`](Self::encode_batch) fails.
    pub fn encode_batch_as<P>(
        &self,
        batch: &EncodeBatch,
        out: &mut Vec<Option<Captured>>,
    ) -> Result<EncodeTook, ServerError>
    where
        P: crate::shared::traits::ShoalProjection<Row = R>,
    {
        // every partition as a step of whole partitions takes it
        self.encode_batch(batch, out)
    }

    /// Count a resident partition's live rows where it lies, for a count's capture on the loop, within
    /// what is left of the rows the capture may step through
    /// ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
    ///
    /// Returns its count, a shadow if it is whole and no row of it lives, or none for a partition with more
    /// rows than are left, which the capture leaves to be planned and encoded. New rows over an archive are
    /// counted as an overlay, which the merge hands out by its count only where the page's view holds no
    /// archived record of it. Its rows are judged by its length before any is counted, so no partition
    /// holds the loop past the allowance whatever it holds.
    ///
    /// # Arguments
    ///
    /// * `entry` - The partition, as the table holds it
    /// * `estimate` - Its size as the table counts it, which the page's bounds count it by
    /// * `left` - The rows the capture may still step through, tombstones among them, which this takes
    ///   a counted partition's from
    fn count_resident(entry: &MaybeLoaded<SortedPartition<R>>, estimate: u64, left: &mut usize) -> Option<Captured> {
        // every row it holds, tombstones among them, which counting it steps through
        let held = match entry {
            MaybeLoaded::Loaded { partition, .. } => partition.rows.len(),
            // an archive held in memory, every record's rows
            MaybeLoaded::Accessible(read) => read.pieces().iter().map(|piece| piece.archived().rows.len()).sum(),
        };
        // one past what the capture has left is planned, as a page of rows's is
        if held > *left {
            return None;
        }
        *left -= held;
        // its live rows, each record's apart, as a page of rows folds a partition in records
        let live = match entry {
            MaybeLoaded::Loaded { partition, .. } => partition.live_row_values().count(),
            MaybeLoaded::Accessible(read) => read
                .pieces()
                .iter()
                .map(|piece| piece.archived().live_row_values().count())
                .sum(),
        };
        // new rows over an archive not read yet, whose tombstones shadow only the rows they name
        let overlay = matches!(entry, MaybeLoaded::Loaded { partition, .. } if partition.check_disk);
        // truncation cannot happen: the allowance bounds a counted partition's rows far below u32
        #[allow(clippy::cast_possible_truncation)]
        Some(match (live, overlay) {
            // a whole partition with no live row hides its archived copy
            (0, false) => Captured::Shadow,
            (live, overlay) => Captured::Counted {
                rows: live as u32,
                overlay,
                estimate,
            },
        })
    }

    /// A planned partition after an encode step's first, taken whole into the room the step has left
    /// or left for a step of its own, never cut: a partition held as its archive's bytes shared if
    /// they fit, a loaded one captured whole if its bytes and its rows fit (F137)
    ///
    /// # Arguments
    ///
    /// * `entry` - The partition, as the table holds it
    /// * `room` - What the step has left
    /// * `serializer` - The step's serializer (O188)
    ///
    /// # Errors
    ///
    /// Fails if a loaded partition cannot be serialized.
    fn walk_whole(
        entry: &MaybeLoaded<SortedPartition<R>>,
        room: EncodeRoom,
        serializer: &mut StepSerializer<'_>,
    ) -> Result<EncodeFit, ServerError> {
        match entry {
            // an archive held in memory: shared whole if the step can hold its records
            MaybeLoaded::Accessible(read) => {
                if !resident_has_live_row(read) {
                    return Ok(EncodeFit::Taken(Captured::Shadow, 0));
                }
                let bytes: u64 = read.pieces().iter().map(|piece| piece.as_bytes().len() as u64).sum();
                if bytes > room.bytes {
                    return Ok(EncodeFit::Untaken { by_rows: false });
                }
                Ok(EncodeFit::Taken(
                    Captured::Shared {
                        pieces: read
                            .pieces()
                            .iter()
                            .map(|piece| SharedRecord::from(piece.shared_record()))
                            .collect(),
                    },
                    0,
                ))
            }
            // a loaded one whole and uncopied if its bytes and its rows fit, which no deadline cuts
            MaybeLoaded::Loaded { partition, .. } => {
                let rows = partition.rows.len();
                if rows > room.rows {
                    return Ok(EncodeFit::Untaken { by_rows: true });
                }
                if partition.size() as u64 > room.bytes {
                    return Ok(EncodeFit::Untaken { by_rows: false });
                }
                Ok(EncodeFit::Taken(Self::capture_loaded(partition, serializer)?, rows))
            }
        }
    }

    /// One encode step of a planned partition, as a fresh lookup of its key finds it (M23)
    ///
    /// A partition held as its archive's bytes is shared whole, nothing of it copied on the loop.
    /// A loaded one is captured whole and uncopied, as a page's capture takes it, when its first
    /// step is asked and it fits one in bytes and in the fewer of its rows and
    /// [`ENCODE_ROWS_WHOLE`](crate::server::shard::walk::ENCODE_ROWS_WHOLE), since that step cannot
    /// be cut; otherwise its rows past the last piece's are taken, a step's bytes of them by the
    /// piece's own count, its rows at most, and no more than its cut takes before the step's
    /// deadline, as a partition of them alone, written since
    /// [O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
    /// from its rows where they lie, never copied into a partition of their own first. A first piece that took every row is the partition
    /// whole, handed out as a capture would hand it out
    /// ([W5](../../../../docs/src/future-work/scans/tablet-reader.md#4-encode-resident-partitions-in-steps-on-the-loop),
    /// [item 347](../../../../docs/src/appendix/resolved/encode-steps-by-rows.md),
    /// [item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md)).
    ///
    /// # Arguments
    ///
    /// * `entry` - The partition, as the table holds it
    /// * `piece` - What the step asks for
    /// * `serializer` - The step's serializer (O188)
    ///
    /// # Errors
    ///
    /// Fails if the step's cursor does not validate, or a piece cannot be serialized.
    fn walk_piece(
        entry: &MaybeLoaded<SortedPartition<R>>,
        piece: &PieceAsk,
        serializer: &mut StepSerializer<'_>,
    ) -> Result<Captured, ServerError> {
        let partition = match entry {
            // an archive held in memory: its bytes shared, its live rows found off the loop
            MaybeLoaded::Accessible(read) => {
                if !resident_has_live_row(read) {
                    return Ok(Captured::Shadow);
                }
                // every record shared as it lies, each folded off the loop alone (F133)
                return Ok(Captured::Shared {
                    pieces: read
                        .pieces()
                        .iter()
                        .map(|piece| SharedRecord::from(piece.shared_record()))
                        .collect(),
                });
            }
            MaybeLoaded::Loaded { partition, .. } => partition,
        };
        // a first step that fits in bytes and in the rows an uncut step may take takes the
        // partition whole, nothing of it copied (item 350)
        let whole_rows = piece.rows.min(crate::server::shard::walk::ENCODE_ROWS_WHOLE);
        if piece.after.is_none() && partition.size() as u64 <= piece.bytes && partition.rows.len() <= whole_rows {
            return Self::capture_loaded(partition, serializer);
        }
        // the rows past the last piece's, a step's bytes of them
        let after = match &piece.after {
            Some(after) => {
                let archived = <R::Sort as RkyvSupport>::access(after).map_err(|error| {
                    ServerError::GlommioGeneric(format!("an encode step's cursor does not validate: {error}"))
                })?;
                Some(<R::Sort as RkyvSupport>::deserialize(archived)?)
            }
            None => None,
        };
        let bytes = usize::try_from(piece.bytes).unwrap_or(usize::MAX);
        // the piece's rows borrowed where the partition holds them, never copied on the loop (O188)
        let (taken, more) = partition.piece_ref(after.as_ref(), bytes, piece.rows, piece.until);
        // a first piece that took every row is the partition whole, handed out as a capture takes
        // it, so its page needs no fold of it (item 350)
        if piece.after.is_none() && !more {
            return Self::capture_loaded(partition, serializer);
        }
        // the next step starts after this piece's last row, unless no row lies past it
        let last = match taken.last() {
            Some(last) if more => Some(RkyvSupport::serialize(last)?),
            _ => None,
        };
        Ok(Captured::Piece {
            // written from its rows where they lie, into a buffer reserved at its counted size (O188)
            bytes: serializer.serialize(&taken, taken.size())?,
            overlay: partition.check_disk,
            last,
            rows: u32::try_from(taken.rows()).unwrap_or(u32::MAX),
            // the piece's size and its partition's by one count, which its page projects the whole
            // partition's bytes from (O163)
            counted: taken.size() as u64,
            of: partition.size() as u64,
        })
    }

    /// Fold the parts a planned partition's encode steps took over its archive, a step of the scan
    /// queue at a time, its live rows handed out in sort order as pieces of at most a step's bytes
    /// each (M23, [F127](../../../../docs/src/features/folds-in-steps.md))
    ///
    /// The archive's records are each validated once, a step after each, and its rows read in order
    /// once, in archived form: its base's and pieces' in sort order, with each fragment's laid over
    /// them, the newest holding a key winning and a tombstone hiding it
    /// ([F133](../../../../docs/src/features/bounded-records.md)), beside each
    /// part's own rows within the part's bounds: a resident row is the newer wherever both hold a
    /// key and a tombstone hides its key, an overlay's or an evicted rest's archived rows lie under
    /// its own, and a whole copy's shadow the archive within its bounds. Only rows handed out are
    /// deserialized, and the page's steps yield after every piece. The archive is the map's after
    /// the last part's step, at least as new as every part's step, so no row a part's tombstone hid,
    /// or a sweep since removed with its tombstone, comes back (W5's third fact).
    ///
    /// The base and its pieces are read a record at a time: each is validated as the fold reaches it
    /// and let go once the fold has read past its last row, its room given back to the page for the
    /// pieces made after it, so only the fragments, which lie over every record, are held to the end
    /// ([O168](../../../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made)).
    /// A record no part reaches is never validated, and its room goes back with the fold's end.
    ///
    /// The parts are let go the same way: each part's rows are held apart from its bounds, validated
    /// as the fold reaches it, read again from where the fold had got to beside each record of the
    /// base, and let go once the fold is done with the part, what its step drew given back. A part,
    /// or a record of the base, that is one live row past a step's bytes is handed out where it lies,
    /// its row never deserialized nor written again and what was drawn for it kept as its piece's, so a
    /// page holds such a row once; an archived row at a resident lone row's key is hidden by it, and a
    /// lone record is handed out only where no part's row and no fragment's holds its key
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)). A fragment
    /// of one such row, the newest holding its key where no part's row holds it, is handed out where
    /// it lies too, placed among the pieces once the fold is done with every fragment and what its read
    /// drew kept as its piece's; a fragment of many rows is folded, since no archive's bytes let its
    /// rows be cut out of it
    /// ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md)).
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key, for an error
    /// * `parts` - Its parts, in their order
    /// * `archived` - Its archive as the map held it after the last part's step, if read
    /// * `steps` - The page's steps, yielded at after every piece
    /// * `room` - What the fold holds of its page's draws, each piece drawn and each record given back
    #[allow(clippy::too_many_lines)]
    fn walk_pieces<'a>(
        key: u64,
        mut parts: Vec<WalkPart>,
        archived: Option<ChainRead<RecordBytes>>,
        steps: &'a mut Steps,
        mut room: FoldRoom<'a>,
    ) -> WalkFolding<'a> {
        Box::pin(async move {
            // a record, a part or a cursor that does not validate is named by its key
            let named = |error: rkyv::rancor::Error| {
                ServerError::GlommioGeneric(format!(
                    "walked partition {key:016x}'s parts do not validate: {error}"
                ))
            };
            let (base, fragments) = match archived {
                Some(read) => (read.base, read.fragments),
                None => (Vec::new(), Vec::new()),
            };
            // every fragment validated once, a step taken after each so no validation holds the loop
            // for more than one bounded record (F133), and held to the fold's end, since each lies
            // over every record of the base
            let mut fragments_held = Vec::with_capacity(fragments.len());
            for record in fragments {
                let len = record.len();
                // validated here only if no look at it kept that it was (O173)
                fragments_held.push(ValidatedArchive::<SortedPartition<R>, RecordBytes>::from_record(record).map_err(named)?);
                steps.take(len).await;
            }
            // whether each is one live row past a step's bytes, which the merge hands out where it lies
            // where no newer fragment and no part holds its key, and where among the pieces it went if
            // it did (item 481)
            let fragments_lone: Vec<bool> = fragments_held
                .iter()
                .map(|fragment| lone_row(fragment.archived(), fragment.len()))
                .collect();
            let mut fragments_kept: Vec<Option<usize>> = vec![None; fragments_held.len()];
            let mut fragment_rows: Vec<ArchivedRows<'_, R>> = fragments_held.iter().map(archived_rows).collect();
            let mut folded = FoldedPieces::<R>::new(key);
            // each part's rows held apart from its bounds, and what its step drew taken by the room,
            // so the fold lets each go, and gives that back, once it is done with it (item 377)
            room.parts(parts.iter().map(|part| part.drawn).collect());
            let mut held: Vec<HeldPart<R>> = parts.iter_mut().map(|part| HeldPart::of(part.rows.take())).collect();
            // where the merge is among the parts, and in the part it reads, kept from one record of the
            // base to the next
            let mut at_part = 0usize;
            let mut state = PartState::default();
            // the base and its pieces in sort order, each validated as the fold reaches it
            let mut base = base.into_iter();
            let mut next = base.next();
            let mut at_record = 0usize;
            loop {
                // the next record of the base, validated once, a step taken after it
                let record = match next.take() {
                    Some(bytes) => {
                        let len = bytes.len();
                        // validated here only if no look at it kept that it was (O173)
                        let record = ValidatedArchive::<SortedPartition<R>, RecordBytes>::from_record(bytes).map_err(named)?;
                        steps.take(len).await;
                        Some(record)
                    }
                    None => None,
                };
                next = base.next();
                // whether it is one live row past a step, which the merge hands out where it lies where
                // nothing lies over it, and where among the pieces it went if it did (item 377)
                let lone = record.as_ref().is_some_and(|record| lone_row(record.archived(), record.len()));
                let mut record_kept: Option<usize> = None;
                // its rows merged with the fragments' and the parts' own until the merge needs the next
                // record, every part is done, or the budget sheds a piece
                let merged = 'merge: {
                    let mut disk = DiskRows::<R>::new(record.as_ref(), next.is_some(), lone, &mut fragment_rows, &fragments_lone);
                    while at_part < parts.len() {
                        // the part's own rows validated once, as the merge first reaches them, a
                        // record validated on a walk's path (O173)
                        if let HeldPart::Unread(_) = &held[at_part] {
                            if let HeldPart::Unread(bytes) = std::mem::replace(&mut held[at_part], HeldPart::Gone) {
                                count_walk_validated(bytes.len());
                                held[at_part] = HeldPart::Read(ValidatedArchive::new(bytes).map_err(named)?);
                            }
                        }
                        // its bounds, and its own rows from where the merge had got to in them
                        let mut rows = PartRows::new(&parts[at_part], held[at_part].archive(), state).map_err(named)?;
                        // what lies at or before the part's start was an earlier part's, or a whole
                        // copy's shadow over its archive
                        if !rows.state.started {
                            loop {
                                match disk.peek() {
                                    DiskNext::Entry((sort, _)) if !rows.past_start(sort) => disk.take(),
                                    DiskNext::Entry(_) | DiskNext::Done => break,
                                    DiskNext::NeedRecord => {
                                        state = rows.state;
                                        break 'merge Merged::NeedRecord;
                                    }
                                }
                            }
                            rows.pass_own_start();
                            rows.state.started = true;
                        }
                        loop {
                            // the next key of the part's own rows and, under an overlay or an evicted
                            // rest, of its archive's, within the part's bounds; the archive's waits for
                            // its next record when this one is read past
                            let own_next = rows.own_next();
                            let disk_next = if rows.overlay {
                                match disk.peek() {
                                    DiskNext::Entry(entry) => Some(entry).filter(|(sort, _)| rows.within(sort)),
                                    DiskNext::Done => None,
                                    DiskNext::NeedRecord => {
                                        state = rows.state;
                                        break 'merge Merged::NeedRecord;
                                    }
                                }
                            } else {
                                None
                            };
                            // the row read, and whether it is a lone row past a step handed out where
                            // it lies, its part's or its record's (item 377) or a fragment's (item 481)
                            let (sort, row, kept) = match (own_next, disk_next) {
                                (None, None) => break,
                                // the resident row is the newer where both hold a key
                                (Some(own), Some(on_disk)) if own.0 == on_disk.0 => {
                                    disk.take();
                                    rows.take_own();
                                    (own.0, own.1, rows.lone.then_some(Kept::Part))
                                }
                                (Some(own), Some(on_disk)) if own.0 < on_disk.0 => {
                                    rows.take_own();
                                    (own.0, own.1, rows.lone.then_some(Kept::Part))
                                }
                                (Some(_), Some(on_disk)) | (None, Some(on_disk)) => {
                                    let kept = disk.head_kept();
                                    disk.take();
                                    (on_disk.0, on_disk.1, kept)
                                }
                                (Some(own), None) => {
                                    rows.take_own();
                                    (own.0, own.1, rows.lone.then_some(Kept::Part))
                                }
                            };
                            // a lone row is handed out where it lies, after the piece being filled,
                            // which is made first so the pieces keep their order, its bytes placed
                            // once the fold lets go of what holds them
                            if let Some(kept) = kept {
                                if let Some(made) = folded.make_rest()? {
                                    if let Err(shed) = room.made(made as u64).await {
                                        break 'merge Merged::Shed(shed);
                                    }
                                    steps.take(made).await;
                                }
                                let at = folded.keep();
                                match kept {
                                    Kept::Part => rows.state.kept = Some(at),
                                    Kept::Record => record_kept = Some(at),
                                    // placed once the fold is done with every fragment (item 481)
                                    Kept::Fragment(fragment) => {
                                        if let Some(slot) = fragments_kept.get_mut(fragment) {
                                            *slot = Some(at);
                                        }
                                    }
                                }
                                continue;
                            }
                            // a tombstone hides its key, and a live row is handed out, a piece made,
                            // drawn and the scan queue yielded to once a step's bytes are held
                            if let ArchivedMaybeRow::Row(row) = row {
                                let sort = <R::Sort as RkyvSupport>::deserialize(sort).map_err(named)?;
                                let row = <R as RkyvSupport>::deserialize(row).map_err(named)?;
                                if folded.push(sort, row) {
                                    let made = folded.make()?;
                                    if let Err(shed) = room.made(made as u64).await {
                                        break 'merge Merged::Shed(shed);
                                    }
                                    steps.take(made).await;
                                }
                            }
                        }
                        // the part done: let go and what its step drew given back, or its lone row
                        // placed where it was kept, what was drawn for it the piece's now (item 377)
                        let kept = rows.state.kept;
                        drop(rows);
                        let done = held[at_part].take();
                        match (kept, done) {
                            (Some(at), Some(archive)) => {
                                folded.place(at, RecordBytes::from(archive.into_raw()))?;
                                room.kept_part(at_part);
                            }
                            (_, done) => {
                                drop(done);
                                room.part_passed(at_part);
                            }
                        }
                        // the next part, its bounds and rows read as the merge reaches it
                        state = PartState::default();
                        at_part += 1;
                    }
                    Merged::Done
                };
                // the record let go, and its read's room given back for the pieces after it (O168),
                // or handed out where it lies, its read's room the piece's (item 377)
                if let Some(record) = record {
                    match record_kept {
                        Some(at) => {
                            folded.place(at, record.into_raw())?;
                            room.kept_record(at_record);
                        }
                        None => {
                            drop(record);
                            room.passed(at_record);
                        }
                    }
                    at_record += 1;
                }
                match merged {
                    Merged::NeedRecord => {}
                    Merged::Done => break,
                    // what the reads and the parts still hold goes back with the shed (item 377)
                    Merged::Shed(shed) => {
                        room.ended();
                        return Ok(Err(shed));
                    }
                }
            }
            // the last piece, drawn as every piece before it was
            if let Some(made) = folded.make_rest()? {
                if let Err(shed) = room.made(made as u64).await {
                    room.ended();
                    return Ok(Err(shed));
                }
            }
            // the fragments let go with the fold, but a lone row's, handed out where it lies, its read's
            // room the piece's now (item 481)
            drop(fragment_rows);
            for (at_fragment, (fragment, kept)) in fragments_held.into_iter().zip(fragments_kept).enumerate() {
                match kept {
                    Some(at) => {
                        folded.place(at, fragment.into_raw())?;
                        room.kept_fragment(at_fragment);
                    }
                    None => drop(fragment),
                }
            }
            // any record of the base no part reached and any part never reached, let go with the fold
            drop(base);
            drop(held);
            room.ended();
            // every piece made, and every lone row placed
            Ok(Ok(folded.finish()?))
        })
    }

    /// Say how two of a partition's archived sort keys order, which a page cut inside a partition
    /// under an overlay cuts its parts by and keeps a fragment by
    /// ([O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key, for an error
    /// * `left` - One archived sort key
    /// * `right` - The other
    fn walk_order(key: u64, left: &[u8], right: &[u8]) -> Result<std::cmp::Ordering, ServerError> {
        // a sort key that does not validate is named by its partition's key
        let named = |error: rkyv::rancor::Error| {
            ServerError::GlommioGeneric(format!(
                "walked partition {key:016x}'s sort key does not validate: {error}"
            ))
        };
        let left = <R::Sort as RkyvSupport>::access(left).map_err(named)?;
        let right = <R::Sort as RkyvSupport>::access(right).map_err(named)?;
        // archived, as every walk compares them
        Ok(left.cmp(right))
    }

    /// Say a record's first and last archived sort keys, tombstones' included, or none for a record
    /// that holds no row, which a page learns a fragment's span by (O172), and since O173 where a
    /// record it cuts a partition inside ends and where its rows lie beside a position, which
    /// ~~`walk_edge` said, validating the record each time it was asked~~ a page asks once a record,
    /// at its first look, and keeps
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key, for an error
    /// * `record` - A look at one record of the partition, which validates it unless an earlier look
    ///   kept that it was
    fn walk_span(key: u64, record: Look<'_>) -> Result<crate::server::tables::walk::Span, ServerError> {
        // a record that does not validate is named by its key
        let named = |error: rkyv::rancor::Error| {
            ServerError::GlommioGeneric(format!(
                "walked partition {key:016x}'s record does not validate: {error}"
            ))
        };
        let access = record.archived::<ArchivedSortedPartition<R>>().map_err(named)?;
        // its first and last keys, a tombstone's as a row's
        let mut rows = access.rows.iter();
        let Some((first, _)) = rows.next() else {
            return Ok(None);
        };
        let last = rows.last().map_or(first, |(last, _)| last);
        // each in its own archive, as a position's key is
        let first = <R::Sort as RkyvSupport>::deserialize(first).map_err(named)?;
        let last = <R::Sort as RkyvSupport>::deserialize(last).map_err(named)?;
        Ok(Some((RkyvSupport::serialize(&first)?, RkyvSupport::serialize(&last)?)))
    }

    /// Make the partition a walk hands out from an archived record, a resident copy, or both
    ///
    /// An archived record handed in alone is never copied: every row of it live, it is handed out as
    /// it lies, and one holding a tombstone, which no merge writes, is said so, for its page to draw
    /// its copy and hand it back as a whole copy to strip
    /// ([F134](../../../../docs/src/features/walked-records-uncopied.md)). A resident overlay is
    /// merged over its archived rows as a read merges it, and a resident copy holding tombstones
    /// has them taken out, so every partition handed out holds its live rows alone.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key, for an error
    /// * `archived` - The record its archive holds, if it has one
    /// * `resident` - The resident overlay, or a whole copy whose tombstones are to be taken out
    fn walk_fold(
        key: u64,
        archived: Option<Look<'_>>,
        resident: Option<&[u8]>,
    ) -> Result<Option<Folded>, ServerError> {
        // a record that does not validate is named by its key
        let named = |error: rkyv::rancor::Error| {
            ServerError::GlommioGeneric(format!(
                "walked partition {key:016x} does not validate: {error}"
            ))
        };
        let partition = match (archived, resident) {
            (None, None) => return Ok(None),
            // an archived record alone is handed out as it lies, validated unless an earlier look kept
            // that it was (O173) and its live rows counted, unless it holds a tombstone
            (Some(archived), None) => {
                let access = archived.archived::<ArchivedSortedPartition<R>>().map_err(named)?;
                let live = access.live_row_values().count();
                if live == 0 {
                    return Ok(None);
                }
                // truncation cannot happen: a partition's rows are far below u32
                #[allow(clippy::cast_possible_truncation)]
                if live == access.rows.len() {
                    return Ok(Some(Folded::AsItLies(live as u32)));
                }
                // its copy made only once its page has drawn it, handed back as a whole copy
                return Ok(Some(Folded::Strip));
            }
            // the resident rows, over the archived ones if there are any
            (archived, Some(resident)) => {
                let access = Look::bytes(resident).archived::<ArchivedSortedPartition<R>>().map_err(named)?;
                let mut partition = SortedPartition::<R>::deserialize(access).map_err(named)?;
                if let Some(archived) = archived {
                    let disk = archived.archived::<ArchivedSortedPartition<R>>().map_err(named)?;
                    partition.merge_from_disk(SortedPartition::<R>::deserialize(disk).map_err(named)?);
                }
                partition
            }
        };
        // live rows alone, or nothing if none is
        let mut partition = partition;
        partition.strip_tombstones();
        if partition.rows.is_empty() {
            return Ok(None);
        }
        // truncation cannot happen: a partition's rows are far below u32
        #[allow(clippy::cast_possible_truncation)]
        let rows = partition.rows.len() as u32;
        Ok(Some(Folded::Made(rows, RkyvSupport::serialize(&partition)?)))
    }

    /// Whether this table holds any partition of a tablet, resident or archived, from the counts
    /// it keeps: a tablet's own map of resident partitions, and its archive map's count of the
    /// tablet's partitions ([F141](../../../../docs/src/features/scan-pages-over-tablets.md))
    ///
    /// It errs toward holding: a tablet whose every partition is dead holds them until a merge
    /// rewrites them, and a scan's page reads past them.
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn tablet_holds(&self, tablet: u16) -> bool {
        // a resident partition of the tablet, or one its archives count
        self.partitions.tablet_map(tablet).is_some_and(|map| !map.is_empty())
            || self.storage.archive_holds_tablet(tablet)
    }

    /// What this table holds of a tablet from the counts it keeps: its own map's resident partitions,
    /// and its archive map's count of the tablet's partitions
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn tablet_counts(&self, tablet: u16) -> crate::server::tables::walk::TabletCounts {
        // each count read where it is kept, nothing looked up
        crate::server::tables::walk::TabletCounts {
            resident: self.partitions.tablet_map(tablet).map_or(0, |map| map.len()),
            archived: self.storage.archive_tablet_partitions(tablet),
        }
    }

    /// What this table holds in memory of each partition of a tablet, and how it lies over the archives
    /// ([F193](../../../../docs/src/features/hot-partitions.md))
    ///
    /// A step of the loop over one tablet's resident partitions, each sized from the count it keeps.
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn resident_sizes(&self, tablet: u16) -> HashMap<u64, ResidentSize> {
        let held = self.partitions.tablet_map(tablet).into_iter().flatten();
        held.map(|(id, entry)| {
            let bytes = entry.size() as u64;
            let size = match entry {
                // rows written where the archives may hold more of the partition
                MaybeLoaded::Loaded { partition, .. } if partition.check_disk => ResidentSize::Over(bytes),
                // a whole one with nothing but tombstones left hides its archived copy
                MaybeLoaded::Loaded { partition, .. } if !partition.has_live_row() => ResidentSize::Deleted,
                _ => ResidentSize::Whole(bytes),
            };
            (*id, size)
        })
        .collect()
    }

    /// The key of a partition as this table's memory has it (F193)
    ///
    /// # Arguments
    ///
    /// * `id` - The partition
    ///
    /// # Errors
    ///
    /// Fails if a row of it cannot be archived.
    pub fn resident_key(&self, id: u64) -> Result<ResidentKey, ServerError>
    where
        <R as Archive>::Archived: TableRowFormat,
    {
        let Some(entry) = self.partitions.get(&id) else {
            return Ok(ResidentKey::Archived);
        };
        match entry {
            MaybeLoaded::Loaded { partition, .. } => match partition.live_row_values().next() {
                Some(row) => sizes::key_of(row).map(ResidentKey::Named),
                // nothing but deletes, over what the archives hold or in place of it
                None if partition.check_disk => Ok(ResidentKey::Archived),
                None => Ok(ResidentKey::Deleted),
            },
            // every row of a partition has its key, so the first piece's first does
            MaybeLoaded::Accessible(read) => Ok(read
                .pieces()
                .iter()
                .find_map(|piece| piece.archived().live_row_values().next())
                .map_or(ResidentKey::Deleted, |row| ResidentKey::Named(row.values_of(&sizes::key_fields::<R>())))),
        }
    }

    /// Drop every resident partition of some tablets, whatever generation it is stamped with
    ///
    /// What a snapshot install ends with on a persistent table: the archives now hold the
    /// installed generation, and every resident copy of the covered tablets is the old one,
    /// so all of them go and the next read of any of them comes from the archive. A read in
    /// flight for one of them is marked stale, so it is asked for again when it lands rather
    /// than kept ([F43](../../../../docs/src/features/node-recovery.md)).
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    pub fn evict_tablets(&mut self, tablets: &[u16]) {
        let owned = |key: u64| {
            // truncation cannot happen: a tablet id is twelve bits
            #[allow(clippy::cast_possible_truncation)]
            let tablet = crate::server::ring::Ring::tablet_of(key) as u16;
            tablets.contains(&tablet)
        };
        let mut evicted = 0usize;
        // each tablet's map is taken whole, so no other tablet's partitions are looked at
        for tablet in tablets {
            let Some(taken) = self.partitions.take_tablet(*tablet) else {
                continue;
            };
            // what each partition was charged comes off, and it leaves the eviction order
            for (victim, partition) in taken {
                let size = partition.size();
                let decreased = self.memory_usage.borrow().saturating_sub(size);
                *self.memory_usage.borrow_mut() = decreased;
                self.lru.borrow_mut().pop(&(self.table_name, victim));
                evicted += 1;
                // its tree freed on the shard's own task a piece a poll if it is a large loaded one (O229)
                free_evicted(partition, size);
            }
        }
        // a read in flight for a covered partition would land with the old generation
        let in_flight: Vec<u64> = self
            .loading
            .iter()
            .chain(self.blocked.keys())
            .copied()
            .filter(|key| owned(*key))
            .collect();
        self.stale.extend(in_flight);
        event!(
            Level::INFO,
            msg = "evicted the resident partitions of installed tablets",
            evicted,
            stale = self.stale.len()
        );
    }

    /// Replace every resident partition of some tablets with a snapshot's records
    ///
    /// What a snapshot install is on an ephemeral table, which has no archive: the covered
    /// tablets' partitions are dropped, and each record is put in their place as a loaded
    /// partition of the current generation ([F43](../../../../docs/src/features/node-recovery.md)).
    /// A record that is not a partition of this table's row type is refused whole.
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    /// * `records` - The partitions, as their keys and archived bytes
    ///
    /// # Errors
    ///
    /// Fails if a record does not validate as a partition, before anything is replaced.
    pub fn install_partitions(
        &mut self,
        tablets: &[u16],
        records: Vec<(u64, Vec<u8>)>,
    ) -> Result<(), ServerError> {
        // every record validated and deserialized first, so a bad file changes nothing
        let mut partitions = Vec::with_capacity(records.len());
        for (key, bytes) in records {
            let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
            aligned.extend_from_slice(&bytes);
            let archived = <SortedPartition<R> as RkyvSupport>::access(&aligned)?;
            let partition: SortedPartition<R> =
                <SortedPartition<R> as RkyvSupport>::deserialize(archived)?;
            partitions.push((key, partition));
        }
        self.evict_tablets(tablets);
        let generation = self.generation;
        for (key, partition) in partitions {
            // a record with nothing live in it is absence, not a partition
            if !partition
                .rows
                .values()
                .any(|row| matches!(row, MaybeRow::Row(_)))
            {
                continue;
            }
            let size = partition.size();
            self.partitions.insert(
                key,
                MaybeLoaded::Loaded {
                    partition: Box::new(partition),
                    generation,
                },
            );
            *self.memory_usage.borrow_mut() += size;
        }
        Ok(())
    }

    /// Mark partitions as evictable if they are no longer in the intent log
    ///
    /// The generation we are given names an intent log that has been compacted into
    /// an archive, so it also tells us how far our own data has been made durable.
    ///
    /// A partition whose sweep of its tombstones leaves it no row is dropped here rather than
    /// listed: its archive holds everything it did, and a copy of no row is charged nothing, so a
    /// shard it alone held never passed its budget again and kept it resident for good, a page
    /// merging it over its archive at every read
    /// ([item 492](../../../../../docs/src/appendix/resolved/replayed-deletes-left-resident.md)).
    ///
    /// A partition a read, a decode or a parked query is in flight for is passed over, neither swept
    /// nor listed: that read may have looked the partition up before this generation's merge landed,
    /// and lands with the archive as it was, under whatever this leaves. Its tombstones are all that
    /// hide the rows that read still holds, and listed it could be evicted first and the read held as
    /// it came. The marking that follows its landing sweeps and lists it
    /// ([item 506](../../../../../docs/src/appendix/resolved/tombstones-swept-under-a-read.md)).
    ///
    /// # Arguments
    ///
    /// * `generation` - The newest generation that has been compacted
    /// * `partitions` - The partitions to consider marking as evictable
    #[instrument(name = "PersistentSortedTable::mark_evictable", skip(self, partitions), fields(partition_count = partitions.len()))]
    pub fn mark_evictable(&mut self, generation: u64, partitions: Vec<u64>) {
        let mut marked = 0;
        let mut swept = 0;
        let mut released = 0;
        // the partitions passed over for a read in flight, whose landing marks them
        let mut passed = 0;
        // the partitions their sweep left with no row, dropped once every one is marked
        let mut emptied = Vec::new();
        // track how far our data has been compacted
        self.flushed_generation = self.flushed_generation.max(generation);
        // check each partition that we find might be evictable now
        for partition in partitions {
            // a read in flight for it may hold the archive from before this merge, and lands under what
            // this would leave, so it is left as it is for its landing's marking (item 506)
            if self.read_in_flight(partition) {
                passed += 1;
                continue;
            }
            // try to get this partition
            if let Some(maybe_loaded) = self.partitions.get_mut(&partition) {
                // check if this partition is now evictable
                if maybe_loaded.is_evictable(generation) {
                    // this partitions deletes have been applied to its archive copy, so
                    // any tombstones it still holds have nothing left to shadow; the keys
                    // they held are released from the partition and, below, from the shard
                    // ([Resolved #196](../../../../../docs/src/appendix/resolved/row-charge-undercount.md))
                    if let MaybeLoaded::Loaded { partition: loaded, .. } = maybe_loaded {
                        let before = loaded.size();
                        swept += loaded.drop_tombstones();
                        released += before.saturating_sub(loaded.size());
                        // a copy of no row holds nothing its archive lacks, nothing being in flight on it, so it is
                        // dropped below where it would have been listed at a size that never passes a budget
                        // (item 492)
                        if loaded.rows.is_empty() {
                            emptied.push(partition);
                            continue;
                        }
                    }
                    // get this partitions size
                    let size = maybe_loaded.size();
                    // insert this partition into our lru cache
                    self.lru
                        .borrow_mut()
                        .put((self.table_name, partition), size);
                    marked += size;
                }
            }
        }
        // the swept tombstones' keys leave the shard's counter as they left the partitions
        adjust_memory_usage(&self.memory_usage, -released.cast_signed());
        // and are counted for a test of an overlay swept under a scan's page (M23)
        crate::server::faults::count_swept(swept);
        // the partitions left with no row leave memory now, as an eviction would take them
        let dropped = self.drop_emptied(emptied);
        // once per flush per shard, so it is detail rather than news
        // ([O66](../../../../../docs/src/appendix/optimizations.md#o66-a-partitioned-peer-floods-the-log))
        event!(
            Level::DEBUG,
            marked,
            swept,
            released,
            dropped,
            passed,
            flushed_generation = self.flushed_generation
        );
    }

    /// Whether a read, a decode or a parked query is in flight for a partition, which lands with what
    /// the archive held when it was looked up
    ///
    /// A read is looked up in the map before a merge may land in it, so whatever lands may be the
    /// archive from before the merge (item 506).
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition
    fn read_in_flight(&self, partition: u64) -> bool {
        // an apply's read, a held copy's decode, a read an install made stale, or a query's read
        self.loading.contains(&partition)
            || self.decoding.contains(&partition)
            || self.stale.contains(&partition)
            || self.blocked.contains_key(&partition)
    }

    /// Drop the partitions a marking's sweep left with no row, as an eviction drops its victims, and
    /// say how many it dropped
    ///
    /// Each is off the eviction list, which an earlier marking may have put it on, and its charge
    /// leaves the shard's counter. A read of its key after this finds its archive, which its marking
    /// says holds every write it held, as it would after any eviction
    /// ([item 492](../../../../../docs/src/appendix/resolved/replayed-deletes-left-resident.md)).
    ///
    /// # Arguments
    ///
    /// * `emptied` - The partitions to drop
    fn drop_emptied(&mut self, emptied: Vec<u64>) -> usize {
        // nothing to drop costs one check
        if emptied.is_empty() {
            return 0;
        }
        // how many left memory, for the marking's event
        let mut dropped = 0;
        for key in emptied {
            // take it out of memory, if it is still there
            if let Some(partition) = self.partitions.remove(&key) {
                // what it was charged, which is what leaves the shard's counter
                let size = partition.size();
                adjust_memory_usage(&self.memory_usage, -size.cast_signed());
                // off the eviction list, whichever marking put it there
                self.lru.borrow_mut().pop(&(self.table_name, key));
                // freed as an evicted partition is (O229)
                free_evicted(partition, size);
                dropped += 1;
            }
        }
        // and the index's buckets, once most of a tablet's are empty, as an eviction leaves them
        self.partitions.shrink_if_sparse();
        dropped
    }

    /// Evict partitions from memory
    #[instrument(name = "PersistentSortedTable::evict", skip_all, fields(victim_count = victims.len()))]
    pub fn evict(&mut self, victims: Vec<u64>) {
        // get our current memory usage
        let pre = *self.memory_usage.borrow();
        // track the total size of the partitions we actually dropped
        let mut removed = 0;
        // step over and remove all of our victim partitions
        for victim in victims {
            // remove this partition if it exists
            if let Some(partition) = self.partitions.remove(&victim) {
                // get the size this partition was accounted for at
                let size = partition.size();
                // get our new memory usage amount with this partition removed
                let decreased = self.memory_usage.borrow().saturating_sub(size);
                // update our memory usage
                *self.memory_usage.borrow_mut() = decreased;
                // track what this pass freed independently of the shards counter
                removed += size;
                // its tree freed on the shard's own task a piece a poll if it is a large loaded one, where it was
                // dropped here in one call (O229)
                free_evicted(partition, size);
            }
        }
        // and the index's buckets, once most of a tablet's are empty
        self.partitions.shrink_if_sparse();
        // get our post eviction memory usage
        let post = *self.memory_usage.borrow();
        // summarize this pass without assuming our counter is consistent
        let (reclaimed, drift) = eviction_totals(pre, post, removed);
        // log the change in memory usage
        event!(
            Level::INFO,
            pre,
            post,
            removed,
            reclaimed,
            drift,
            partitions = self.partitions.len(),
            evictable = self.lru.borrow().len(),
        );
    }

    /// Flush all pending writes to disk
    pub async fn flush(&mut self) -> Result<(), ServerError> {
        self.storage.flush().await
    }

    /// Check if this tables intent log is due to be rotated
    ///
    /// Asked by the shard before it sweeps its tables, so it stays synchronous.
    pub fn compaction_due(&self) -> bool {
        self.storage.compaction_due()
    }

    /// Make the next write or fdatasync of this table's intent log fail as a device error would
    ///
    /// For the tests of what a table does with a log it can no longer write
    /// ([Resolved #122](../../../../docs/src/appendix/resolved/intent-log-failure.md)).
    ///
    /// # Arguments
    ///
    /// * `fault` - Which IO fails
    #[doc(hidden)]
    pub fn inject_log_fault(&mut self, fault: LogFault) {
        self.storage.inject_log_fault(fault);
    }

    /// Get all flushed response actions
    ///
    /// # Arguments
    ///
    /// * `flushed` - The flushed actions to return
    pub async fn get_flushed(
        &mut self,
    ) -> Result<&mut Vec<(Uuid, Uuid, u64, Span, StageStamps, Response<R>)>, ServerError> {
        // check if our current intent log should be compacted
        let progress = self.storage.compact_if_needed::<R>(false).await?;
        // update our current generation
        self.generation = progress.generation;
        // release the responses whose data is now durable
        if progress.failed {
            // everything below where the log stopped is durable and answered as it was
            self.pending.get(progress.durable_pos, &mut self.flushed);
            // and everything past it may or may not be on disk, which is what it is answered
            // with ([Resolved #122](../../../../docs/src/appendix/resolved/intent-log-failure.md))
            let unknown = ResponseError::new(
                ErrorCode::OutcomeUnknown,
                format!(
                    "{} could not make this write durable: its intent log failed, and the write may or may not have landed",
                    self.table_name
                ),
            );
            self.pending.fail_all(&unknown, &mut self.flushed);
        } else if progress.rotated {
            // rotation fdatasynced everything in the old log and restarted our
            // positions at 0, so every pending response is durable and none of
            // their positions can be compared against the new files watermark
            self.pending.drain_all(&mut self.flushed);
        } else {
            // get all of the responses whose data has been flushed to disk
            self.pending.get(progress.durable_pos, &mut self.flushed);
        }
        // fill in the durability phases for everything we just released
        //
        // these are intervals of the intent log rather than properties of a query, so they
        // are looked up by the offset each response parked at. `self.flushed` is drained by
        // the shard on every sweep, so everything in it now is newly released. the tuple is
        // (client, query, attempt, span, stamps, response): only a stage-profile build compiles
        // this loop, so a field added to it is caught by the runbook's feature lines alone
        #[cfg(feature = "stage-profile")]
        for (_, _, _, _, stamps, _) in self.flushed.iter_mut() {
            self.storage.fill_durability(stamps);
        }
        // return a ref to our flushed responses
        Ok(&mut self.flushed)
    }

    /// Shutdown this table
    #[instrument(name = "PersistentTable::shutdown", skip_all)]
    pub async fn shutdown(self) -> Result<(), ServerError> {
        // shutdown our storage engine
        self.storage.shutdown().await
    }
}

/// Archive a sorted partition past a record's bound as a base and the pieces its rows continue in
///
/// Cut by its rows' counted bytes at the bound, or at what fills `max_records` records once the
/// partition is too large for that many to hold it at the bound; a record whose archive still
/// passes the bound is halved again while it holds two rows and the records number fewer than
/// `max_records` ([F133](../../../../docs/src/features/bounded-records.md)). `max_records` is at
/// most [`MAX_BASE_RECORDS`], the most an index page names with its pieces packed (O164).
///
/// Returns every record's archived bytes in sort order.
///
/// # Arguments
///
/// * `partition` - The partition
/// * `max_bytes` - The most bytes one record holds
/// * `max_records` - The most records it is written in
fn archive_in_records<T: ShoalSortedTable>(
    partition: SortedPartition<T>,
    max_bytes: usize,
    max_records: usize,
) -> Result<Vec<AlignedVec>, ServerError>
where
    SortedPartition<T>: RkyvSupport + PartitionSupport,
{
    // never more than a page names, nor fewer than two, whoever asked
    let max_records = max_records.clamp(2, MAX_BASE_RECORDS);
    // the bound, or what spreads the partition over the most records it may be written in
    let target = max_bytes.max(partition.size().div_ceil(max_records));
    let mut queue: std::collections::VecDeque<SortedPartition<T>> =
        partition.split_records(target).into();
    let mut records = Vec::with_capacity(queue.len());
    while let Some(piece) = queue.pop_front() {
        let bytes = RkyvSupport::serialize(&piece)?;
        // a piece whose archive passes the bound is halved, while it has two rows to halve and the
        // records stay within the count it may be written in
        let room = records.len() + queue.len() + 2 <= max_records;
        if bytes.len() > target && piece.rows.len() > 1 && room {
            let (low, high) = piece.halve();
            queue.push_front(high);
            queue.push_front(low);
            continue;
        }
        records.push(bytes);
    }
    Ok(records)
}

/// Free an evicted partition: a loaded one past a piece of rows on its shard's freeing task, a piece a poll, and a
/// smaller one or a copy held in place where it is
/// ([O229](../../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
///
/// A deserialized 64 MiB partition's tree held its shard's loop about 30 ms dropped in one call. A copy held in
/// place frees only its read buffers, and a tree of a piece's rows is one piece.
///
/// # Arguments
///
/// * `partition` - The evicted partition
/// * `size` - What its rows were counted at, which the shard's counter has already given up
fn free_evicted<R: ShoalSortedTable + 'static>(partition: MaybeLoaded<SortedPartition<R>>, size: usize)
where
    R::Sort: 'static,
{
    // a loaded tree past a piece's rows is handed over whole, the rest of its partition dropped here
    if let MaybeLoaded::Loaded { mut partition, .. } = partition {
        if partition.rows.len() > crate::server::memory::free_piece_rows() {
            crate::server::memory::free_in_pieces(std::mem::take(&mut partition.rows).into_iter(), size);
        }
    }
}

/// A sorted partition held where it lies, deserialized whole: every record's rows joined in sort
/// order ([F133](../../../../docs/src/features/bounded-records.md))
///
/// # Arguments
///
/// * `read` - The partition's validated records
fn deserialize_resident<R: ShoalSortedTable, B: StableBytes>(
    read: &ValidatedPieces<SortedPartition<R>, B>,
) -> Result<SortedPartition<R>, rkyv::rancor::Error>
where
    SortedPartition<R>: RkyvSupport,
    <SortedPartition<R> as Archive>::Archived:
        rkyv::Deserialize<SortedPartition<R>, Strategy<Pool, rkyv::rancor::Error>>,
{
    // each record deserialized where it lies, then their rows joined
    let mut pieces = Vec::with_capacity(read.pieces().len());
    for piece in read.pieces() {
        // a test may hold this piece's decode on the cpu, as a large deserialization would
        crate::server::faults::stretch_piece_decode();
        pieces.push(SortedPartition::<R>::deserialize(piece.archived())?);
    }
    // never empty, since no held partition is; an empty one is an empty partition
    Ok(SortedPartition::join(pieces).unwrap_or_else(|| SortedPartition::new(0)))
}

/// A partition a get's read produced, deserialized whole: its one record, its folded chain, or
/// every piece's rows joined in sort order, a whole partition validated first and each piece made an
/// archive from the loader's check of it, never validated again
/// ([F133](../../../../docs/src/features/bounded-records.md), O165); or the partition the loader
/// decoded a merge read's pieces into, a step each, taken back as this table's type
/// ([O201](../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call)),
/// or a chain of pieces' pieces and fragments into, each fragment folded over the pieces
/// ([O228](../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
///
/// Pieces handed on undecoded are deserialized in this one call, which a merge over resident rows
/// holds its loop for only when its read was not asked for as a merge: rows written over the archive
/// while its read was in flight.
///
/// # Arguments
///
/// * `read` - What the read produced
fn decode_read<R: ShoalSortedTable + 'static>(read: PartitionRead) -> Result<SortedPartition<R>, rkyv::rancor::Error>
where
    SortedPartition<R>: RkyvSupport,
    <SortedPartition<R> as Archive>::Archived:
        rkyv::Deserialize<SortedPartition<R>, Strategy<Pool, rkyv::rancor::Error>>,
    for<'a> <SortedPartition<R> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    // each record deserialized, then their rows joined
    let mut pieces = Vec::new();
    match read {
        // a whole partition validated here, once
        PartitionRead::Whole(bytes) => {
            let accessed = SortedPartition::<R>::access(&bytes)?;
            pieces.push(SortedPartition::<R>::deserialize(accessed)?);
        }
        // each piece checked by the loader already, read where it lies
        PartitionRead::Pieces(checked) => {
            pieces.reserve(checked.len());
            for piece in checked {
                let archive = ValidatedArchive::<SortedPartition<R>, _>::from_checked(piece)?;
                // a test may hold this piece's decode on the cpu, as a large deserialization would
                crate::server::faults::stretch_piece_decode();
                pieces.push(SortedPartition::<R>::deserialize(archive.archived())?);
            }
        }
        // a merge's pieces or a chain the loader decoded are this table's partition already, or why they are not
        PartitionRead::Decoded(decoded) => {
            return decoded
                .map_err(<rkyv::rancor::Error as rkyv::rancor::Source>::new)?
                .into_partition::<SortedPartition<R>>()
                .ok_or_else(|| {
                    <rkyv::rancor::Error as rkyv::rancor::Source>::new(CheckRefused::of(
                        &"pieces decoded as another partition type",
                    ))
                });
        }
    }
    Ok(SortedPartition::join(pieces).unwrap_or_else(|| SortedPartition::new(0)))
}

/// Whether any record of a sorted partition held in place holds a live row
///
/// # Arguments
///
/// * `read` - The partition's validated records
fn resident_has_live_row<R: ShoalSortedTable, B: StableBytes>(read: &ValidatedPieces<SortedPartition<R>, B>) -> bool
where
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
{
    // a live row in any piece is a live row of the partition
    read.pieces()
        .iter()
        .any(|piece| piece.archived().live_row_values().next().is_some())
}

impl<T: ShoalSortedTable + RkyvSupport> IntentReadSupport<T> for SortedPartition<T>
where
    <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
    <T::Sort as Archive>::Archived: rkyv::Deserialize<T::Sort, Strategy<Pool, rkyv::rancor::Error>>,
    <T::UpdateData as Archive>::Archived:
        rkyv::Deserialize<T::UpdateData, Strategy<Pool, rkyv::rancor::Error>>,
    <<T as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
    for<'a> <<T as ShoalTableSupport>::UpdateData as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    for<'a> <<T as ShoalSortedTable>::Sort as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    for<'a> <T as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    /// A partition with no rows at all
    fn erased(key: u64) -> Self {
        SortedPartition::new(key)
    }

    /// Validate and deserialize a partition archived whole
    ///
    /// # Arguments
    ///
    /// * `bytes` - The partition's archived bytes
    fn decode(bytes: &[u8]) -> Result<Self, ServerError> {
        Ok(<Self as RkyvSupport>::deserialize(<Self as RkyvSupport>::access(bytes)?)?)
    }

    /// Join the next record of a partition in pieces onto those joined so far, its size counted from
    /// its own rows as it goes
    /// ([O201](../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
    ///
    /// # Arguments
    ///
    /// * `joined` - The records joined so far, none for the first
    /// * `later` - The next record, every row past theirs
    fn join_piece(joined: Option<Self>, later: Self) -> Result<Self, ServerError> {
        // appended at the tree's right edge, never a walk of what came before
        Ok(SortedPartition::append_piece(joined, later))
    }

    /// Fold a fragment over a partition the loader joined from its pieces, its size counted from the fragment's
    /// rows as it goes
    /// ([O228](../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
    ///
    /// # Arguments
    ///
    /// * `joined` - The partition its pieces were joined into, and the fragments before this one folded over
    /// * `fragment` - The next fragment, newer than all of it
    fn fold_decoded(mut joined: Self, fragment: Self) -> Result<Self, ServerError> {
        // each of the fragment's rows folded in, never a walk of the copy
        joined.fold_counted(fragment);
        Ok(joined)
    }

    /// Build a fragment from inserts and deletes, handing back a batch holding an update, or one
    /// whose fragment would count past a record's bound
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
        // an update changes a row the fragment does not have, and a conditional write is judged
        // against one, so a batch holding either is merged whole
        // ([F68](../../../../docs/src/features/conditional-writes.md)), a bounded one too (item 378)
        //
        // a named insert or delete is the blind write its plain twin is, its name judged at apply already, so
        // a cluster past wire 26 keeps its blind fragments (item 453)
        if intents.iter().any(|intent| {
            matches!(
                intent,
                SortedIntents::Update(_)
                    | SortedIntents::Conditional(_)
                    | SortedIntents::Bounded { .. }
                    | SortedIntents::BoundedConditional { .. }
                    | SortedIntents::Named {
                        named: NamedSortedIntent::Update { .. } | NamedSortedIntent::Conditional { .. }
                    }
            )
        }) {
            return Err(intents);
        }
        // a batch whose rows and tombstones count past a record's bound is merged whole, written in
        // the bounded records a merge cuts a partition into, so no fragment is a record past the
        // bound a reader verifies and folds in one step (F133); counted before anything is built,
        // as a partition counts each entry, its node's share left out
        let slot = std::mem::size_of::<(T::Sort, MaybeRow<T>)>();
        let mut counted = 0usize;
        for intent in &intents {
            counted = counted.saturating_add(match intent {
                SortedIntents::Insert(row)
                | SortedIntents::Named {
                    named: NamedSortedIntent::Insert(row),
                } => {
                    slot + SortedPartition::<T>::key_heap(&row.get_sort())
                        + SortedPartition::<T>::row_heap(row)
                }
                SortedIntents::Delete { sort_key, .. }
                | SortedIntents::Named {
                    named: NamedSortedIntent::Delete { sort_key, .. },
                } => slot + SortedPartition::<T>::key_heap(sort_key),
                SortedIntents::Update(_)
                | SortedIntents::Conditional(_)
                | SortedIntents::Bounded { .. }
                | SortedIntents::BoundedConditional { .. }
                | SortedIntents::Named { .. } => 0,
            });
            if counted > max_bytes {
                return Err(intents);
            }
        }
        // the rows the batch wrote, and a tombstone for each it deleted, in commit order
        let mut fragment = SortedPartition::new(key);
        for intent in intents {
            match intent {
                SortedIntents::Insert(row)
                | SortedIntents::Named {
                    named: NamedSortedIntent::Insert(row),
                } => {
                    fragment.insert(row);
                }
                SortedIntents::Delete { sort_key, .. }
                | SortedIntents::Named {
                    named: NamedSortedIntent::Delete { sort_key, .. },
                } => {
                    fragment.tombstone(&sort_key);
                }
                SortedIntents::Update(_)
                | SortedIntents::Conditional(_)
                | SortedIntents::Bounded { .. }
                | SortedIntents::BoundedConditional { .. }
                | SortedIntents::Named { .. } => {
                    unreachable!("a batch with an update or a condition was handed back")
                }
            }
        }
        Ok(fragment)
    }

    /// Fold a fragment over this partition
    ///
    /// # Arguments
    ///
    /// * `fragment` - The fragment
    fn fold(&mut self, fragment: Self) {
        self.fold_fragment(fragment);
    }

    /// Fold every record after this partition's base over it in one pass, its rows walked once for
    /// them all ([item 474](../../../../docs/src/appendix/resolved/pieces-folded-in-one-pass.md))
    ///
    /// # Arguments
    ///
    /// * `later` - Its pieces in sort order, then its fragments oldest first
    fn fold_all(&mut self, later: Vec<Self>) {
        self.fold_fragments(later);
    }

    /// A sorted partition is cut into records once it passes a record's bound
    const CUTS_RECORDS: bool = true;

    /// Archive this partition as one record, or as a base and the pieces its rows continue in once
    /// its archive passes a record's bound
    /// ([F133](../../../../docs/src/features/bounded-records.md))
    ///
    /// # Arguments
    ///
    /// * `max_bytes` - The most bytes one record holds
    /// * `max_records` - The most records it is written in, which its map allows (O164)
    fn into_records(self, max_bytes: usize, max_records: usize) -> Result<Vec<AlignedVec>, ServerError> {
        // a partition its count holds near the bound is archived whole first, and kept whole if its
        // archive fits; one counting far past it is cut without that serialize spent
        if self.size() <= max_bytes.saturating_mul(2) || self.rows.len() <= 1 {
            let whole = RkyvSupport::serialize(&self)?;
            if whole.len() <= max_bytes || self.rows.len() <= 1 {
                return Ok(vec![whole]);
            }
        }
        archive_in_records(self, max_bytes, max_records)
    }

    /// Judge the records a snapshot carries under one key as a base and its pieces: each holds a row,
    /// and every row of each sorts after every row of the record before it, as a merge's cut makes
    /// them and a join or a scan in place reads them
    /// ([O166](../../../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record))
    ///
    /// Each record's first and last archived sort key are compared, which archive as they order, so
    /// nothing is deserialized.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key, which a refusal names
    /// * `records` - Its records in the order the file carries them, each validated
    fn check_pieces(key: u64, records: &[&<Self as Archive>::Archived]) -> Result<(), ServerError> {
        // a whole partition is one record, judged as it always was
        if records.len() <= 1 {
            return Ok(());
        }
        let mut last_before: Option<&<T::Sort as Archive>::Archived> = None;
        for (at, record) in records.iter().enumerate() {
            // every record of a partition in pieces holds a row, the base among them
            let (Some(first), Some(last)) = (record.rows.keys().next(), record.rows.keys().last()) else {
                return Err(ServerError::GlommioGeneric(format!(
                    "the snapshot carries record {at} of partition {key:016x}'s {} with no row",
                    records.len()
                )));
            };
            // and its rows begin past the last row of the record before it
            if let Some(before) = last_before {
                if first <= before {
                    return Err(ServerError::GlommioGeneric(format!(
                        "the snapshot carries record {at} of partition {key:016x}'s {} with a row at or before the record before it",
                        records.len()
                    )));
                }
            }
            last_before = Some(last);
        }
        Ok(())
    }

    /// A sorted partition's live rows, every row it holds but a tombstone, which its archive map's slot
    /// keeps once its gate allows
    /// ([O203](../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    fn live_rows(&self) -> Option<u32> {
        // counted as a walk of it counts them, a tombstone left out; a count no slot names is none
        let live = self.rows.values().filter(|row| matches!(row, MaybeRow::Row(_))).count();
        u32::try_from(live).ok()
    }

    /// One archived record's live rows, as a walk's fold counts them (O203)
    ///
    /// # Arguments
    ///
    /// * `archived` - The record, validated
    fn archived_rows(archived: &<Self as Archive>::Archived) -> Option<u32> {
        // every row of it but a tombstone, which no merge writes
        u32::try_from(archived.live_row_values().count()).ok()
    }

    /// One record's live rows, validated from its bytes as a decode of it would be (O203)
    ///
    /// # Arguments
    ///
    /// * `bytes` - The record's payload, at an archive's alignment
    fn record_rows(bytes: &[u8]) -> Result<Option<u32>, ServerError> {
        // checked as its archive, then counted as an archived record is
        Ok(Self::archived_rows(<Self as RkyvSupport>::access(bytes)?))
    }

    /// The intent type to use
    type Intent = SortedIntents<T>;

    /// A write lands at its row's sort key, and each piece of a partition in pieces holds the rows from its
    /// first sort key up to the next piece's
    /// ([O167](../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
    type Place = T::Sort;

    /// The sort key an intent writes at: every sorted intent writes one row
    ///
    /// # Arguments
    ///
    /// * `intent` - The intent
    fn place_of(intent: &Self::Intent) -> Option<Self::Place> {
        Some(match intent {
            // an insert writes its row's sort key
            SortedIntents::Insert(row) => row.get_sort(),
            // a delete and an update name theirs
            SortedIntents::Delete { sort_key, .. } => sort_key.clone(),
            SortedIntents::Update(update) => update.sort_key.clone(),
            // a conditional write judges and writes the row at its write's key alone
            SortedIntents::Conditional(conditional) => conditional.write.sort_key(),
            // a bounded update or conditional write is the same, held to a bound (item 378)
            SortedIntents::Bounded { bounded } => bounded.update.sort_key.clone(),
            SortedIntents::BoundedConditional { bounded } => bounded.conditional.write.sort_key(),
            // and a named write its plain twin's (item 453)
            SortedIntents::Named { named } => match named {
                NamedSortedIntent::Insert(row) => row.get_sort(),
                NamedSortedIntent::Delete { sort_key, .. } => sort_key.clone(),
                NamedSortedIntent::Update { update, .. } => update.sort_key.clone(),
                NamedSortedIntent::Conditional { conditional, .. } => conditional.write.sort_key(),
            },
        })
    }

    /// A record's first sort key, the record validated and that key alone deserialized
    ///
    /// # Arguments
    ///
    /// * `record` - The record's archived bytes, its checksum verified
    fn first_place(record: &[u8]) -> Result<Option<Self::Place>, ServerError> {
        // validated as a partition, its keys archived as they order
        let archived = <Self as RkyvSupport>::access(record)?;
        match archived.rows.keys().next() {
            // the first key read out of its archive
            Some(first) => Ok(Some(rkyv::deserialize::<T::Sort, rkyv::rancor::Error>(first)?)),
            // a record with no row has no first key
            None => Ok(None),
        }
    }

    /// Every sort key this partition holds a row or a tombstone at, ascending
    fn places(&self) -> Vec<Self::Place> {
        // the tree's keys in order
        self.rows.keys().cloned().collect()
    }

    /// Cut this partition at sort keys, moving no row
    ///
    /// # Arguments
    ///
    /// * `cuts` - The keys to cut at, ascending and distinct
    fn split_at_places(self, cuts: &[Self::Place]) -> Vec<Self> {
        self.split_at_keys(cuts)
    }

    /// Name the partitions an intent needs loaded before it can be replayed
    ///
    /// # Arguments
    ///
    /// * `read` - The intent to name the partitions of
    /// * `to_load` - The set of partition keys to add to
    fn scan_keys(read: &ReadResult, to_load: &mut HashSet<u64>) -> Result<(), ServerError> {
        // access our data
        let intent = SortedIntents::<T>::access(read)?;
        // only an update needs its base row to already be there
        match intent {
            // we don't need to load inserts or deletes to replay its intent
            ArchivedSortedIntents::Insert(_) | ArchivedSortedIntents::Delete { .. } => (),
            // we need the data loaded in order to update it
            ArchivedSortedIntents::Update(update) => {
                to_load.insert(update.partition_key.to_native());
            }
            // a condition is judged against the row, so the row has to be there to judge
            ArchivedSortedIntents::Conditional(conditional) => {
                to_load.insert(conditional.partition_key());
            }
            // a bounded write is judged against its row too (item 378)
            ArchivedSortedIntents::BoundedConditional { bounded } => {
                to_load.insert(bounded.conditional.partition_key());
            }
            ArchivedSortedIntents::Bounded { bounded } => {
                to_load.insert(bounded.update.partition_key.to_native());
            }
            // a named write as its plain twin: an update or a conditional is judged against its row (item 453)
            ArchivedSortedIntents::Named { named } => match &**named {
                ArchivedNamedSortedIntent::Insert(_) | ArchivedNamedSortedIntent::Delete { .. } => (),
                ArchivedNamedSortedIntent::Update { update, .. } => {
                    to_load.insert(update.partition_key.to_native());
                }
                ArchivedNamedSortedIntent::Conditional { conditional, .. } => {
                    to_load.insert(conditional.partition_key());
                }
            },
        }
        Ok(())
    }

    /// Load a intent from a read and insert it into our map
    ///
    /// # Arguments
    ///
    /// * `read` - The archived intent to load
    /// * `generation` - The generation to load these intents as
    /// * `partitions` - The map to load our intents into
    /// * `memory_usage` - The total memory usage of of this shard
    /// * `stats` - The counts of what this recovery has discarded
    fn replay(
        read: &ReadResult,
        generation: u64,
        partitions: &mut ResidentPartitions<MaybeLoaded<Self>>,
        memory_usage: &mut Arc<RefCell<usize>>,
        stats: &mut RecoveryStats,
        order: Option<&crate::server::tables::storage::fs::order_index::OrderIndex>,
    ) -> Result<(), ServerError> {
        // a sorted table declares no order, so it keeps no index
        let _ = order;
        // access our data
        let archived = SortedIntents::<T>::access(read)?;
        // deserialize it, since every intent is read into rows or keys anyway
        let intent = rkyv::deserialize::<SortedIntents<T>, rkyv::rancor::Error>(archived)?;
        // and add it to our map
        Self::replay_intent(intent, generation, partitions, memory_usage, stats)
    }

    /// Apply an intent to this partition
    ///
    /// # Arguments
    ///
    /// * `intent` - The intent to apply to this partition
    /// * `stats` - The counts of what this compaction has discarded
    fn apply_intents(
        loaded: &mut HashMap<u64, Self>,
        key: u64,
        intents: Vec<Self::Intent>,
        stats: &mut RecoveryStats,
    ) -> ShouldPrune {
        // get this partitions current data or start with an empty one
        let entry = loaded.entry(key).or_insert_with(|| Self::new(key));
        // a delete here removes a row outright rather than tombstoning it, so without
        // remembering which rows this batch deleted an update that correctly lost its
        // row to one of them looks exactly like an update whose insert we lost
        let mut deleted_here = BTreeSet::new();
        // apply each intent to this partition
        for intent in intents {
            // a conditional write is judged against the partition as this fold has left it,
            // which is the state it was judged against at apply, and only a write whose
            // condition held is folded, as the plain write it guarded
            // ([F68](../../../../docs/src/features/conditional-writes.md)); a bounded update keeps
            // the bound it carried, which it is judged against again below (item 378)
            let (intent, bound) = intent.unbounded();
            let intent = match intent {
                SortedIntents::Conditional(conditional) => {
                    // the partition being folded is whole, so a row it lacks does not exist
                    let sort = conditional.write.sort_key();
                    // a refused write changed nothing, so it is not folded
                    if entry.judge_whole(&sort, &conditional.condition).is_err() {
                        continue;
                    }
                    SortedIntents::guarded_intent(conditional.write)
                }
                plain => plain,
            };
            match intent {
                // a conditional, bounded or named write was made plain above
                SortedIntents::Conditional(_)
                | SortedIntents::Bounded { .. }
                | SortedIntents::BoundedConditional { .. }
                | SortedIntents::Named { .. } => {
                    unreachable!("a conditional, bounded or named intent was made plain")
                }
                SortedIntents::Insert(row) => {
                    // this row is live again, so a later miss on it is not a delete
                    deleted_here.remove(&row.get_sort());
                    entry.insert(row);
                }
                SortedIntents::Delete { sort_key, .. } => {
                    // truly remove during compaction - no tombstone needed since
                    // the new archive won't contain the deleted row
                    entry.rows.remove(&sort_key);
                    // remember that this batch is what took this row
                    deleted_here.insert(sort_key);
                }
                SortedIntents::Update(update) => {
                    // the update this plain intent applies
                    let mut update = update.into_query();
                    // an update past the bound it carried was refused at apply, as it is here, so it
                    // is not folded; a row that cannot be measured was refused at apply too (item 378)
                    match grows(entry, &mut update, bound) {
                        Ok(false) => (),
                        Ok(true) => continue,
                        Err(error) => {
                            tracing::warn!("Skipping an update to partition {key} whose row cannot be measured: {error}");
                            continue;
                        }
                    }
                    // apply this update, and work out what a miss meant if it missed
                    if entry.update(&update).is_none() {
                        if deleted_here.contains(&update.sort_key) {
                            // a delete in this batch took this row, so this costs nothing
                            stats.updates_after_delete += 1;
                        } else {
                            tracing::warn!(
                                "Skipping update intent for missing row in partition {key}"
                            );
                            // this rows insert is gone, so this update is data we lost
                            stats.orphaned_updates += 1;
                        }
                    }
                }
            }
        }
        // if our entry is empty then prune this partition
        if entry.is_empty() {
            // This partition is empty so prune it
            ShouldPrune::Yes
        } else {
            // This partition is not empty so don't prune it
            ShouldPrune::No
        }
    }

    /// Get the partition key for a specific intent
    fn partition_key_and_intent(read: &ReadResult) -> Result<(u64, SortedIntents<T>), ServerError> {
        // try to deserialize this row from our intent log
        let archived = unsafe { rkyv::access_unchecked::<ArchivedSortedIntents<T>>(&read[..]) };
        // deserialize this intent
        let intent = rkyv::deserialize::<SortedIntents<T>, rkyv::rancor::Error>(archived)?;
        // get this intent entries partition key
        let partition_key = intent.partition_key();
        Ok((partition_key, intent))
    }

    /// Get the partition key for an intent that arrived as bytes, validating them first
    fn partition_key_and_intent_checked(
        bytes: &[u8],
    ) -> Result<(u64, SortedIntents<T>), ServerError>
    where
        for<'a> ArchivedSortedIntents<T>: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // an archive is accessed at its alignment, which a command's payload does not promise
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);
        // validated, since the bytes crossed a process boundary
        let archived = <Self::Intent as RkyvSupport>::access(&aligned)?;
        let intent = rkyv::deserialize::<SortedIntents<T>, rkyv::rancor::Error>(archived)?;
        let partition_key = intent.partition_key();
        Ok((partition_key, intent))
    }
}

impl<T: ShoalSortedTable + RkyvSupport> SortedPartition<T>
where
    <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
    <T::Sort as Archive>::Archived: rkyv::Deserialize<T::Sort, Strategy<Pool, rkyv::rancor::Error>>,
    <T::UpdateData as Archive>::Archived:
        rkyv::Deserialize<T::UpdateData, Strategy<Pool, rkyv::rancor::Error>>,
    <<T as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
    for<'a> <<T as ShoalTableSupport>::UpdateData as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    for<'a> <<T as ShoalSortedTable>::Sort as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    for<'a> <T as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    /// Replay one deserialized intent into a map of partitions
    ///
    /// # Arguments
    ///
    /// * `intent` - The intent to replay
    /// * `generation` - The generation to load these intents as
    /// * `partitions` - The map to load our intents into
    /// * `memory_usage` - The total memory usage of of this shard
    /// * `stats` - The counts of what this recovery has discarded
    fn replay_intent(
        intent: SortedIntents<T>,
        generation: u64,
        partitions: &mut ResidentPartitions<MaybeLoaded<Self>>,
        memory_usage: &mut Arc<RefCell<usize>>,
        stats: &mut RecoveryStats,
    ) -> Result<(), ServerError> {
        // add this intent to our btreemap
        let diff = match intent {
            SortedIntents::Insert(row) => {
                // get the partition key for this row
                let partition_key = row.get_partition_key();
                // apply this intent to the target partition
                let entry =
                    partitions
                        .entry(partition_key)
                        .or_insert_with(|| MaybeLoaded::Loaded {
                            partition: Box::new(SortedPartition::new(partition_key)),
                            generation,
                        });
                match entry {
                    MaybeLoaded::Loaded {
                        partition,
                        generation: partition_gen,
                    } => {
                        // update this loaded partitions generation
                        *partition_gen = generation;
                        // insert this new row
                        let (diff, _) = partition.insert(row);
                        // return the change in memory usage
                        diff
                    }
                    MaybeLoaded::Accessible(read) => {
                        // every record of this partition's data, joined (F133)
                        // deserialize our partition so we can insert this row
                        let mut partition = deserialize_resident(read)?;
                        // partitions that come from reads never have to go back to disk
                        partition.check_disk = false;
                        //  insert this new row
                        let (diff, _) = partition.insert(row);
                        // update this partition entry
                        *entry = MaybeLoaded::Loaded {
                            partition: Box::new(partition),
                            generation,
                        };
                        // return the change in memory usage
                        diff
                    }
                }
            }
            SortedIntents::Delete {
                partition_key,
                sort_key,
            } => {
                // get or create the partition so the tombstone is preserved
                // even if the archive data hasn't been loaded yet
                let entry =
                    partitions
                        .entry(partition_key)
                        .or_insert_with(|| MaybeLoaded::Loaded {
                            partition: Box::new(SortedPartition::new(partition_key)),
                            generation,
                        });
                match entry {
                    MaybeLoaded::Loaded {
                        partition,
                        generation: partition_gen,
                    } => {
                        // update this loaded partitions generation
                        *partition_gen = generation;
                        // insert a tombstone unconditionally so it overlays disk data later
                        partition.tombstone(&sort_key)
                    }
                    MaybeLoaded::Accessible(read) => {
                        // every record of this partition's data, joined (F133)
                        // deserialize our partition so we can tombstone this row
                        let mut partition = deserialize_resident(read)?;
                        // partitions that come from reads never have to go back to disk
                        partition.check_disk = false;
                        // insert a tombstone unconditionally so it overlays disk data later
                        let diff = partition.tombstone(&sort_key);
                        // update this partition entry
                        *entry = MaybeLoaded::Loaded {
                            partition: Box::new(partition),
                            generation,
                        };
                        // return the change in memory usage
                        diff
                    }
                }
            }
            SortedIntents::Update(update) => {
                // the update this plain intent applies
                let update = update.into_query();
                // try to get the partition containing our target row
                let entry =
                    partitions
                        .entry(update.partition_key)
                        .or_insert_with(|| MaybeLoaded::Loaded {
                            partition: Box::new(SortedPartition::new(update.partition_key)),
                            generation,
                        });
                match entry {
                    MaybeLoaded::Loaded {
                        partition,
                        generation: partition_gen,
                    } => {
                        // update this loaded partitions generation
                        *partition_gen = generation;
                        // apply the update to the target row
                        replay_update(partition, &update, stats)
                    }
                    MaybeLoaded::Accessible(read) => {
                        // every record of this partition's data, joined (F133)
                        // deserialize our partition so we can update this row
                        let mut partition = deserialize_resident(read)?;
                        // partitions that come from reads never have to go back to disk
                        partition.check_disk = false;
                        // apply the update to the target row
                        let diff = replay_update(&mut partition, &update, stats);
                        // update this partition entry
                        *entry = MaybeLoaded::Loaded {
                            partition: Box::new(partition),
                            generation,
                        };
                        diff
                    }
                }
            }
            SortedIntents::Conditional(conditional) => {
                // get the keys of the row this write is to
                let key = conditional.partition_key();
                let sort = conditional.write.sort_key();
                // judge the condition against the row as the replay so far left it, every
                // partition a condition names having been read before the replay began
                let judged = match partitions.get(&key) {
                    Some(MaybeLoaded::Loaded { partition, .. }) => partition
                        .judge(&sort, &conditional.condition)
                        .unwrap_or_else(|| conditional.condition.judge(None)),
                    Some(MaybeLoaded::Accessible(read)) => {
                        deserialize_resident(read)?
                            .judge_whole(&sort, &conditional.condition)
                    }
                    None => conditional.condition.judge(None),
                };
                // a write whose condition held is replayed as the plain write it guarded
                if judged.is_ok() {
                    let guarded = SortedIntents::guarded_intent(conditional.write);
                    return Self::replay_intent(
                        guarded,
                        generation,
                        partitions,
                        memory_usage,
                        stats,
                    );
                }
                // and a refused one changed nothing
                0
            }
            SortedIntents::BoundedConditional { bounded } => {
                let BoundedSortedConditional { conditional, bound } = bounded;
                // get the keys of the row this write is to
                let key = conditional.partition_key();
                let sort = conditional.write.sort_key();
                // judge the condition against the row as the replay so far left it
                let judged = match partitions.get(&key) {
                    Some(MaybeLoaded::Loaded { partition, .. }) => partition
                        .judge(&sort, &conditional.condition)
                        .unwrap_or_else(|| conditional.condition.judge(None)),
                    Some(MaybeLoaded::Accessible(read)) => {
                        deserialize_resident(read)?
                            .judge_whole(&sort, &conditional.condition)
                    }
                    None => conditional.condition.judge(None),
                };
                // a write whose condition held is replayed as the write it guarded, an update held to
                // the bound it carried (item 378)
                if judged.is_ok() {
                    let guarded = match conditional.write {
                        SortedWriteIntent::Update(update) => SortedIntents::Bounded {
                            bounded: BoundedSortedUpdate { update, bound },
                        },
                        write => SortedIntents::guarded_intent(write),
                    };
                    return Self::replay_intent(guarded, generation, partitions, memory_usage, stats);
                }
                // and a refused one changed nothing
                0
            }
            SortedIntents::Bounded { bounded } => {
                let BoundedSortedUpdate { update, bound } = bounded;
                let mut update = update.into_query();
                // judged against the bound it carried on the row as the replay so far left it, as it
                // was at apply, and replayed as the plain update only if it was applied (item 378)
                let grows = match partitions.get_mut(&update.partition_key) {
                    Some(MaybeLoaded::Loaded { partition, .. }) => partition.grows_past(&mut update, bound)?,
                    Some(MaybeLoaded::Accessible(read)) => deserialize_resident(read)?.grows_past(&mut update, bound)?,
                    None => false,
                };
                if !grows {
                    let plain = SortedIntents::update(update);
                    return Self::replay_intent(plain, generation, partitions, memory_usage, stats);
                }
                // and a refused one changed nothing
                0
            }
            // a named write replays as its plain twin, held to the bound it carried: its name was judged at
            // apply, and a refused one never reached this log's archive (item 453)
            SortedIntents::Named { named } => {
                let plain = match named {
                    NamedSortedIntent::Insert(row) => SortedIntents::Insert(row),
                    NamedSortedIntent::Delete { partition_key, sort_key, .. } => {
                        SortedIntents::delete(partition_key, sort_key)
                    }
                    NamedSortedIntent::Update { update, bound } => SortedIntents::Bounded {
                        bounded: BoundedSortedUpdate {
                            update: SortedUpdateIntent::of(update),
                            bound,
                        },
                    },
                    NamedSortedIntent::Conditional { conditional, bound } => SortedIntents::BoundedConditional {
                        bounded: BoundedSortedConditional {
                            conditional: SortedConditionalIntent::of(conditional),
                            bound,
                        },
                    },
                };
                return Self::replay_intent(plain, generation, partitions, memory_usage, stats);
            }
        };
        // do a saturating add on our memory usage
        let new_size = memory_usage.borrow().saturating_add_signed(diff);
        // adjust our memory usage correctly
        *memory_usage.borrow_mut() = new_size;
        Ok(())
    }
}
