//! An unsorted table in Shoal where each partition contains a single row

use glommio::io::ReadResult;
use glommio::TaskQueueHandle;
use kanal::{AsyncReceiver, AsyncSender};
use rkyv::bytecheck::CheckBytes;
use rkyv::de::Pool;
use rkyv::rancor::Strategy;
use rkyv::ser::allocator::ArenaHandle;
use rkyv::ser::sharing::Share;
use rkyv::util::AlignedVec;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::{Archive, Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::{hash_map, BTreeMap, HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;
use tracing::Span;
use tracing::{event, instrument, Level};
use uuid::Uuid;

use crate::server::database::ShoalDatabase;
use crate::server::messages::{Answer, LoadedPartition, QueryMetadata, SealReply, ServerMsg};
use crate::server::replication::digest::{hash_partition, PartitionDigest, PendingDigest};
use crate::server::replication::{CommandResult, ResultKind};
use crate::server::stage_profile::{StageOp, StageStamps};
use crate::server::tables::partitions::{filter_set_for, UnsortedPartition};
use crate::server::tables::partitions::PartitionRead;
use crate::server::tables::PartitionBytes;
use crate::server::step_clock::CaptureClock;
use crate::server::tables::walk::{
    aligned, encode_batch, Captured, EncodeBatch, EncodeFit, EncodeTook, Folded, Look, PendingWalk, StepCopy,
    StepSerializer, WalkBounds, WalkPart,
};
use crate::server::tables::sizes::{self, ResidentKey, ResidentSize};
use crate::server::tables::ResidentPartitions;
use crate::server::tables::persistent::{
    adjust_memory_usage, open, read_not_asked, refuse, shed, storage_write, unreadable, ApplyStep,
    ParkedQueries, Parking, RowSink,
};
use crate::server::tables::persistent::{
    apply_failure, corrupt_archive, eviction_totals, settle_resident_read, ParkKey, PartitionLoad,
    PendingGets, PendingTotal,
};
use crate::server::tables::persistent::order;
use crate::server::tables::storage::{LogFault, StorageSupport};
use crate::server::{Conf, ServerError};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::stats::{CapturePart, WriteShedCause};
use crate::shared::protocol::peer::Command;
use crate::shared::key_names::{KeyEncodings, KeyNamesSupport};
use crate::server::shard::inbox::{LoadLevel, QueueLevel};
use crate::server::tables::walk::spec::HeldSpec;
use crate::shared::queries::{
    ArchivedUnsortedWrite, ConditionRefusal, UnsortedAggregate, UnsortedConditional, UnsortedExists, UnsortedGet, UnsortedQuery,
    UnsortedUpdate, UnsortedWrite, WriteCondition,
};
use crate::shared::responses::{Response, ResponseAction, ResponseError};
use crate::shared::traits::{
    RkyvSupport, ShoalProjection, ShoalTableSupport, ShoalUnsortedTable, TableNameSupport, TableRowFormat,
};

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

/// A committed write a declared table refuses by name, the same on every copy and kept out of every
/// archive ([F164](../../../../docs/src/features/order-index-at-apply.md))
///
/// # Arguments
///
/// * `refusal` - Why it is refused
pub(super) fn refused_by(refusal: ConditionRefusal) -> ApplyStep {
    ApplyStep::Done(CommandResult {
        kind: ResultKind::Refused(refusal),
        ok: false,
    })
}

/// A standalone write a declared table refuses by name, answered at once with nothing logged (F164)
///
/// # Arguments
///
/// * `meta` - The write's metadata
/// * `refusal` - Why it is refused
pub(super) fn refused_write<P>(meta: QueryMetadata, refusal: ConditionRefusal) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
    let response = Response {
        id: meta.id,
        index: meta.index,
        data: ResponseAction::Refused(refusal),
        end: meta.end,
    };
    Some((meta.client, meta.id, meta.stamps, response))
}
use crate::storage::{
    link_released, FullArchiveMap, IntentReadSupport, LoaderMsg, Loaders, PendingResponse,
    RecoveryStats, ShouldPrune,
};
use crate::tables::partitions::{ArchivedMaybeRow, Bounded, MaybeLoaded, MaybeRow, ValidatedArchive};

/// The different types of entries in a shoal intent log
///
/// Every form a build before item 453 logged keeps its bytes: its payloads are the intent-only structs below,
/// whose fields are what the query structs' were then, and `queries_and_intents_archive_to_frozen_bytes` holds
/// them. A write's key's name rides only [`UnsortedIntents::Named`], appended
/// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
#[derive(Debug, Archive, Serialize, Deserialize)]
#[repr(u8)]
pub enum UnsortedIntents<T: ShoalUnsortedTable + RkyvSupport> {
    Insert(T),
    Delete {
        partition_key: u64,
        /// What the deleted key is named by beside its identity, nothing for a table that declares no
        /// order: a replicated delete's every copy holds the row it deletes to the key it names
        /// ([item 441](../../../../docs/src/appendix/resolved/key-named-beside-its-identity.md))
        names: T::KeyNames,
    },
    Update(UnsortedUpdateIntent<T>),
    /// A write applied only if its condition holds, judged where it is applied
    ///
    /// Only a tablet group's log carries one: a replicated write is judged at apply, so the
    /// condition rides the command. A standalone table judges the condition before it commits
    /// and logs the plain write it decided on, so its intent log never holds one
    /// ([F68](../../../../docs/src/features/conditional-writes.md)). Appended, since rkyv
    /// derives this enum's encoding from its order.
    Conditional(UnsortedConditionalIntent<T>),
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
        bounded: BoundedUnsortedUpdate<T>,
    },
    /// A conditional write held to a row bound as [`UnsortedIntents::Bounded`] is, which applies to it if
    /// its write is an update (item 378). Appended, its payload boxed.
    BoundedConditional {
        /// The conditional write and the bound it carries
        #[rkyv(with = rkyv::with::AsBox)]
        bounded: BoundedUnsortedConditional<T>,
    },
    /// A write of a table that declares no order whose key is named beside its identity, which every copy
    /// holds the partition's live row to at apply: an insert of another key's partition, and a delete or an
    /// update of another key's row, is refused `KeyCollision` alike on every copy, and an update carries its
    /// row bound too ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// Only a tablet group's log carries one, once its cluster has activated
    /// [`KEY_NAMED_WIRE_VERSION`](crate::shared::protocol::KEY_NAMED_WIRE_VERSION), since a build before it
    /// reads none. A declared table's plain intents name their keys already, and a standalone table judges a
    /// write before it commits and logs the plain intent it decided on. Appended, its payload boxed.
    Named {
        /// The write, its key's name and its update's bound
        #[rkyv(with = rkyv::with::AsBox)]
        named: NamedUnsortedIntent<T>,
    },
}

/// An update as a plain intent carries it: its fields what an update query's were before item 453, so a log
/// written before it reads the same
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub struct UnsortedUpdateIntent<T: ShoalUnsortedTable + RkyvSupport> {
    /// The key to the partition to update data in
    pub partition_key: u64,
    /// The updates to apply
    pub update: T::UpdateData,
    /// What its key is named by, nothing for a table that declares no order (item 441)
    pub names: T::KeyNames,
}

impl<T: ShoalUnsortedTable> UnsortedUpdateIntent<T> {
    /// The plain intent of an update query
    ///
    /// # Arguments
    ///
    /// * `update` - The update query
    #[must_use]
    pub fn of(update: UnsortedUpdate<T>) -> Self {
        // the names the table's plain intents carry of the query's
        let names = T::KeyNames::from_query(&update.names);
        UnsortedUpdateIntent {
            partition_key: update.partition_key,
            update: update.update,
            names,
        }
    }

    /// The update query this plain intent applies, named as its plain intent names it: by nothing for a
    /// table that declares no order, which is judged by nothing
    #[must_use]
    pub fn into_query(self) -> UnsortedUpdate<T> {
        // the names a declared table's plain intent carries, none for any other's
        let names = self.names.judged().cloned().unwrap_or_default();
        UnsortedUpdate {
            partition_key: self.partition_key,
            update: self.update,
            names,
        }
    }
}

/// The write a condition guards as a plain intent carries it, its arms what a conditional query's were before
/// item 453
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub enum UnsortedWriteIntent<T: ShoalUnsortedTable + RkyvSupport> {
    /// Insert a row, replacing whatever row is stored under its key
    Insert {
        /// The key of the partition to insert into, hashed as the row's own key is
        key: u64,
        /// The row to insert
        row: T,
    },
    /// Delete the row stored under a key
    Delete {
        /// The key of the partition to delete
        partition_key: u64,
        /// What its key is named by, nothing for a table that declares no order (item 441)
        names: T::KeyNames,
    },
    /// Update the row stored under a key
    Update(UnsortedUpdateIntent<T>),
}

impl<T: ShoalUnsortedTable> UnsortedWriteIntent<T> {
    /// The plain intent of a guarded write
    ///
    /// # Arguments
    ///
    /// * `write` - The write a conditional query guards
    #[must_use]
    pub fn of(write: UnsortedWrite<T>) -> Self {
        // each arm as its plain intent carries it
        match write {
            UnsortedWrite::Insert { key, row } => UnsortedWriteIntent::Insert { key, row },
            UnsortedWrite::Delete { partition_key, names } => UnsortedWriteIntent::Delete {
                partition_key,
                names: T::KeyNames::from_query(&names),
            },
            UnsortedWrite::Update(update) => UnsortedWriteIntent::Update(UnsortedUpdateIntent::of(update)),
        }
    }

    /// The guarded write this plain intent applies, named as its plain intent names it
    #[must_use]
    pub fn into_query(self) -> UnsortedWrite<T> {
        // each arm as a query carries it
        match self {
            UnsortedWriteIntent::Insert { key, row } => UnsortedWrite::Insert { key, row },
            UnsortedWriteIntent::Delete { partition_key, names } => UnsortedWrite::Delete {
                partition_key,
                names: names.judged().cloned().unwrap_or_default(),
            },
            UnsortedWriteIntent::Update(update) => UnsortedWrite::Update(update.into_query()),
        }
    }

    /// Get the key of the partition this write is to
    pub fn partition_key(&self) -> u64 {
        // every write names its partition, an insert beside its row
        match self {
            UnsortedWriteIntent::Insert { key, .. } => *key,
            UnsortedWriteIntent::Delete { partition_key, .. } => *partition_key,
            UnsortedWriteIntent::Update(update) => update.partition_key,
        }
    }
}

/// A conditional write as a plain intent carries it, its fields what a conditional query's were before item 453
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub struct UnsortedConditionalIntent<T: ShoalUnsortedTable + RkyvSupport> {
    /// What the write expects to find stored under its key
    pub condition: WriteCondition<T>,
    /// The write to apply if the condition holds
    pub write: UnsortedWriteIntent<T>,
}

impl<T: ShoalUnsortedTable> UnsortedConditionalIntent<T> {
    /// The plain intent of a conditional query
    ///
    /// # Arguments
    ///
    /// * `conditional` - The conditional query
    #[must_use]
    pub fn of(conditional: UnsortedConditional<T>) -> Self {
        UnsortedConditionalIntent {
            condition: conditional.condition,
            write: UnsortedWriteIntent::of(conditional.write),
        }
    }

    /// The conditional query this plain intent applies, named as its plain intent names it
    #[must_use]
    pub fn into_query(self) -> UnsortedConditional<T> {
        UnsortedConditional {
            condition: self.condition,
            write: self.write.into_query(),
        }
    }

    /// Get the key of the partition this write is to
    pub fn partition_key(&self) -> u64 {
        self.write.partition_key()
    }
}

impl<T: ShoalUnsortedTable> ArchivedUnsortedConditionalIntent<T> {
    /// Get the key of the partition this write is to, without deserializing it
    pub fn partition_key(&self) -> u64 {
        // every write names its partition
        match &self.write {
            ArchivedUnsortedWriteIntent::Insert { key, .. } => key.to_native(),
            ArchivedUnsortedWriteIntent::Delete { partition_key, .. } => partition_key.to_native(),
            ArchivedUnsortedWriteIntent::Update(update) => update.partition_key.to_native(),
        }
    }
}

/// An update and the largest row it may leave, the payload of a bounded intent
/// ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
#[derive(Debug, Archive, Serialize, Deserialize)]
pub struct BoundedUnsortedUpdate<T: ShoalUnsortedTable + RkyvSupport> {
    /// The update
    pub update: UnsortedUpdateIntent<T>,
    /// The largest row it may leave, the proposer's row bound
    pub bound: u64,
}

/// A conditional write and the largest row its update may leave, the payload of a bounded conditional intent
/// (item 378)
#[derive(Debug, Archive, Serialize, Deserialize)]
pub struct BoundedUnsortedConditional<T: ShoalUnsortedTable + RkyvSupport> {
    /// The conditional write
    pub conditional: UnsortedConditionalIntent<T>,
    /// The largest row its update may leave, the proposer's row bound
    pub bound: u64,
}

/// A write whose key is named beside its identity, the payload of a named intent, which every copy judges by
/// its name at apply ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
///
/// Its own enum rather than the plain intents boxed again, so no named intent holds another; its update and
/// conditional arms carry the queries themselves, whose names are every table's own.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub enum NamedUnsortedIntent<T: ShoalUnsortedTable + RkyvSupport> {
    /// Insert a row, refused if another key's live row holds its partition
    Insert(T),
    /// Delete the row of a named key, refused if another key's live row holds its partition
    Delete {
        /// The key of the partition to delete
        partition_key: u64,
        /// What its key is named by beside its identity
        names: KeyEncodings,
    },
    /// Update the row of a named key, held to a row bound
    Update {
        /// The update, its key's name with it
        update: UnsortedUpdate<T>,
        /// The largest row it may leave, the proposer's row bound (item 378)
        bound: u64,
    },
    /// A conditional write of a named key, its update held to a row bound
    Conditional {
        /// The conditional write, its key's name with it
        conditional: UnsortedConditional<T>,
        /// The largest row its update may leave, the proposer's row bound (item 378)
        bound: u64,
    },
}

impl<T: ShoalUnsortedTable> UnsortedIntents<T>
where
    for<'a> <<T as ShoalTableSupport>::UpdateData as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    /// build an insert intent
    ///
    /// # Arguments
    ///
    /// * `row` - The row to insert
    pub fn insert(row: T) -> Self {
        UnsortedIntents::Insert(row)
    }

    /// build an delete intent
    ///
    /// # Arguments
    ///
    /// * `partition_key`- The partition key for the row that is being deleted
    /// * `names` - What its key is named by beside its identity, which a plain intent keeps only for a
    ///   declared table (items 441 and 453)
    pub fn delete(partition_key: u64, names: &KeyEncodings) -> Self {
        UnsortedIntents::Delete {
            partition_key,
            names: T::KeyNames::from_query(names),
        }
    }

    /// build an update intent
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply
    pub fn update(update: UnsortedUpdate<T>) -> Self {
        UnsortedIntents::Update(UnsortedUpdateIntent::of(update))
    }

    /// Build the plain intent of the write a condition guarded, once it has held
    ///
    /// # Arguments
    ///
    /// * `write` - The write the condition guarded
    pub fn guarded(write: UnsortedWrite<T>) -> Self {
        // each guarded write is the plain intent of the same name
        match write {
            UnsortedWrite::Insert { row, .. } => UnsortedIntents::Insert(row),
            UnsortedWrite::Delete { partition_key, names } => UnsortedIntents::delete(partition_key, &names),
            UnsortedWrite::Update(update) => UnsortedIntents::update(update),
        }
    }

    /// Build the plain intent of the write a plain conditional intent guarded, once it has held
    ///
    /// # Arguments
    ///
    /// * `write` - The write the condition guarded, as its plain intent carries it
    pub fn guarded_intent(write: UnsortedWriteIntent<T>) -> Self {
        // each guarded write is the plain intent of the same name
        match write {
            UnsortedWriteIntent::Insert { row, .. } => UnsortedIntents::Insert(row),
            UnsortedWriteIntent::Delete { partition_key, names } => UnsortedIntents::Delete { partition_key, names },
            UnsortedWriteIntent::Update(update) => UnsortedIntents::Update(update),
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
            UnsortedIntents::Bounded { bounded } => (UnsortedIntents::Update(bounded.update), Some(bounded.bound)),
            UnsortedIntents::BoundedConditional { bounded } => {
                (UnsortedIntents::Conditional(bounded.conditional), Some(bounded.bound))
            }
            UnsortedIntents::Named { named } => match named {
                NamedUnsortedIntent::Insert(row) => (UnsortedIntents::Insert(row), None),
                NamedUnsortedIntent::Delete { partition_key, names } => (UnsortedIntents::delete(partition_key, &names), None),
                NamedUnsortedIntent::Update { update, bound } => (UnsortedIntents::update(update), Some(bound)),
                NamedUnsortedIntent::Conditional { conditional, bound } => (
                    UnsortedIntents::Conditional(UnsortedConditionalIntent::of(conditional)),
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
            UnsortedIntents::Insert(row) => row.get_partition_key(),
            UnsortedIntents::Delete { partition_key, .. } => *partition_key,
            UnsortedIntents::Update(update) => update.partition_key,
            UnsortedIntents::Conditional(conditional) => conditional.partition_key(),
            UnsortedIntents::Bounded { bounded } => bounded.update.partition_key,
            UnsortedIntents::BoundedConditional { bounded } => bounded.conditional.partition_key(),
            UnsortedIntents::Named { named } => match named {
                NamedUnsortedIntent::Insert(row) => row.get_partition_key(),
                NamedUnsortedIntent::Delete { partition_key, .. } => *partition_key,
                NamedUnsortedIntent::Update { update, .. } => update.partition_key,
                NamedUnsortedIntent::Conditional { conditional, .. } => conditional.partition_key(),
            },
        }
    }
}

impl<T: ShoalUnsortedTable> RkyvSupport for UnsortedIntents<T> {}

/// The row a replicated command inserts, if it is an insert or a conditional insert
///
/// What a bucket's stripe table reads of a stripe commit before applying it: the row carries the
/// placement group epoch its commit claims, and after it applies, what the missed record is
/// derived from ([F88](../../../../docs/src/features/recovery-and-moves.md)). Anything else - a
/// delete, an update, bytes that do not validate - is none.
///
/// # Arguments
///
/// * `payload` - The command's payload
#[must_use]
pub fn intent_row<R: ShoalUnsortedTable + 'static>(payload: &[u8]) -> Option<R>
where
    for<'a> <R as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
    for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    <<R as ShoalTableSupport>::UpdateData as Archive>::Archived:
        rkyv::Deserialize<<R as ShoalTableSupport>::UpdateData, Strategy<Pool, rkyv::rancor::Error>>,
{
    // an archive is accessed at its alignment, which a command's payload does not promise
    let mut aligned = AlignedVec::<16>::with_capacity(payload.len());
    aligned.extend_from_slice(payload);
    match UnsortedIntents::<R>::access(&aligned).ok()? {
        // a plain insert's row
        ArchivedUnsortedIntents::Insert(archived) => RkyvSupport::deserialize(archived).ok(),
        // or the row a conditional insert would write
        ArchivedUnsortedIntents::Conditional(archived) => match &archived.write {
            ArchivedUnsortedWriteIntent::Insert { row, .. } => RkyvSupport::deserialize(row).ok(),
            _ => None,
        },
        // and either named, as a cluster past wire 26 logs it (item 453)
        ArchivedUnsortedIntents::Named { named } => match &**named {
            ArchivedNamedUnsortedIntent::Insert(archived) => RkyvSupport::deserialize(archived).ok(),
            ArchivedNamedUnsortedIntent::Conditional { conditional, .. } => match &conditional.write {
                ArchivedUnsortedWrite::Insert { row, .. } => RkyvSupport::deserialize(row).ok(),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// A table that stores data both in memory and on disk
#[derive(Debug)]
pub struct PersistentUnsortedTable<R: ShoalUnsortedTable, S: StorageSupport, N: TableNameSupport> {
    /// The name of this table
    table_name: N,
    /// The rows in this table, each tablet's in a map of its own
    ///
    /// Held by tablet so a question about one tablet reads its partitions and no others
    /// ([F87](../../../../../docs/src/features/tablet-walk.md)).
    pub partitions: ResidentPartitions<MaybeLoaded<UnsortedPartition<R>>>,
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
    /// The responses for queries that have been flushed to disk
    flushed: Vec<(Uuid, Uuid, u64, Span, StageStamps, Response<R>)>,
    /// The channel to send loader jobs on
    loader_tx: AsyncSender<LoaderMsg<N>>,
    /// The queries blocked on partitions being loaded from disk, counted
    blocked: ParkedQueries<UnsortedQuery<R>>,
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
    /// The level of each read in flight, which every query or apply that waits on it raises its answer to
    /// ([Resolved #513 and #514](../../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
    load_levels: HashMap<u64, LoadLevel>,
    /// The partitions whose in-flight read was made stale by a snapshot install
    ///
    /// A read asked for before an install lands after it with the old generation's bytes; one
    /// of these is asked for again from the new map entry instead of being kept
    /// ([F43](../../../../docs/src/features/node-recovery.md)).
    stale: HashSet<u64>,
    /// The response data for gets that needed partitions to be loaded from disk
    pending_data: PendingGets,
    /// What each total waiting on a read has come to so far
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    pending_totals: HashMap<ParkKey, PendingTotal>,
    /// The total size of all data on this shard
    memory_usage: Arc<RefCell<usize>>,
    /// The most recently used tables/partitions on this shard
    lru: Arc<RefCell<crate::server::memory::EvictionList<(N, u64)>>>,
    /// What replaying this tables intent logs had to discard
    recovery: RecoveryStats,
    /// This shard's order index of the table, when it declares an order: changed in the same apply
    /// as the rows ([F164](../../../../docs/src/features/order-index-at-apply.md))
    order: Option<Rc<crate::server::tables::storage::fs::order_index::OrderIndex>>,
}

/// The bytes past its archived root a projection built on an encode step's loop is reserved with, for
/// what it holds out of line: most projections hold a few short fields, and one that holds more grows its
/// buffer as rkyv grows any ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
const PROJECTED_SLACK: usize = 64;

/// How an encode step builds a kept row as its page's projection and serializes it through the step's
/// serializer ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
type Projector<'p, R> = dyn Fn(&R, &mut StepSerializer<'_>) -> Result<StepCopy, rkyv::rancor::Error> + 'p;

#[cfg_attr(feature = "hotpath", hotpath::measure_all)]
impl<R: ShoalUnsortedTable + 'static, S: StorageSupport, N: TableNameSupport>
    PersistentUnsortedTable<R, S, N>
where
    for<'a> <R as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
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
    ) -> Result<u64, ServerError>
    where
        <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: rkyv::Deserialize<
            <R as ShoalTableSupport>::UpdateData,
            Strategy<Pool, rkyv::rancor::Error>,
        >,
        <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<UnsortedPartition<R> as IntentReadSupport<R>>::Intent as Archive>::Archived:
            CheckBytes<
                Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
            >,
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // the engine does the folding; this only names the partition and row types
        S::fold_intents::<UnsortedPartition<R>, R>(shard_name, shard_table_name, conf).await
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
    ) -> Result<crate::server::replication::snapshot::SnapshotManifest, ServerError>
    where
        <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: rkyv::Deserialize<
            <R as ShoalTableSupport>::UpdateData,
            Strategy<Pool, rkyv::rancor::Error>,
        >,
        <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<UnsortedPartition<R> as IntentReadSupport<R>>::Intent as Archive>::Archived:
            CheckBytes<
                Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
            >,
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // the engine does the export; this only names the partition and row types
        S::export_archives::<UnsortedPartition<R>, R>(shard_names, conf, path, provenance, group, table_fingerprint).await
    }

    /// Create a persistent shoal table
    ///
    /// The double TableNames is strange but its an easy way to work around
    /// an issue where I could have cyclical generics (The table type requires
    /// itself as its own generic).
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The id of the shard that owns this table
    /// * `conf` - The Shoal config
    #[instrument(
        name = "PersistentTable::new",
        skip_all,
        fields(shard_name, table_name, memory_usage),
        err(Debug)
    )]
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
    ) -> Result<Self, ServerError>
    where
        <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: rkyv::Deserialize<
            <R as ShoalTableSupport>::UpdateData,
            Strategy<Pool, rkyv::rancor::Error>,
        >,
        <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<UnsortedPartition<R> as IntentReadSupport<R>>::Intent as Archive>::Archived:
            CheckBytes<
                Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
            >,
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // make sure we have a loader channel for filesystems
        let (loader_tx, _) = loader_channels
            .entry(S::loader_kind())
            .or_insert_with(|| kanal::unbounded_async());
        // build our table
        let mut table = Self {
            table_name,
            partitions: ResidentPartitions::new(),
            storage: S::new::<UnsortedPartition<R>, R, N>(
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
            flushed: Vec::with_capacity(1000),
            loader_tx: loader_tx.clone(),
            blocked: ParkedQueries::with_capacity(1000),
            max_pending_writes: conf.networking.max_pending_writes,
            max_parked_queries: conf.networking.max_parked_queries,
            row_bound: conf.row_bound(),
            loading: HashSet::new(),
            load_levels: HashMap::new(),
            stale: HashSet::new(),
            pending_data: PendingGets::with_capacity(500),
            pending_totals: HashMap::new(),
            memory_usage: memory_usage.clone(),
            lru: lru.clone(),
            // nothing has been replayed yet so nothing has been discarded
            recovery: RecoveryStats::default(),
            order: None,
        };
        // a table that declares an order opens its index before its logs replay, which keep it (F164)
        if R::DECLARED_ORDER {
            // how a record is made into its entry first, since the open makes entries again from the
            // archives where they may not mirror them (F165)
            table.storage.set_order_encoder(Self::encode_archived_record);
            table.storage.open_order_index(&table.memory_usage).await?;
            table.order = table.storage.order_index();
        }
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
    ) -> Result<PartitionLoad<UnsortedQuery<R>>, ServerError> {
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
            if self
                .storage
                // an unsorted partition is one row, never in pieces, so no read of one is a merge (O201)
                // at the level of the read it replaces, its answer still raised to what waits on it (F174, Resolved
                // #513 and #514)
                .load_partition(self.table_name, partition_id, &read_span, false, loaded.level.clone(), &self.loader_tx)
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
        // a resident copy of this partition always wins over what we just read
        match self.partitions.entry(loaded.partition_id) {
            hash_map::Entry::Occupied(mut entry) => match entry.get_mut() {
                // an archive resident already is another copy of the extent we just read, from
                // a second read that raced the first, so keep it and drop ours
                //
                // this used to replace the resident copy and charge the read's size without
                // taking the replaced copy's off, so every such read inflated the counter by a
                // whole partition ([Resolved #120](../../../../docs/src/appendix/resolved/resident-copy-collision.md))
                MaybeLoaded::Accessible(resident) => {
                    // compare the two, saying so if they disagree; nothing is kept or charged
                    settle_resident_read(
                        self.table_name,
                        partition_id,
                        &[resident.as_bytes()],
                        &loaded.data.records(),
                    );
                }
                // a loaded partition is either newer than what we read or a tombstone
                // shadowing it, and in both cases our freshly read data is stale
                MaybeLoaded::Loaded { .. } => (),
            },
            // this partition does not have any already loaded data
            hash_map::Entry::Vacant(entry) => {
                // an unsorted partition is one row and is never written as fragments or pieces,
                // so a folded chain or a partition in pieces here is a map that is not this table's
                // ([F61](../../../../docs/src/features/fragmented-partitions.md),
                // [F133](../../../../docs/src/features/bounded-records.md))
                let PartitionRead::Whole(PartitionBytes::Record(read)) = loaded.data else {
                    event!(
                        Level::ERROR,
                        msg = "An unsorted partition was read as a chain",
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
                };
                // validate this archive once, here, instead of on every query that reads it
                let validated = hotpath::measure_block!("ValidatedArchive::new", {
                    ValidatedArchive::new(read)
                });
                // a corrupt archive releases the queries parked on it rather than propagating,
                // for the same reason the merge path above does
                let archive = match validated {
                    Ok(archive) => archive,
                    Err(error) => {
                        event!(
                            Level::ERROR,
                            msg = "A loaded partition failed validation",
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
                // get the size of our data, only once it is known to be good
                let size = archive.len();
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
        Ok(match self.blocked.take(&partition_id) {
            Some(unblocked) => {
                // put every query this read released in the same trace as the read
                link_released(&unblocked, &read_span);
                PartitionLoad::Loaded(unblocked, self.flushed_generation)
            }
            // no query replays to have it marked evictable after, as a released one's `MarkEvictable` does, so
            // a read an apply asked for is listed here, where it lands, if nothing it holds is newer than its archive
            // ([item 504](../../../../docs/src/appendix/resolved/apply-reads-left-unlisted.md))
            None => {
                self.list_if_evictable(partition_id);
                PartitionLoad::Idle
            }
        })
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
    ) -> Option<Vec<(QueryMetadata, UnsortedQuery<R>)>> {
        // a read an apply asked for gave up, whatever else was waiting on it
        self.loading.remove(&partition_id);
        // and nothing waits on it any longer to raise it (Resolved #513 and #514)
        self.load_levels.remove(&partition_id);
        // take the queries that were parked on this partition
        let mut blocked = self.blocked.take(&partition_id)?;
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
        query: UnsortedQuery<R>,
        may_shed: bool,
    ) -> Parking {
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
                // one row, never in pieces, so never a merge's (O201)
                false,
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
            return Parking::Absent;
        }
        // park this query until its partition has been loaded from disk, its read's level kept for what parks after
        self.blocked.park(partition_key, meta, query);
        self.load_levels.insert(partition_key, level);
        Parking::Parked
    }

    /// Raise the level a read in flight is answered at to a waiter's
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

    /// Cast and handle a serialized query
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata for this query
    /// * `archived` - The archived query to execute
    // every argument skipped: the query's metadata and its seal were recorded with `Debug` on
    // every query, formatted by the console layer at the default level, and the span this hangs
    // off already names the query ([O75](../../../../../docs/src/appendix/optimizations.md#o75-every-query-formatted-its-metadata-into-a-tracing-span))
    #[instrument(name = "PersistentTable::handle", skip_all)]
    pub async fn handle<P: ShoalProjection<Row = R>>(
        &mut self,
        mut meta: QueryMetadata,
        query: UnsortedQuery<R>,
        seal: SealReply<P>,
    ) -> Option<(Uuid, Uuid, StageStamps, Answer<Response<P>>)>
    where
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
        for<'a> <R as ShoalTableSupport>::Filters: rkyv::Serialize<
            Strategy<
                rkyv::ser::Serializer<AlignedVec, ArenaHandle<'a>, Share>,
                rkyv::rancor::Error,
            >,
        >,
        for<'a> <<R as ShoalTableSupport>::Filters as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
        <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: rkyv::Deserialize<
            <R as ShoalTableSupport>::UpdateData,
            Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    {
        // tag this record with what kind of query it came from
        //
        // this is the only layer that knows for certain which op ran, and the kinds are kept
        // apart because pooling them makes a percentile report where the boundary between
        // two distributions landed rather than anything about either one
        meta.stamps.set_op(match &query {
            UnsortedQuery::Insert { .. } => StageOp::Insert,
            // a total reads what a get does, and is profiled with them (F195)
            UnsortedQuery::Get(_) | UnsortedQuery::Aggregate(_) => StageOp::Get,
            UnsortedQuery::Delete { .. } => StageOp::Delete,
            UnsortedQuery::Update(_) => StageOp::Update,
            UnsortedQuery::Exists(_) => StageOp::Exists,
            // a conditional write is profiled as the write it guards
            UnsortedQuery::Conditional(conditional) => match &conditional.write {
                UnsortedWrite::Insert { .. } => StageOp::Insert,
                UnsortedWrite::Delete { .. } => StageOp::Delete,
                UnsortedWrite::Update(_) => StageOp::Update,
            },
        });
        // note how this tables intent log is made durable, since a table acknowledging on a
        // landed write has no fdatasync stage and a report showing one would be fiction
        meta.stamps.set_durability(self.storage.durability());
        // keep the failure this query was released with, if a read it was parked on gave up
        let failed = meta.failed.take();
        // a declared table's query names every key it reads or writes beside its identity, a write's
        // within the bound its log keeps; one that does not is refused before it reads or logs anything,
        // a write's name past the bound as a row past it is (item 441)
        if let Some(error) = query.names_error() {
            let refused = match error {
                crate::shared::order::OrderEntryError::KeyTooLong(_) if query.is_write() => {
                    refused_write(meta, ConditionRefusal::OrderEntry)
                }
                error => refuse(meta, ResponseError::new(ErrorCode::InvalidRequest, error.to_string())),
            };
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
            UnsortedQuery::Insert { .. }
                | UnsortedQuery::Delete { .. }
                | UnsortedQuery::Update(_)
                | UnsortedQuery::Conditional(_)
        ) && (self.pending.len() >= self.max_pending_writes
            || crate::server::faults::writes_shed(|| self.table_name.table_id().0))
        {
            return apply_failure(open(self.shed_pending(meta)), failed);
        }
        // execute the correct query type
        let answered = match query {
            // insert a row into this partition
            UnsortedQuery::Insert { row, .. } => open(self.insert(meta, row).await),
            // get a row from this partition
            //
            // the only query that can answer with rows, and so the only one that can answer
            // with rows it did not have to copy first
            UnsortedQuery::Get(get) => self.get(meta, get, seal).await,
            // delete a row from this partition
            UnsortedQuery::Delete { key, names } => open(self.delete(meta, key, names).await),
            // update a row in this partition
            UnsortedQuery::Update(update) => open(self.update(meta, update).await),
            // check if data exists in this partition
            UnsortedQuery::Exists(exists) => open(self.exists(meta, &exists).await),
            // fold the rows it names into a total, which answers with why a read it waited on failed
            // itself, since other partitions of it may still be being read
            UnsortedQuery::Aggregate(total) => open(self.aggregate(meta, &total, failed.clone()).await),
            // write a row only if the row stored under its key is as expected
            UnsortedQuery::Conditional(conditional) => {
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

    /// Count a write refused `KeyCollision`: a declared table's in its order index, any other table's on its
    /// shard, which its report carries ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// # Arguments
    ///
    /// * `id` - The partition's identity
    fn note_collision(&self, id: u64) {
        match &self.order {
            Some(order) => order.note_collision(),
            None => order::note_key_collision(self.table_name, id),
        }
    }

    /// Judge an insert into a table that declares no order against what this copy holds of its partition: its
    /// resident live row's key, else the archive map's memory, else a read
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// # Arguments
    ///
    /// * `row` - The row inserted
    /// * `id` - Its partition's identity
    /// * `skip_disk` - Whether a read of the partition was tried already and found nothing
    fn judge_undeclared_insert(&self, row: &R, id: u64, skip_disk: bool) -> order::NamedJudged {
        order::with_names(|name, held| {
            // the inserted key's name, and the key a resident partition's live row is, all of the partition
            row.key_name(id, name);
            let (live, whole) = match self.partitions.get(&id) {
                Some(partition) => (partition.live_key_name(held).is_some(), true),
                None => (false, false),
            };
            // the archive map asked only where nothing resident answers
            let may_hold = !whole && !skip_disk && self.storage.may_hold_archived(id);
            order::judge_named_insert(name, live.then_some(held.as_slice()), whole, may_hold, skip_disk)
        })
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
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)>
    where
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // get our partition key
        let key = row.get_partition_key();
        // an insert is judged before anything is logged, and refused by name or read first where its
        // partition may hold another key's row: a declared table's by its index (F164), every other
        // table's by its partition's live row (item 453)
        let skip_disk = meta.skip_disk == Some(key);
        let needs_load = match self.order.clone() {
            Some(order) => {
                let may_hold = self.storage.may_hold_archived(key);
                match order::judge_insert(&order, &row, key, self.partitions.get(&key), may_hold, skip_disk) {
                    order::InsertJudged::Collision => {
                        order.note_collision();
                        return refused_write(meta, ConditionRefusal::KeyCollision);
                    }
                    order::InsertJudged::TooLong(_) => return refused_write(meta, ConditionRefusal::OrderEntry),
                    order::InsertJudged::Unchanged | order::InsertJudged::Put => false,
                    order::InsertJudged::NeedsLoad => true,
                }
            }
            None => match self.judge_undeclared_insert(&row, key, skip_disk) {
                order::NamedJudged::Collision => {
                    self.note_collision(key);
                    return refused_write(meta, ConditionRefusal::KeyCollision);
                }
                order::NamedJudged::Put => false,
                order::NamedJudged::NeedsLoad => true,
            },
        };
        if needs_load {
            // the row is cloned only here: a read that finds nothing hands the query back
            let blocked = UnsortedQuery::Insert { key, row: row.clone() };
            match self.block_on_load(key, &meta, blocked, true).await {
                Parking::Parked => return None,
                Parking::Shed => return self.shed_parked_write(meta),
                Parking::Failed(error) => return refuse(meta, error),
                // nothing is stored under this key, so the key is new here
                Parking::Absent => (),
            }
        }
        // wrap our row in an insert intent
        let intent = UnsortedIntents::insert(row);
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
            UnsortedIntents::Insert(row) => row,
            // SAFETY we just wrapped this in an insert intent before
            _ => unsafe { std::hint::unreachable_unchecked() },
        };
        // a declared table's entry put once its write is logged, at the log's generation, over
        // whatever entry its partition holds: the partition the judgment above saw, since this write
        // holds its table through the log's await and nothing else reaches it (F164, Resolved #482)
        if let Some(order) = &self.order {
            order::put_row_over(order, &row, key, self.partitions.get(&key), self.generation);
        }
        // build a new partition for this row
        let partition = UnsortedPartition::new(key, row);
        // get the size of our new partition
        let new_size = partition.size;
        // wrap our new partition that we have loaded
        let wrapped = MaybeLoaded::Loaded {
            partition: Box::new(partition),
            generation: self.generation,
        };
        // insert our row and get the change in memory usage
        let size_diff = match self.partitions.insert(key, wrapped) {
            // we had an old row calculate the size diff
            Some(old_row) => new_size.cast_signed() - old_row.size().cast_signed(),
            None => new_size.cast_signed(),
        };
        // add this action to our pending queue
        self.pending.add(meta, pos, ResponseAction::Insert(true));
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
    /// The rows come back in the order this get named its partitions, which a partition read
    /// back from disk would otherwise break by answering after the ones already in memory.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this insert query
    /// * `get` - The get parameters to use
    #[instrument(name = "PersistentTable::get", skip_all)]
    async fn get<P: ShoalProjection<Row = R>>(
        &mut self,
        meta: QueryMetadata,
        get: UnsortedGet<R>,
        seal: SealReply<P>,
    ) -> Option<(Uuid, Uuid, StageStamps, Answer<Response<P>>)> {
        // a get this shard can answer out of the rows it is already holding is serialized where
        // they lie, rather than copied into a response and serialized from that
        if self.can_answer_in_place(&meta, &get.partition_keys) {
            return Some(self.get_sealed::<P>(meta, &get, seal));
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
        let mut pending = match self
            .pending_data
            .resume::<P, R::FilterSet>(&key, &get.partition_keys, get.limit)
        {
            Ok(pending) => pending,
            // another get parked under this key, and it is left to finish
            Err(error) => return open(refuse(meta, error)),
        };
        // the get's filter held for lookup once for every row this execution reads, if it may read more
        // than one (O207): the lookup its first execution built, kept while it was parked, so a replay of
        // one partition neither searches a long filter in a line nor builds its lookup again (O233)
        let set = pending
            .take_set()
            .unwrap_or_else(|| filter_set_for::<R>(get.filters.as_deref(), get.partition_keys.len() > 1));
        // check each of the partition keys this execution was handed
        for partition_key in &get.partition_keys {
            // find where this partitions row belongs in the answer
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
            // try to get the partition for this key
            let mut rows = RowSink::default();
            match self.partitions.get(partition_key) {
                // this partition is loaded into memory
                Some(partition) => {
                    // get this partitions data
                    if partition.get_by(&get, &set, &mut rows) {
                        // mark this partition as recently used in our lru cache
                        self.lru
                            .borrow_mut()
                            .promote(&(self.table_name, *partition_key));
                    }
                    // this get has to outlive the scan that found these rows, so they are taken
                    // as owned rows here rather than pointed at
                    pending.fill(rank, rows.into_owned());
                }
                // this partition isn't loaded so lets try and load it from disk
                None => {
                    // build a query for just this blocked partition
                    let blocked_get = UnsortedQuery::Get(get.to_blocked(*partition_key));
                    // block this query if this partition has data on disk to load, shedding it
                    // only while no part of it is parked
                    let may_shed = fresh && !parked_any;
                    match self
                        .block_on_load(*partition_key, &meta, blocked_get, may_shed)
                        .await
                    {
                        // leave this slot empty for the replay to fill
                        Parking::Parked => parked_any = true,
                        // the requested partition doesn't exist so it has no row to give
                        Parking::Absent => pending.fill(rank, rows.into_owned()),
                        // nothing of this get is parked, so what it found so far is dropped
                        Parking::Shed => {
                            return open(self.shed_parked(meta));
                        }
                        // this partition could not be read, which this get answers with once
                        // nothing of it is parked
                        Parking::Failed(error) => pending.fail(rank, error),
                    }
                }
            }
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
    /// Three things stop it, and each of them for the same reason: the rows would have to
    /// outlive the scan that found them.
    ///
    /// * a **share of a split get** travels to the shard collecting it, to be merged there;
    /// * a **parked get** is picked back up on a later execution, carrying what it already found;
    /// * a get naming a partition that **is not resident** is about to park on reading it.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata of the get being executed
    /// * `keys` - The partition keys this get named
    fn can_answer_in_place(&self, meta: &QueryMetadata, keys: &[u64]) -> bool {
        // a share of a split get is owed to another shard rather than to a client
        if meta.gather.is_some() {
            return false;
        }
        // a get that has already parked holds rows from an execution that has ended
        if self.pending_data.is_parked(&ParkKey::of(&meta)) {
            return false;
        }
        // and every partition it names has to be one we can read without going to disk
        keys.iter().all(|key| self.partitions.contains_key(key))
    }

    /// Answer a get out of the rows this shard is already holding
    ///
    /// The rows never become owned values: they are pointed at where the partitions hold them,
    /// and the reply is serialized from those pointers while the scan's borrow is still alive.
    /// That is [O2](../../../docs/src/appendix/optimizations.md)'s resident half — a row a get
    /// returns is copied once, into the buffer that goes to the client, rather than once into a
    /// response and again into that buffer.
    ///
    /// Only [`Self::can_answer_in_place`] may send a get here, and it is the reason nothing in
    /// this function can park, block or take `&mut self`.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata of the get being answered
    /// * `get` - The get to answer
    /// * `seal` - How to serialize the reply into the response kind this table answers in
    fn get_sealed<P: ShoalProjection<Row = R>>(
        &self,
        mut meta: QueryMetadata,
        get: &UnsortedGet<R>,
        seal: SealReply<P>,
    ) -> (Uuid, Uuid, StageStamps, Answer<Response<P>>) {
        // the get's filter held for lookup once for every row it reads, if it may read more than one (O207)
        let set = filter_set_for::<R>(get.filters.as_deref(), get.partition_keys.len() > 1);
        // point at the rows each named partition holds, in the order they were named
        let mut sink = RowSink::default();
        for partition_key in &get.partition_keys {
            // once we hold every row this get asked for, nothing later can reach the answer
            if get.limit_reached(sink.len()) {
                break;
            }
            // a partition we do not hold cannot be here - can_answer_in_place checked that
            if let Some(partition) = self.partitions.get(partition_key) {
                // point at this partitions row, if it has one this get wants
                if partition.get_by(get, &set, &mut sink) {
                    // mark this partition as recently used in our lru cache
                    self.lru
                        .borrow_mut()
                        .promote(&(self.table_name, *partition_key));
                }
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

    /// Check if data exists in this partition
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this exists query
    /// * `exists_query` - The exists parameters to use
    #[instrument(name = "PersistentTable::exists", skip_all)]
    async fn exists<P>(
        &mut self,
        meta: QueryMetadata,
        exists_query: &UnsortedExists<R>,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        // try to get the partition for this key
        match self.partitions.get(&exists_query.partition_key) {
            // this partition is loaded into memory
            Some(partition) => {
                // check if this partition is deserialized or accessible, another key's row of a declared
                // table's identity existing for none of the keys this names (item 441)
                let exists = partition.is_named(&exists_query.names) && match partition {
                    // this partition is deserialized
                    MaybeLoaded::Loaded { partition, .. } => match &partition.row {
                        // this partitions row still exists so check any filters
                        MaybeRow::Row(row) => match &exists_query.filters {
                            // return true if this partition matches our filter
                            Some(filters) => R::is_filtered(filters, row),
                            // no filters, data exists
                            None => true,
                        },
                        // this partitions row has been deleted
                        MaybeRow::Tombstone => false,
                    },
                    MaybeLoaded::Accessible(read) => {
                        // access our data
                        let access = read.archived();
                        // check if this archived row still exists
                        match &access.row {
                            // this partitions row still exists so check any filters
                            ArchivedMaybeRow::Row(row) => match &exists_query.filters {
                                // return true if this partition matches our filter
                                Some(filters) => R::is_filtered_archived(filters, row),
                                // no filters, data exists
                                None => true,
                            },
                            // this partitions row has been deleted
                            ArchivedMaybeRow::Tombstone => false,
                        }
                    }
                };
                // mark this partition as recently used in our lru cache
                self.lru
                    .borrow_mut()
                    .promote(&(self.table_name, exists_query.partition_key));
                // build the response
                let response = Response {
                    id: meta.id,
                    index: meta.index,
                    data: ResponseAction::Exists(exists),
                    end: meta.end,
                };
                Some((meta.client, meta.id, meta.stamps, response))
            }
            // this partition isn't loaded so lets try and load it from disk
            None => {
                // build the query to replay once this partition has been loaded
                let blocked = UnsortedQuery::Exists(exists_query.clone());
                // block this query if this partition has data on disk to load
                match self
                    .block_on_load(exists_query.partition_key, &meta, blocked, true)
                    .await
                {
                    // return None since we don't yet have a response for this query
                    Parking::Parked => None,
                    // too many queries are parked on this table to park another
                    Parking::Shed => self.shed_parked(meta),
                    // the read could not be asked for, so this query answers with why
                    Parking::Failed(error) => refuse(meta, error),
                    Parking::Absent => {
                        // the partition doesn't exist so data doesn't exist
                        let response = Response {
                            id: meta.id,
                            index: meta.index,
                            data: ResponseAction::Exists(false),
                            end: meta.end,
                        };
                        Some((meta.client, meta.id, meta.stamps, response))
                    }
                }
            }
        }
    }

    /// Fold the rows a get would answer with into a total, and answer with that alone
    /// ([F195](../../../../docs/src/features/partition-totals.md))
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
        total: &UnsortedAggregate<R>,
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
        // its filter held for lookup once for every row it reads, if it may read more than one (O207)
        let set = filter_set_for::<R>(get.filters.as_deref(), get.partition_keys.len() > 1);
        // fold each of the partitions this execution was handed
        for partition_key in &get.partition_keys {
            pending.arrived(*partition_key);
            // fold the row of a partition this shard holds, however it holds it
            if let Some(partition) = self.partitions.get(partition_key) {
                pending.fold(|total| partition.fold_by(get, &set, total));
                // mark this partition as recently used in our lru cache
                self.lru.borrow_mut().promote(&(self.table_name, *partition_key));
                continue;
            }
            // the total of just this partition, which is what is replayed once it is read
            let blocked = UnsortedQuery::Aggregate(Box::new(UnsortedAggregate {
                get: get.to_blocked(*partition_key),
                terms: total.terms.clone(),
            }));
            // it is only shed while no part of it is parked
            let may_shed = fresh && !pending.is_waiting();
            match self.block_on_load(*partition_key, &meta, blocked, may_shed).await {
                // its replay folds it
                Parking::Parked => pending.wait_for(*partition_key),
                // the partition doesn't exist so it has no row to fold
                Parking::Absent => (),
                // nothing of this total is parked, so what it came to so far is dropped
                Parking::Shed => return self.shed_parked(meta),
                // the read could not be asked for, so this total answers with why
                Parking::Failed(error) => pending.fail(error),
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
    /// Deletes only succeed if the row exists. If the partition is not resident
    /// then it is loaded from disk first and this query is replayed once it
    /// arrives. If the partition does not exist on disk either, returns false.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this delete query
    /// * `key` - The key to the partition to dlete data from
    /// * `names` - What its key is named by beside its identity (items 441 and 453)
    #[instrument(name = "PersistentTable::delete", skip_all)]
    async fn delete<P>(
        &mut self,
        mut meta: QueryMetadata,
        key: u64,
        names: KeyEncodings,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)>
    where
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // get the partition we want to delete
        match self.partitions.get_mut(&key) {
            Some(partition) => {
                // a partition that has already been deleted has nothing left to delete
                if !partition.is_tombstoned() {
                    // another key's row of this identity is refused by name, nothing logged: the key this
                    // names was never stored there (items 441 and 453)
                    if !partition.is_named(&names) {
                        match &self.order {
                            Some(order) => order.note_collision(),
                            None => order::note_key_collision(self.table_name, key),
                        }
                        return refused_write(meta, ConditionRefusal::KeyCollision);
                    }
                    // get the size of the partition we are about to delete
                    let old_size = partition.size();
                    // wrap our key in a delete intent
                    let intent = UnsortedIntents::<R>::delete(key, &names);
                    // wite this delete to our intent log, or refuse it having changed nothing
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
                    // a declared table's entry removed with its row, read from it first (F164)
                    if let Some(order) = &self.order {
                        order::remove_partition(order, partition, self.generation);
                    }
                    // replace this partition with a tombstone rather than dropping it,
                    // since a pre-delete copy may still be sitting in an archive and
                    // any later read would load it back
                    *partition = MaybeLoaded::Loaded {
                        partition: Box::new(UnsortedPartition::tombstone(key)),
                        generation: self.generation,
                    };
                    // get the difference in size between our tombstone and our row
                    let diff = partition.size().cast_signed() - old_size.cast_signed();
                    // add this action to our pending queue
                    self.pending.add(meta, pos, ResponseAction::Delete(true));
                    // do a saturating add on our memory usage
                    let new_size = self.memory_usage.borrow().saturating_add_signed(diff);
                    // adjust this shards total memory usage
                    *self.memory_usage.borrow_mut() = new_size;
                    // remove this partition from our lru cache as its no longer evictable
                    self.lru.borrow_mut().pop(&(self.table_name, key));
                    // wait for this delete to get flushed to disk
                    return None;
                }
                // this rows already been deleted and so can't be deleted again
                let response = Response {
                    id: meta.id,
                    index: meta.index,
                    data: ResponseAction::Delete(false),
                    end: meta.end,
                };
                Some((meta.client, meta.id, meta.stamps, response))
            }
            None => {
                // this partition may still be on disk so check there before
                // telling our client it doesn't exist
                match self
                    .block_on_load(key, &meta, UnsortedQuery::Delete { key, names }, true)
                    .await
                {
                    // wait for this partition to be loaded and this query replayed
                    Parking::Parked => return None,
                    // too many queries are parked on this table to park another
                    Parking::Shed => return self.shed_parked_write(meta),
                    // the read could not be asked for, so this query answers with why
                    Parking::Failed(error) => return refuse(meta, error),
                    Parking::Absent => (),
                }
                // cast this action to a response
                let response = Response {
                    id: meta.id,
                    index: meta.index,
                    data: ResponseAction::Delete(false),
                    end: meta.end,
                };
                // theres nothing to delete so return our response
                Some((meta.client, meta.id, meta.stamps, response))
            }
        }
    }

    /// Apply a write only if the row stored under its key is as its writer expects
    ///
    /// The condition is judged against the row as this table holds it, read from disk first if
    /// the partition is not resident, the same way a delete finds its row. A refused write
    /// answers at once with why and commits nothing; a write whose condition holds is handed to
    /// the plain insert, delete or update, which commits it as the plain intent, so the intent
    /// log records what was decided rather than the question
    /// ([F68](../../../../docs/src/features/conditional-writes.md)).
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this conditional query
    /// * `conditional` - The write and the condition it is applied under
    #[instrument(name = "PersistentTable::conditional", skip_all)]
    async fn conditional<P>(
        &mut self,
        meta: QueryMetadata,
        conditional: UnsortedConditional<R>,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)>
    where
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // get the key of the partition this write is to
        let key = conditional.partition_key();
        // an insert is judged for a collision before its condition, against a resident partition; one read
        // from disk below is judged again by the insert it guards (F164, item 453)
        if let (UnsortedWrite::Insert { row, .. }, Some(resident)) = (&conditional.write, self.partitions.get(&key)) {
            let collides = match &self.order {
                Some(order) => match order::judge_insert(order, row, key, Some(resident), true, false) {
                    order::InsertJudged::TooLong(_) => return refused_write(meta, ConditionRefusal::OrderEntry),
                    judged => judged == order::InsertJudged::Collision,
                },
                None => self.judge_undeclared_insert(row, key, false) == order::NamedJudged::Collision,
            };
            if collides {
                self.note_collision(key);
                return refused_write(meta, ConditionRefusal::KeyCollision);
            }
        }
        // and a delete or an update of a key is held to its name before its condition, against a resident
        // partition; one read from disk below is judged when the query replays (items 441 and 453)
        let names = match &conditional.write {
            UnsortedWrite::Insert { .. } => None,
            UnsortedWrite::Delete { names, .. } => Some(names),
            UnsortedWrite::Update(update) => Some(&update.names),
        };
        if let (Some(names), Some(resident)) = (names, self.partitions.get(&key)) {
            if !resident.is_named(names) {
                self.note_collision(key);
                return refused_write(meta, ConditionRefusal::KeyCollision);
            }
        }
        // judge the condition against the row as we hold it, or read it from disk first
        let judged = match self.partitions.get(&key) {
            // the partition is resident, so judge its row where it lies
            Some(partition) => partition.judge(&conditional.condition),
            // the partition may still be on disk, so read it before judging
            None => {
                // build the query to replay once this partition has been loaded
                let blocked = UnsortedQuery::Conditional(conditional.clone());
                // block this query if this partition has data on disk to load
                match self.block_on_load(key, &meta, blocked, true).await {
                    // wait for this partition to be loaded and this query replayed
                    Parking::Parked => return None,
                    // too many queries are parked on this table to park another
                    Parking::Shed => return self.shed_parked_write(meta),
                    // the read could not be asked for, so this query answers with why
                    Parking::Failed(error) => return refuse(meta, error),
                    // nothing is stored under this key, which is what the condition is judged on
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
            UnsortedWrite::Insert { row, .. } => self.insert(meta, row).await,
            UnsortedWrite::Delete { partition_key, names } => self.delete(meta, partition_key, names).await,
            UnsortedWrite::Update(update) => self.update(meta, update).await,
        }
    }

    /// Update a row in this table
    ///
    /// Updates only succeed if the row exists. If the partition is not resident
    /// then it is loaded from disk first and this query is replayed once it
    /// arrives. If the partition does not exist on disk either, returns false.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about this insert query
    /// * `update` - The update to apply to a row in this table
    #[instrument(name = "PersistentTable::update", skip_all)]
    async fn update<P>(
        &mut self,
        mut meta: QueryMetadata,
        mut update: UnsortedUpdate<R>,
    ) -> Option<(Uuid, Uuid, StageStamps, Response<P>)>
    where
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // get this rows partition
        match self.partitions.get_mut(&update.partition_key) {
            Some(partition) => {
                // a partition whose row has been deleted has nothing to update
                if !partition.is_tombstoned() {
                    // another key's row of this identity is refused by name, nothing logged: the key this
                    // names was never stored there (items 441 and 453)
                    if !partition.is_named(&update.names) {
                        match &self.order {
                            Some(order) => order.note_collision(),
                            None => order::note_key_collision(self.table_name, update.partition_key),
                        }
                        return refused_write(meta, ConditionRefusal::KeyCollision);
                    }
                    // a declared table's update held to its entry's bound before it is logged (F164)
                    if self.order.is_some() {
                        if let order::UpdateJudged::TooLong(_) = order::judge_update(partition, &update.update) {
                            return refused_write(meta, ConditionRefusal::OrderEntry);
                        }
                    }
                    // get our old partition size
                    let old_size = partition.size();
                    // get our partition key so we can remove this from our lru cache later
                    let key = update.partition_key;
                    // an accessible partition is read into rows before the commit, so a copy
                    // that cannot be read commits nothing
                    let mut archived = match partition {
                        MaybeLoaded::Accessible(read) => {
                            match UnsortedPartition::<R>::deserialize(read.archived()) {
                                Ok(loaded) => Some(loaded),
                                Err(error) => {
                                    return unreadable(meta, self.table_name, key, &error)
                                }
                            }
                        }
                        MaybeLoaded::Loaded { .. } => None,
                    };
                    // an update that would grow its row past the node's row bound is refused by name
                    // before it is logged, the row it measured left as it was (item 378)
                    let grows = match (&mut archived, &mut *partition) {
                        (Some(loaded), _) => loaded.grows_past(&mut update, self.row_bound),
                        (None, MaybeLoaded::Loaded { partition, .. }) => partition.grows_past(&mut update, self.row_bound),
                        (None, MaybeLoaded::Accessible(_)) => Ok(false),
                    };
                    match grows {
                        Ok(false) => (),
                        Ok(true) => return refused_write(meta, ConditionRefusal::RowTooLarge),
                        // a row whose archive cannot be measured could not be logged either
                        Err(error) => {
                            return storage_write(meta, self.table_name, key, &ServerError::from(error))
                        }
                    }
                    // wrap our row in an update intent
                    let intent = UnsortedIntents::<R>::update(update);
                    // write this update to storage, or refuse it with the row untouched
                    let pos = match self.storage.commit(&intent).await {
                        Ok(pos) => pos,
                        Err(error) => return storage_write(meta, self.table_name, key, &error),
                    };
                    // take our update back out of its intent, as the update it applies
                    let update = match intent {
                        UnsortedIntents::Update(update) => update.into_query(),
                        // SAFETY we just wrapped this in an update intent before
                        _ => unsafe { std::hint::unreachable_unchecked() },
                    };
                    // apply the committed update to this partitions row
                    match archived {
                        // the archives row, read above, takes the update and replaces it
                        Some(mut loaded) => {
                            loaded.update(&update);
                            *partition = MaybeLoaded::Loaded {
                                partition: Box::new(loaded),
                                generation: self.generation,
                            };
                        }
                        // a partition that was not read above is loaded, and updates in place
                        None => partition.update_loaded(&update, self.generation),
                    }
                    // and its entry put as the update left it, encoded again from the row it holds now,
                    // which nothing else reached during the log's await (F164, Resolved #482)
                    if let Some(order) = &self.order {
                        order::put_partition(order, partition, key, self.generation);
                    }
                    // record that this writes synchronous work is finished
                    //
                    // a write returns nothing to the shard, so it stamps this itself rather than having
                    // `handle_query` do it. Everything `commit` blocked on - the write behind
                    // backpressure in particular - lands in this stage rather than in a durability one.
                    meta.stamps.mark_exec_done();
                    // we updated some data
                    let action = ResponseAction::Update(true);
                    // add this action to our pending queue
                    self.pending.add(meta, pos, action);
                    // get the difference in size
                    let diff = partition.size().cast_signed() - old_size.cast_signed();
                    // do a saturating add on our memory usage
                    let new_size = self.memory_usage.borrow().saturating_add_signed(diff);
                    // adjust our total shards memory usage
                    *self.memory_usage.borrow_mut() = new_size;
                    // remove this partition from our lru cache as its no longer evictable
                    self.lru.borrow_mut().pop(&(self.table_name, key));
                    // wait for this delete to get flushed to disk
                    return None;
                }
                // this row has been deleted so theres nothing to update
                let response = Response {
                    id: meta.id,
                    index: meta.index,
                    data: ResponseAction::Update(false),
                    end: meta.end,
                };
                Some((meta.client, meta.id, meta.stamps, response))
            }
            None => {
                // get this updates partition key before we hand our query off
                let partition_key = update.partition_key;
                // this partition may still be on disk so check there before
                // telling our client it doesn't exist
                match self
                    .block_on_load(partition_key, &meta, UnsortedQuery::Update(update), true)
                    .await
                {
                    // wait for this partition to be loaded and this query replayed
                    Parking::Parked => return None,
                    // too many queries are parked on this table to park another
                    Parking::Shed => return self.shed_parked_write(meta),
                    // the read could not be asked for, so this query answers with why
                    Parking::Failed(error) => return refuse(meta, error),
                    Parking::Absent => (),
                }
                // we didn't find any data to update
                let action = ResponseAction::Update(false);
                // cast this action to a response
                let response = Response {
                    id: meta.id,
                    index: meta.index,
                    data: action,
                    end: meta.end,
                };
                // theres nothing to update so return our response
                Some((meta.client, meta.id, meta.stamps, response))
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
    ///   ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md)), and a write of a table that
    ///   declares no order names its key once its cluster reads that
    ///   ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// # Errors
    ///
    /// Fails if the intent cannot be archived, which fails this write and nothing else.
    pub fn build_intent(
        &self,
        query: &UnsortedQuery<R>,
        form: crate::server::tables::IntentForm,
    ) -> Result<Option<(u64, Vec<u8>)>, ServerError>
    where
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
        <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: rkyv::Deserialize<
            <R as ShoalTableSupport>::UpdateData,
            Strategy<Pool, rkyv::rancor::Error>,
        >,
    {
        use crate::server::tables::IntentForm;
        // a write names its key beside its identity, a declared table's within the bound its log keeps, or is
        // refused by name before it is proposed (items 441 and 453)
        if let Some(error) = query.names_error() {
            return Err(ServerError::Shoal(crate::server::errors::ShoalError::OrderEntry(error)));
        }
        // a declared table's row whose entry passes its bound is refused by name before it is
        // proposed; its copies would refuse it at apply too (F164)
        if R::DECLARED_ORDER {
            let row = match query {
                UnsortedQuery::Insert { row, .. } => Some(row),
                UnsortedQuery::Conditional(conditional) => match &conditional.write {
                    UnsortedWrite::Insert { row, .. } => Some(row),
                    _ => None,
                },
                _ => None,
            };
            if let Some(row) = row {
                let entry = crate::shared::order::with_scratch(|key| {
                    let mut cover = Vec::new();
                    row.order_entry(row.get_partition_key(), key, &mut cover)
                });
                if let Err(error) = entry {
                    return Err(ServerError::Shoal(crate::server::errors::ShoalError::OrderEntry(error)));
                }
            }
        }
        // a read proposes nothing
        if matches!(query, UnsortedQuery::Get(_) | UnsortedQuery::Exists(_) | UnsortedQuery::Aggregate(_)) {
            return Ok(None);
        }
        // a table that declares no order names its write's key once every member reads a named intent; a
        // declared table's plain intents name theirs already (item 453)
        let key = match query {
            UnsortedQuery::Insert { row, .. } => row.get_partition_key(),
            UnsortedQuery::Delete { key, .. } => *key,
            UnsortedQuery::Update(update) => update.partition_key,
            UnsortedQuery::Conditional(conditional) => conditional.partition_key(),
            UnsortedQuery::Get(_) | UnsortedQuery::Exists(_) | UnsortedQuery::Aggregate(_) => return Ok(None),
        };
        let intent = match (form, R::DECLARED_ORDER) {
            (IntentForm::Named(bound), false) => UnsortedIntents::Named {
                named: match query {
                    UnsortedQuery::Insert { row, .. } => NamedUnsortedIntent::Insert(row.clone()),
                    UnsortedQuery::Delete { key, names } => NamedUnsortedIntent::Delete {
                        partition_key: *key,
                        names: names.clone(),
                    },
                    UnsortedQuery::Update(update) => NamedUnsortedIntent::Update { update: update.clone(), bound },
                    UnsortedQuery::Conditional(conditional) => NamedUnsortedIntent::Conditional {
                        conditional: conditional.clone(),
                        bound,
                    },
                    UnsortedQuery::Get(_) | UnsortedQuery::Exists(_) | UnsortedQuery::Aggregate(_) => return Ok(None),
                },
            },
            // the plain intents, an update bound where the form bounds it (item 378)
            (form, _) => match query {
                UnsortedQuery::Insert { row, .. } => UnsortedIntents::Insert(row.clone()),
                UnsortedQuery::Delete { key, names } => UnsortedIntents::<R>::delete(*key, names),
                UnsortedQuery::Update(update) => match form.bound() {
                    Some(bound) => UnsortedIntents::Bounded {
                        bounded: BoundedUnsortedUpdate {
                            update: UnsortedUpdateIntent::of(update.clone()),
                            bound,
                        },
                    },
                    None => UnsortedIntents::<R>::update(update.clone()),
                },
                // a conditional write carries its condition to every replica, which judges it at apply in
                // committed order, and an update under one its bound too
                UnsortedQuery::Conditional(conditional) => match (form.bound(), &conditional.write) {
                    (Some(bound), UnsortedWrite::Update(_)) => UnsortedIntents::BoundedConditional {
                        bounded: BoundedUnsortedConditional {
                            conditional: UnsortedConditionalIntent::of(conditional.clone()),
                            bound,
                        },
                    },
                    _ => UnsortedIntents::Conditional(UnsortedConditionalIntent::of(conditional.clone())),
                },
                UnsortedQuery::Get(_) | UnsortedQuery::Exists(_) | UnsortedQuery::Aggregate(_) => return Ok(None),
            },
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
    pub fn apply(&mut self, command: &Command, generation: u64, skip_disk: bool) -> ApplyStep
    where
        for<'a> <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
        <<R as ShoalTableSupport>::UpdateData as Archive>::Archived: rkyv::Deserialize<
            <R as ShoalTableSupport>::UpdateData,
            Strategy<Pool, rkyv::rancor::Error>,
        >,
    {
        // the generation the partition is stamped with is the WAL's
        self.generation = generation;
        self.storage.observe_generation(generation);
        // an archive is accessed at its alignment, which a command's payload does not promise
        let mut aligned = AlignedVec::<16>::with_capacity(command.payload.len());
        aligned.extend_from_slice(&command.payload);
        // validated: the bytes crossed a process boundary
        let intent = match UnsortedIntents::<R>::access(&aligned) {
            Ok(intent) => intent,
            Err(error) => {
                return ApplyStep::Refused(format!(
                    "the command's payload is not an unsorted intent: {error}"
                ))
            }
        };
        // a plain intent of a declared table names its key, and is judged by it, as it has been since
        // item 441; a plain intent of any other table names none and is applied unjudged, as a build before
        // item 453 applies it; a named intent is judged by the name it carries
        let plain = R::DECLARED_ORDER;
        // decode what this command asks for and apply it
        match intent {
            ArchivedUnsortedIntents::Insert(archived) => match decode::<R>(archived, "row") {
                // replace whatever this rows partition held, judged as a declared table's always is
                Ok(row) => self.apply_insert(row, plain, generation, skip_disk),
                Err(refused) => refused,
            },
            ArchivedUnsortedIntents::Delete { partition_key, names } => {
                match decode::<R::KeyNames>(names, "key names") {
                    // delete the row under this key, reading it first if it may be on disk
                    Ok(names) => {
                        let names = names.judged().cloned().unwrap_or_default();
                        self.apply_delete(partition_key.to_native(), &names, plain, generation, skip_disk)
                    }
                    Err(refused) => refused,
                }
            }
            ArchivedUnsortedIntents::Update(archived) => match decode::<UnsortedUpdateIntent<R>>(archived, "update") {
                // update the row under this key, reading it first if it may be on disk
                Ok(update) => self.apply_update(update.into_query(), None, plain, generation, skip_disk),
                Err(refused) => refused,
            },
            ArchivedUnsortedIntents::Conditional(archived) => {
                match decode::<UnsortedConditionalIntent<R>>(archived, "conditional write") {
                    // judge it and apply the write it guarded, held to no row bound
                    Ok(conditional) => {
                        self.apply_conditional(conditional.into_query(), None, plain, generation, skip_disk)
                    }
                    Err(refused) => refused,
                }
            }
            ArchivedUnsortedIntents::Bounded { bounded } => {
                // decode the update this command carries, and the bound it carries beside it
                let bound = bounded.bound.to_native();
                match decode::<UnsortedUpdateIntent<R>>(&bounded.update, "update") {
                    // update the row under this key unless it would grow past the bound it carries (item 378)
                    Ok(update) => self.apply_update(update.into_query(), Some(bound), plain, generation, skip_disk),
                    Err(refused) => refused,
                }
            }
            ArchivedUnsortedIntents::BoundedConditional { bounded } => {
                // decode the write and the condition it is applied under, and the bound beside them
                let bound = bounded.bound.to_native();
                match decode::<UnsortedConditionalIntent<R>>(&bounded.conditional, "conditional write") {
                    // judge it and apply the write it guarded, an update held to the bound it carries (item 378)
                    Ok(conditional) => {
                        self.apply_conditional(conditional.into_query(), Some(bound), plain, generation, skip_disk)
                    }
                    Err(refused) => refused,
                }
            }
            // a named write is judged by the name it carries on every copy alike (item 453)
            ArchivedUnsortedIntents::Named { named } => match decode::<NamedUnsortedIntent<R>>(&**named, "named write") {
                Ok(NamedUnsortedIntent::Insert(row)) => self.apply_insert(row, true, generation, skip_disk),
                Ok(NamedUnsortedIntent::Delete { partition_key, names }) => {
                    self.apply_delete(partition_key, &names, true, generation, skip_disk)
                }
                Ok(NamedUnsortedIntent::Update { update, bound }) => {
                    self.apply_update(update, Some(bound), true, generation, skip_disk)
                }
                Ok(NamedUnsortedIntent::Conditional { conditional, bound }) => {
                    self.apply_conditional(conditional, Some(bound), true, generation, skip_disk)
                }
                Err(refused) => refused,
            },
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
    /// * `named` - Whether its key is held to its name, as a declared table's always is and every other
    ///   table's named intent is ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether a read of its partition was tried already
    fn apply_conditional(
        &mut self,
        conditional: UnsortedConditional<R>,
        bound: Option<u64>,
        named: bool,
        generation: u64,
        skip_disk: bool,
    ) -> ApplyStep {
        // get the key of the partition this write is to
        let key = conditional.partition_key();
        // an insert is judged for a collision before its condition, so a colliding write is refused by name
        // whatever another key's row would say to it (F164, item 453)
        if let (true, UnsortedWrite::Insert { row, .. }) = (named, &conditional.write) {
            let resident = self.partitions.get(&key);
            if resident.is_none() && !skip_disk {
                return ApplyStep::NeedsLoad(key);
            }
            let collides = match &self.order {
                Some(order) => match order::judge_insert(order, row, key, resident, false, true) {
                    order::InsertJudged::TooLong(_) => return refused_by(ConditionRefusal::OrderEntry),
                    judged => judged == order::InsertJudged::Collision,
                },
                None => self.judge_undeclared_insert(row, key, true) == order::NamedJudged::Collision,
            };
            if collides {
                self.note_collision(key);
                return refused_by(ConditionRefusal::KeyCollision);
            }
        }
        // and a delete or an update of a key is held to its name before its condition, refused by name on every
        // copy whatever another key's row would say (items 441 and 453)
        let names = match &conditional.write {
            UnsortedWrite::Insert { .. } => None,
            UnsortedWrite::Delete { names, .. } => Some(names),
            UnsortedWrite::Update(update) => Some(&update.names),
        };
        if let (true, Some(names)) = (named, names) {
            match self.partitions.get(&key) {
                Some(partition) if !partition.is_named(names) => {
                    self.note_collision(key);
                    return refused_by(ConditionRefusal::KeyCollision);
                }
                Some(_) => (),
                // the row may be on disk, which only a read can say
                None if !skip_disk => return ApplyStep::NeedsLoad(key),
                None => (),
            }
        }
        // judge the condition against the state every earlier command left
        let judged = match self.partitions.get(&key) {
            // the partition is resident, so judge its row where it lies
            Some(partition) => partition.judge(&conditional.condition),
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
            UnsortedWrite::Insert { row, .. } => self.apply_insert(row, named, generation, skip_disk),
            UnsortedWrite::Delete { partition_key, names } => {
                self.apply_delete(partition_key, &names, named, generation, skip_disk)
            }
            UnsortedWrite::Update(update) => self.apply_update(update, bound, named, generation, skip_disk),
        }
    }

    /// Apply a committed insert, replacing whatever its partition held
    ///
    /// An insert into a declared table is judged first, and refused if another key's partition has
    /// its identity in its tablet; its entry is put in the same apply as its row (F164).
    ///
    /// # Arguments
    ///
    /// * `row` - The row to insert
    /// * `judged` - Whether it is judged against another key's partition, as a declared table's insert always
    ///   is and every other table's named insert is ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether a read of its partition was tried already
    fn apply_insert(&mut self, row: R, judged: bool, generation: u64, skip_disk: bool) -> ApplyStep {
        // build the partition this row is now the whole of
        let key = row.get_partition_key();
        // an insert judged against what this copy holds, the same on every copy: a declared table's by its
        // index, every other table's named insert by its partition's live row
        let judged = match (&self.order, judged) {
            (Some(order), _) => {
                let may_hold = self.storage.may_hold_archived(key);
                match order::judge_insert(order, &row, key, self.partitions.get(&key), may_hold, skip_disk) {
                    order::InsertJudged::Collision => {
                        order.note_collision();
                        return refused_by(ConditionRefusal::KeyCollision);
                    }
                    order::InsertJudged::TooLong(_) => return refused_by(ConditionRefusal::OrderEntry),
                    order::InsertJudged::NeedsLoad => return ApplyStep::NeedsLoad(key),
                    judged => Some(judged),
                }
            }
            (None, true) => match self.judge_undeclared_insert(&row, key, skip_disk) {
                order::NamedJudged::Collision => {
                    self.note_collision(key);
                    return refused_by(ConditionRefusal::KeyCollision);
                }
                order::NamedJudged::NeedsLoad => return ApplyStep::NeedsLoad(key),
                order::NamedJudged::Put => None,
            },
            (None, false) => None,
        };
        if let (Some(order), Some(order::InsertJudged::Put)) = (&self.order, judged) {
            order::put_judged(order, key, generation);
        }
        let partition = UnsortedPartition::new(key, row);
        let new_size = partition.size;
        let wrapped = MaybeLoaded::Loaded {
            partition: Box::new(partition),
            generation,
        };
        // replace what was there and charge the difference
        let diff = match self.partitions.insert(key, wrapped) {
            Some(old) => new_size.cast_signed() - old.size().cast_signed(),
            None => new_size.cast_signed(),
        };
        adjust_memory_usage(&self.memory_usage, diff);
        // a partition holding a write no archive has yet is not evictable
        self.lru.borrow_mut().pop(&(self.table_name, key));
        ApplyStep::Done(CommandResult {
            kind: ResultKind::Insert,
            ok: true,
        })
    }

    /// Apply a committed delete, tombstoning its partition's row if it has one
    ///
    /// # Arguments
    ///
    /// * `key` - The key of the partition to delete
    /// * `names` - What its key is named by beside its identity (items 441 and 453)
    /// * `judged` - Whether its key is held to its name, as a declared table's always is and every other
    ///   table's named delete is (item 453)
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether to answer without reading, because a read was already tried
    fn apply_delete(&mut self, key: u64, names: &KeyEncodings, judged: bool, generation: u64, skip_disk: bool) -> ApplyStep {
        // tombstone the row if there is a live one to tombstone
        let deleted = match self.partitions.get_mut(&key) {
            Some(partition) => {
                if partition.is_tombstoned() {
                    false
                } else if judged && !partition.is_named(names) {
                    // another key's row of this identity is refused by name on every copy, its frame kept out
                    // of every archive: a compactor would fold it by its identity over the other key's row
                    // (items 441 and 453)
                    match &self.order {
                        Some(order) => order.note_collision(),
                        None => order::note_key_collision(self.table_name, key),
                    }
                    return refused_by(ConditionRefusal::KeyCollision);
                } else {
                    // a declared table's entry goes in the same apply as its row (F164)
                    if let Some(order) = &self.order {
                        order::remove_partition(order, partition, generation);
                    }
                    let before = partition.size();
                    *partition = MaybeLoaded::Loaded {
                        partition: Box::new(UnsortedPartition::tombstone(key)),
                        generation,
                    };
                    adjust_memory_usage(
                        &self.memory_usage,
                        partition.size().cast_signed() - before.cast_signed(),
                    );
                    true
                }
            }
            // the row may be on disk, which only a read can say
            None if !skip_disk => return ApplyStep::NeedsLoad(key),
            None => false,
        };
        // a partition holding a write no archive has yet is not evictable
        if deleted {
            self.lru.borrow_mut().pop(&(self.table_name, key));
        }
        ApplyStep::Done(CommandResult {
            kind: ResultKind::Delete,
            ok: deleted,
        })
    }

    /// Apply a committed update to its partition's row if it has one
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply
    /// * `bound` - The largest row it may leave, if it is held to one: an update that would grow its row
    ///   past it is refused by name, the same on every copy
    ///   ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    /// * `judged` - Whether its key is held to its name, as a declared table's always is and every other
    ///   table's named update is ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether to answer without reading, because a read was already tried
    fn apply_update(
        &mut self,
        mut update: UnsortedUpdate<R>,
        bound: Option<u64>,
        judged: bool,
        generation: u64,
        skip_disk: bool,
    ) -> ApplyStep {
        // update the row if there is a live one to update
        let key = update.partition_key;
        let updated = match self.partitions.get_mut(&key) {
            Some(partition) => {
                if partition.is_tombstoned() {
                    false
                } else if judged && !partition.is_named(&update.names) {
                    // another key's row of this identity is refused by name on every copy, its frame kept out
                    // of every archive (items 441 and 453)
                    match &self.order {
                        Some(order) => order.note_collision(),
                        None => order::note_key_collision(self.table_name, key),
                    }
                    return refused_by(ConditionRefusal::KeyCollision);
                } else {
                    // a declared table's update is held to its entry's bound before it changes
                    // anything, and its moved cover put in the same apply (F164)
                    let judged = match &self.order {
                        Some(_) => match order::judge_update(partition, &update.update) {
                            order::UpdateJudged::TooLong(_) => return refused_by(ConditionRefusal::OrderEntry),
                            judged => judged,
                        },
                        None => order::UpdateJudged::Unchanged,
                    };
                    // the update applied unless it would grow its row past its bound, which every copy
                    // measures alike, before its entry moves (item 378)
                    let before = partition.size();
                    let loaded = match partition.update_bounded(&mut update, bound) {
                        Ok(Bounded::Updated(loaded)) => loaded,
                        Ok(Bounded::TooLarge) => return refused_by(ConditionRefusal::RowTooLarge),
                        Err(error) => {
                            return ApplyStep::Refused(format!(
                                "the resident archive does not decode: {error}"
                            ))
                        }
                    };
                    // and the cover it moved put in the same apply (F164)
                    if let (Some(order), order::UpdateJudged::Put) = (&self.order, judged) {
                        order::put_judged(order, key, generation);
                    }
                    if let Some(loaded) = loaded {
                        *partition = MaybeLoaded::Loaded {
                            partition: Box::new(loaded),
                            generation,
                        };
                    } else if let MaybeLoaded::Loaded {
                        generation: stamped,
                        ..
                    } = partition
                    {
                        *stamped = generation;
                    }
                    adjust_memory_usage(
                        &self.memory_usage,
                        partition.size().cast_signed() - before.cast_signed(),
                    );
                    true
                }
            }
            // the row may be on disk, which only a read can say
            None if !skip_disk => return ApplyStep::NeedsLoad(key),
            None => false,
        };
        // a partition holding a write no archive has yet is not evictable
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
    /// flight; false if storage has nothing for it.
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
        let level = LoadLevel::apply();
        let will_load = self
            .storage
            // one row, never in pieces, so never a merge's (O201)
            // an apply's, run at Standard and answered at System (F174, Resolved #513)
            .load_partition(self.table_name, partition_key, span, false, level.clone(), &self.loader_tx)
            .await?;
        if will_load {
            self.loading.insert(partition_key);
            self.load_levels.insert(partition_key, level);
        }
        Ok(will_load)
    }

    /// Hash the applied state, for a fixture comparing replicas at a common boundary
    ///
    /// Every live row hashed as its partition key and its archived bytes, and the hashes
    /// summed, so the digest is of the set of rows and not of their order or of which shard
    /// holds them: a table dealt over two executors and the same rows on one digest the same,
    /// which is what an import is judged by
    /// ([F49](../../../../docs/src/features/backup-and-recovery.md)). A resident copy and one
    /// still in its archive hash the same. A partition that is not resident is read from its
    /// archive, so a replica that holds nothing in memory - one just restarted, or one that
    /// just installed a snapshot - hashes the same state as one that applied every write
    /// itself ([F43](../../../../docs/src/features/node-recovery.md)); a resident copy shadows
    /// the archived one, since it is the newer of the two. Returns how many rows there are and
    /// the hash.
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
            // a resident row as it is, an archived one read back
            let bytes = match self.partitions.get(&key) {
                Some(MaybeLoaded::Loaded { partition, .. }) => match &partition.row {
                    MaybeRow::Row(row) => RkyvSupport::serialize(row)?,
                    MaybeRow::Tombstone => continue,
                },
                Some(MaybeLoaded::Accessible(read)) => match &read.archived().row {
                    ArchivedMaybeRow::Row(row) => match <R as RkyvSupport>::deserialize(row) {
                        Ok(row) => RkyvSupport::serialize(&row)?,
                        Err(_) => continue,
                    },
                    ArchivedMaybeRow::Tombstone => continue,
                },
                // not resident: the archive's copy is the state
                None => {
                    let Some(read) = self.storage.load_partition_direct(key).await? else {
                        continue;
                    };
                    let archived = <UnsortedPartition<R> as RkyvSupport>::access(&read)?;
                    match &archived.row {
                        ArchivedMaybeRow::Row(row) => match <R as RkyvSupport>::deserialize(row) {
                            Ok(row) => RkyvSupport::serialize(&row)?,
                            Err(_) => continue,
                        },
                        ArchivedMaybeRow::Tombstone => continue,
                    }
                }
            };
            rows += 1;
            // the row's own hash, summed: the order and the shard are not in it
            let mut fold = Vec::with_capacity(8 + bytes.len());
            fold.extend_from_slice(&key.to_le_bytes());
            fold.extend_from_slice(&bytes);
            acc = acc.wrapping_add(gxhash::gxhash64(&fold, 0));
        }
        Ok((rows, acc))
    }

    /// Compare this shard's order index of the table with the table's live partitions, resident and
    /// archived: what a test and a scrub hold the index to
    /// ([F164](../../../../docs/src/features/order-index-at-apply.md))
    ///
    /// Every live partition's entry is made from its row, a resident one as it is and an archived one
    /// read back, and every live entry of the index read in order; each set is held to the other.
    /// Reads from disk, so it is for a quiet table and a check, never a query's path.
    ///
    /// # Errors
    ///
    /// An archived partition or an index page that cannot be read.
    pub async fn check_order(&self) -> Result<crate::server::replication::OrderCheck, ServerError> {
        let mut check = crate::server::replication::OrderCheck::default();
        // a table that declares no order keeps no index to check
        let Some(index) = &self.order else {
            return Ok(check);
        };
        check.declared = true;
        // every live partition's entry, made from its row
        let mut keys: Vec<u64> = self.partitions.keys().copied().collect();
        keys.extend(self.storage.archived_keys().await?);
        keys.sort_unstable();
        keys.dedup();
        let mut expected: BTreeMap<Vec<u8>, (u64, Vec<u8>)> = BTreeMap::new();
        let (mut key_buf, mut cover_buf) = (Vec::new(), Vec::new());
        for key in keys {
            let made = match self.partitions.get(&key) {
                Some(partition) => partition.order_entry(&mut key_buf, &mut cover_buf),
                None => {
                    let Some(read) = self.storage.load_partition_direct(key).await? else {
                        continue;
                    };
                    let archived = <UnsortedPartition<R> as RkyvSupport>::access(&read)?;
                    match &archived.row {
                        ArchivedMaybeRow::Row(row) => R::order_entry_archived(row, key, &mut key_buf, &mut cover_buf),
                        ArchivedMaybeRow::Tombstone => Ok(false),
                    }
                }
            };
            if let Ok(true) = made {
                check.partitions += 1;
                expected.insert(key_buf.clone(), (key, cover_buf.clone()));
            }
        }
        // every live entry of the index, in order
        let mut actual: BTreeMap<Vec<u8>, (u64, Vec<u8>)> = BTreeMap::new();
        let mut read = crate::server::tables::storage::fs::order_index::RangeRead::default();
        let mut lower = vec![0u8];
        let upper = vec![0x10u8];
        loop {
            index.range(&lower, &upper, 4096, &mut read).await?;
            for at in 0..read.len() {
                actual.insert(read.key(at).to_vec(), (read.id(at), read.cover(at).to_vec()));
            }
            match read.resume() {
                Some(resume) => lower = resume.to_vec(),
                None => break,
            }
        }
        check.entries = actual.len() as u64;
        // each set held to the other
        for (encoding, (id, cover)) in &expected {
            match actual.get(encoding) {
                None => check.missing += 1,
                Some((found, _)) if found != id => check.wrong += 1,
                Some((_, found)) if found != cover => check.wrong += 1,
                Some(_) => (),
            }
        }
        check.extra = actual.keys().filter(|encoding| !expected.contains_key(*encoding)).count() as u64;
        Ok(check)
    }

    /// Take a canonical cut of some tablets: hash what is resident, collect what is archived
    ///
    /// The loop's half of a scrub ([F44](../../../../docs/src/features/repair.md)): every
    /// resident partition of the tablets is hashed here, as its key, its row count and its row
    /// re-serialized, and every archived partition that is not resident is collected with a
    /// handle to read it by. A resident copy shadows the archived one, since it is the newer.
    /// Unlike [`Self::digest`] this reads nothing from disk on the loop and never sees archive
    /// bytes as such, so two replicas with the same rows agree however their archives lie.
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    ///
    /// # Errors
    ///
    /// Fails if an archive a collected record is in cannot be opened.
    pub async fn canonical_cut(&self, tablets: &[u16]) -> Result<PendingDigest, ServerError> {
        let mut resident_keys = HashSet::new();
        let mut resident = BTreeMap::new();
        // every resident partition of the tablets, hashed as the row it holds, read from those
        // tablets' maps alone
        let held = tablets
            .iter()
            .filter_map(|tablet| self.partitions.tablet_map(*tablet))
            .flat_map(|map| map.iter());
        for (key, entry) in held {
            // a resident copy is the state whatever the archive holds
            resident_keys.insert(*key);
            let bytes = match entry {
                MaybeLoaded::Loaded { partition, .. } => match &partition.row {
                    MaybeRow::Row(row) => Some(RkyvSupport::serialize(row)?),
                    MaybeRow::Tombstone => None,
                },
                MaybeLoaded::Accessible(read) => match &read.archived().row {
                    // a row that does not read back is left out, as before; one that does not
                    // write back fails the cut, since it would be left out on one replica alone
                    ArchivedMaybeRow::Row(row) => match <R as RkyvSupport>::deserialize(row) {
                        Ok(row) => Some(RkyvSupport::serialize(&row)?),
                        Err(_) => None,
                    },
                    ArchivedMaybeRow::Tombstone => None,
                },
            };
            if let Some(digest) = hash_partition(*key, bytes.iter().map(|bytes| bytes.as_slice())) {
                resident.insert(*key, digest);
            }
        }
        // a declared table's index of the tablets copied and pinned here at the cut, beside every
        // resident partition's entry, so the read holds the index to the rows as they stood (F165)
        let order = self.order_cut(tablets);
        // what is archived and not resident, with the handles to read it by
        let archived = self.storage.archived_cut(tablets, &resident_keys).await?;
        Ok(PendingDigest {
            resident,
            // an unsorted partition is its one row, so a resident copy is always whole
            overlays: BTreeMap::new(),
            archived,
            hasher: Self::hash_archived,
            order,
        })
    }

    /// This table's order index on this shard, none when it declares no order (F165)
    #[must_use]
    pub fn order_index(&self) -> Option<Rc<crate::server::tables::storage::fs::order_index::OrderIndex>> {
        self.order.clone()
    }

    /// Make an archived record of the table, a whole partition at its alignment, into its order index
    /// entry; false for a tombstone or a record that does not read back
    /// ([F165](../../../../docs/src/features/order-index-carried.md))
    ///
    /// # Arguments
    ///
    /// * `bytes` - The record
    /// * `key` - The partition's identity
    /// * `encoding` - Where its encoding is written
    /// * `cover` - Where its cover is written
    fn encode_archived_record(
        bytes: &[u8],
        key: u64,
        encoding: &mut Vec<u8>,
        cover: &mut Vec<u8>,
    ) -> Result<bool, crate::shared::order::OrderEntryError> {
        // every caller verified the record, so one that does not read back holds no row to index
        let Ok(archived) = <UnsortedPartition<R> as RkyvSupport>::access(bytes) else {
            return Ok(false);
        };
        match &archived.row {
            ArchivedMaybeRow::Row(row) => R::order_entry_archived(row, key, encoding, cover),
            ArchivedMaybeRow::Tombstone => Ok(false),
        }
    }

    /// A declared table's order index of some tablets copied and pinned now, with every resident
    /// partition's entry, for a scrub's cut to hold its index to its rows ([F165](../../../../docs/src/features/order-index-carried.md))
    ///
    /// Copies the delta's entries of the tablets and makes the resident partitions' entries on the
    /// loop, with nothing awaited, so both are the table as it stood at the cut.
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    fn order_cut(&self, tablets: &[u16]) -> Option<crate::server::replication::digest::OrderCut> {
        // a table that declares no order keeps no index
        let index = self.order.clone()?;
        let encoder: crate::server::tables::storage::fs::map::OrderEncodeFn = Self::encode_archived_record;
        // each tablet's entries as they stand, copied and pinned
        let mut snapshots = Vec::with_capacity(tablets.len());
        for tablet in tablets {
            let mut read = crate::server::tables::storage::fs::order_index::RangeRead::default();
            let lower = tablet.to_be_bytes();
            let upper = tablet.saturating_add(1).to_be_bytes();
            if let Some(pinned) = index.snapshot(&lower, &upper, &mut read) {
                snapshots.push((*tablet, pinned, read));
            }
        }
        // and every resident partition's entry, a resident copy being the state
        let mut expected = Vec::new();
        let (mut key_buf, mut cover_buf) = (Vec::new(), Vec::new());
        for map in tablets.iter().filter_map(|tablet| self.partitions.tablet_map(*tablet)) {
            for (key, partition) in map.iter() {
                if let Ok(true) = partition.order_entry(&mut key_buf, &mut cover_buf) {
                    expected.push((key_buf.clone(), *key, cover_buf.clone()));
                }
            }
        }
        Some(crate::server::replication::digest::OrderCut {
            index,
            encoder,
            tablets: tablets.to_vec(),
            snapshots,
            expected,
        })
    }

    /// Hash one archived partition's bytes canonically
    ///
    /// An unsorted partition is its one row, so its cut takes no overlay; a resident copy is the
    /// newer if one is ever handed in, as a walk's fold takes it.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    /// * `archived` - The record's payload, verified, if it has one
    /// * `resident` - A resident copy's bytes, if one is ever handed in
    fn hash_archived(
        key: u64,
        archived: Option<&[u8]>,
        resident: Option<&[u8]>,
    ) -> Result<Option<PartitionDigest>, ServerError> {
        // a resident copy is the newer, and nothing is nothing to hash
        let Some(bytes) = resident.or(archived) else {
            return Ok(None);
        };
        // the record is read back as the row it holds and re-serialized, never hashed as it lies
        let archived = <UnsortedPartition<R> as RkyvSupport>::access(bytes)?;
        let row = match &archived.row {
            ArchivedMaybeRow::Row(row) => Some(RkyvSupport::serialize(
                &<R as RkyvSupport>::deserialize(row)?,
            )?),
            ArchivedMaybeRow::Tombstone => None,
        };
        Ok(hash_partition(
            key,
            row.iter().map(|bytes| bytes.as_slice()),
        ))
    }

    /// Every resident partition of some tablets, as its key and archived bytes
    ///
    /// What a volatile group's snapshot is cut from
    /// ([F43](../../../../docs/src/features/node-recovery.md)): a tombstone is a deleted row
    /// and is not there, and an archived copy is read back as the row it holds.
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
                MaybeLoaded::Loaded { partition, .. } => match &partition.row {
                    MaybeRow::Row(_) => rkyv::to_bytes::<rkyv::rancor::Error>(&**partition)
                        .map(|bytes| bytes.to_vec()),
                    MaybeRow::Tombstone => continue,
                },
                MaybeLoaded::Accessible(read) => match &read.archived().row {
                    ArchivedMaybeRow::Row(_) => Ok(read.as_bytes().to_vec()),
                    ArchivedMaybeRow::Tombstone => continue,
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
    /// ([F87](../../../../docs/src/features/tablet-walk.md)). A resident partition is captured
    /// whole, since an unsorted partition is one row wherever it is held, and a tombstone hides
    /// its archived copy.
    ///
    /// # Arguments
    ///
    /// * `bounds` - What the page asks for
    ///
    /// # Errors
    ///
    /// Fails if a resident partition cannot be serialized.
    pub fn walk(&self, bounds: &WalkBounds) -> Result<PendingWalk, ServerError> {
        // the tablet's own map, and nothing of any other tablet
        let map = self.partitions.tablet_map(bounds.tablet);
        // the capture's clock of its parts, by the wall, from its keys to its view
        // ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
        let mut clock = CaptureClock::start();
        let keys = map.into_iter().flat_map(|map| map.keys().copied());
        // how one resident partition is captured, a planned page's named by its size and copied never
        let capture = |key: u64| {
            let Some(entry) = map.and_then(|map| map.get(&key)) else {
                return Ok(None);
            };
            // a planned page names its live partitions by the size the table counts and copies
            // nothing, each encoded later in a step of the loop (M23)
            if bounds.plan {
                let live = match entry {
                    MaybeLoaded::Loaded { partition, .. } => matches!(partition.row, MaybeRow::Row(_)),
                    MaybeLoaded::Accessible(read) => matches!(read.archived().row, ArchivedMaybeRow::Row(_)),
                };
                return Ok(Some(if live {
                    Captured::Planned {
                        overlay: false,
                        live: true,
                        estimate: entry.size() as u64,
                    }
                } else {
                    Captured::Shadow
                }));
            }
            let captured = match entry {
                MaybeLoaded::Loaded { partition, .. } => match &partition.row {
                    MaybeRow::Row(_) => Captured::Whole {
                        rows: 1,
                        bytes: StepCopy::from(RkyvSupport::serialize(&**partition)?),
                        strip: false,
                    },
                    MaybeRow::Tombstone => Captured::Shadow,
                },
                MaybeLoaded::Accessible(read) => match &read.archived().row {
                    ArchivedMaybeRow::Row(_) => Captured::Whole {
                        rows: 1,
                        bytes: StepCopy::from(aligned(read.as_bytes())),
                        strip: false,
                    },
                    ArchivedMaybeRow::Tombstone => Captured::Shadow,
                },
            };
            Ok(Some(captured))
        };
        let (mut resident, end, looked_up) = match &bounds.keys {
            // a walk of named keys looks each of them up alone, in the order it names them, never at the
            // tablet's other keys nor at a saved position of them
            // ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
            Some(named) => PendingWalk::capture_named(named, &mut clock, capture)?,
            // its resident partitions in the range, in order, until the page's bounds are met, from where
            // the page before it left the tablet's keys while no key was added since (F150)
            None => {
                let place = self.partitions.saved_place(bounds.tablet);
                PendingWalk::capture_saving(bounds, place, keys, &mut clock, capture)?
            }
        };
        // a count's live partition is its one row, counted where it lies and never encoded: what the
        // capture planned is taken as counted in a pass of its own, so the capture's own code is every
        // other page's, which a branch inside it took out of line and slowed by a third
        // ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
        if bounds.counts {
            for (_, captured) in resident.iter_mut() {
                if let Captured::Planned { overlay: false, live: true, estimate } = *captured {
                    *captured = Captured::Counted {
                        rows: 1,
                        overlay: false,
                        estimate,
                    };
                }
            }
        }
        // the archive's view of the same range, or of the same named keys in their order, taken with
        // nothing awaited since the capture; a page of fields alone reads a partition's fields record
        // where it has one (F155)
        let archived = match &bounds.keys {
            Some(named) => self.storage.archived_walk_points(named.clone()),
            None => self.storage.archived_walk(bounds.start, end, &bounds.read_on),
        }
        .fields_only(bounds.fields);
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
        .with_looked_up(looked_up)
        .with_parts(parts);
        // a count's archived partition is its one row, taken from its entry and never read
        // ([O185](../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
        Ok(if bounds.counts {
            page.with_entry_rows(Self::entry_rows)
        } else {
            page
        })
    }

    /// An archived partition's live rows from its entry alone: one for a whole record, which every
    /// unsorted partition an archive holds is, and none for anything else, which is read
    /// ([O185](../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
    ///
    /// An unsorted partition is one row, never written as fragments or pieces, and a merge prunes one
    /// whose row was deleted rather than archiving its tombstone (`apply_intents`), so an entry the map
    /// names holds one live row. Only a fixture's `ERASE` writes a tombstone as a record, which a count
    /// then counts as the row its merge wrote; a scrub is what finds it.
    ///
    /// # Arguments
    ///
    /// * `chain` - Where the page's view says the partition's records are
    fn entry_rows(chain: &crate::server::tables::storage::fs::map::ChainEntry) -> Option<u32> {
        // a fields record beside the base is the same row, and anything more is read to be sure
        chain.is_single().then_some(1)
    }

    /// An encode step of some planned partitions, each as a fresh lookup of its key finds it: one
    /// row each, the first taken whole as [`walk_row`](Self::walk_row) takes it and each after it
    /// whole into the room the step has left, or not at all; their archives' views are their page's
    /// to take after the step, never the step's (M23, [F137](../../../../docs/src/features/encode-steps-together.md))
    ///
    /// # Arguments
    ///
    /// * `batch` - What the step asks for
    /// * `out` - Where each key's answer goes
    ///
    /// # Errors
    ///
    /// Fails if a loaded partition cannot be serialized.
    pub fn encode_batch(
        &self,
        batch: &EncodeBatch,
        out: &mut Vec<Option<Captured>>,
    ) -> Result<EncodeTook, ServerError> {
        // a step of whole rows, its page's spec, if any, holding none of them (O188)
        self.encode_batch_spec(batch, out, None, None)
    }

    /// An encode step of some planned partitions for a page whose spec filters or projects: each loaded row
    /// held to its filter on the loop, dropped there or built as its projection `P`, every other row taken
    /// as [`encode_batch`](Self::encode_batch) takes it
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
    ///
    /// A row held as its archive's bytes is shared as before, its filter and projection the page's task's,
    /// since sharing it copies nothing on the loop; a listing's page, which has no spec, takes it as its
    /// fields ([O190](../../../../docs/src/appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)).
    ///
    /// # Arguments
    ///
    /// * `batch` - What the step asks for, its page's spec among it
    /// * `out` - Where each key's answer goes
    ///
    /// # Errors
    ///
    /// Fails if the page's spec is not this table's, or a loaded row or its projection cannot be serialized.
    pub fn encode_batch_as<P>(
        &self,
        batch: &EncodeBatch,
        out: &mut Vec<Option<Captured>>,
    ) -> Result<EncodeTook, ServerError>
    where
        P: ShoalProjection<Row = R>,
    {
        // the page's spec as this table's own, read once at its admission (O176)
        let spec = match batch.spec {
            Some(spec) => Some(spec.of::<R>()?),
            None => None,
        };
        // a page of whole rows builds no projection, and one that projects builds `P` from each kept row
        let project = |row: &R, serializer: &mut StepSerializer<'_>| {
            serializer.serialize(&P::from_row(row), std::mem::size_of::<<P as Archive>::Archived>() + PROJECTED_SLACK)
        };
        let projector: Option<&Projector<'_, R>> = if P::IDENTITY.is_some() { None } else { Some(&project) };
        self.encode_batch_spec(batch, out, spec, projector)
    }

    /// An encode step of some planned partitions, each loaded row held to a spec if one is given
    /// (M23, F137, O188)
    ///
    /// # Arguments
    ///
    /// * `batch` - What the step asks for
    /// * `out` - Where each key's answer goes
    /// * `spec` - The page's spec, which each loaded row is held to on the loop, if any
    /// * `projector` - How a kept row is built as its page's projection and serialized, none for whole rows
    ///
    /// # Errors
    ///
    /// Fails if a loaded row or its projection cannot be serialized.
    fn encode_batch_spec(
        &self,
        batch: &EncodeBatch,
        out: &mut Vec<Option<Captured>>,
        spec: Option<&HeldSpec<R>>,
        projector: Option<&Projector<'_, R>>,
    ) -> Result<EncodeTook, ServerError> {
        // the tablet's own map, and nothing of any other tablet
        let map = self.partitions.tablet_map(batch.tablet);
        encode_batch(
            batch,
            out,
            |key| map.and_then(|map| map.get(&key)),
            |entry, _, serializer| match Self::held_row(entry, spec, projector, serializer, u64::MAX)? {
                // the first is taken whatever its bytes, as every step's first is
                Some(EncodeFit::Taken(captured, _)) => Ok(captured),
                _ => Self::walk_row(entry, batch.fields, serializer),
            },
            |entry, room, serializer| {
                // a deleted row hides its archived copy and needs no room
                let live = match entry {
                    MaybeLoaded::Loaded { partition, .. } => matches!(partition.row, MaybeRow::Row(_)),
                    MaybeLoaded::Accessible(read) => matches!(read.archived().row, ArchivedMaybeRow::Row(_)),
                };
                if !live {
                    return Ok(EncodeFit::Taken(Captured::Shadow, 0));
                }
                // one row, and its bytes as the table counts them or as its archive holds them
                if room.rows == 0 {
                    return Ok(EncodeFit::Untaken { by_rows: true });
                }
                // a loaded row held to its page's spec: dropped, or its projection if it fits (O188)
                if let Some(fit) = Self::held_row(entry, spec, projector, serializer, room.bytes)? {
                    return Ok(fit);
                }
                let bytes = match entry {
                    MaybeLoaded::Loaded { .. } => entry.size() as u64,
                    MaybeLoaded::Accessible(read) => read.as_bytes().len() as u64,
                };
                if bytes > room.bytes {
                    return Ok(EncodeFit::Untaken { by_rows: false });
                }
                Ok(EncodeFit::Taken(Self::walk_row(entry, batch.fields, serializer)?, 1))
            },
        )
    }

    /// A loaded live row held to its page's spec on the loop: dropped if its filter drops it, built as its
    /// projection and serialized if the page projects and the projection fits the bytes left, or none for a
    /// row taken as its step takes any, whole, shared or a shadow
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
    ///
    /// # Arguments
    ///
    /// * `entry` - The partition, as the table holds it
    /// * `spec` - The page's spec, if its rows are held to it on the loop
    /// * `projector` - How a kept row is built as its page's projection, none for whole rows
    /// * `serializer` - The step's serializer
    /// * `room` - The bytes the step has left for it
    ///
    /// # Errors
    ///
    /// Fails if its projection cannot be serialized.
    fn held_row(
        entry: &MaybeLoaded<UnsortedPartition<R>>,
        spec: Option<&HeldSpec<R>>,
        projector: Option<&Projector<'_, R>>,
        serializer: &mut StepSerializer<'_>,
        room: u64,
    ) -> Result<Option<EncodeFit>, ServerError> {
        // only a loaded live row of a page that holds its rows to its spec
        let (Some(spec), MaybeLoaded::Loaded { partition, .. }) = (spec, entry) else {
            return Ok(None);
        };
        let MaybeRow::Row(row) = &partition.row else {
            return Ok(None);
        };
        // the page's bounds count it as its whole row, whatever it comes to
        let estimate = partition.size as u64;
        // a row the filter drops copies nothing and hands nothing out, read here as the task would read it
        if !spec.keeps(row) {
            return Ok(Some(EncodeFit::Taken(Captured::Dropped { estimate }, 1)));
        }
        // a page of whole rows takes a kept row whole, as every step does
        let Some(project) = projector else {
            return Ok(None);
        };
        // and a page that projects builds its projection here, into a buffer about its archived size, and
        // leaves it for a step of its own if it does not fit what the step has left
        let bytes = project(row, serializer)?;
        if bytes.len() as u64 > room {
            return Ok(Some(EncodeFit::Untaken { by_rows: false }));
        }
        Ok(Some(EncodeFit::Taken(Captured::Projected { bytes, estimate }, 1)))
    }

    /// One planned row as an encode step takes it: a loaded one serialized whole, one held as its
    /// archive's bytes shared, either as its fields for a page of fields alone, and a deleted one a shadow
    /// (M23, [F158](../../../../docs/src/features/bucket-listing-on-the-shard.md),
    /// [O190](../../../../docs/src/appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page))
    ///
    /// An unsorted partition is one row, which a step takes whole, nothing of it copied on the loop
    /// but a loaded row's serialization, or a row's fields
    /// ([W5](../../../../docs/src/future-work/scans/tablet-reader.md#4-encode-resident-partitions-in-steps-on-the-loop)).
    /// A page of fields alone reads none of the bytes a row keeps apart, resident or archived, so a
    /// listing's resident row of inline objects is never serialized or shared with their bytes: a
    /// loaded row's fields are cloned from it, and since O190 those of a row a get left resident as
    /// its archive's bytes are deserialized from where it lies, its inline bytes never read. Since
    /// [O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
    /// a loaded row is written through its step's serializer into a buffer reserved at its counted
    /// size, so it is allocated once and never grown.
    ///
    /// # Arguments
    ///
    /// * `entry` - The partition, as the table holds it
    /// * `fields` - Whether the page reads fields alone
    /// * `serializer` - The step's serializer
    ///
    /// # Errors
    ///
    /// Fails if a loaded partition, or a row's fields, cannot be serialized, or an archived row's fields
    /// cannot be deserialized.
    fn walk_row(
        entry: &MaybeLoaded<UnsortedPartition<R>>,
        fields: bool,
        serializer: &mut StepSerializer<'_>,
    ) -> Result<Captured, ServerError> {
        // a deleted row hides its archived copy either way
        match entry {
            MaybeLoaded::Loaded { partition, .. } => match &partition.row {
                MaybeRow::Row(row) => Ok(Captured::Whole {
                    rows: 1,
                    // its fields for a page of fields alone, where it keeps any bytes apart, the
                    // same partition as its fields record holds it (F155, F158); either reserved at
                    // the size the table counts it by, which is more than it archives to (O188)
                    bytes: match (fields && !crate::server::faults::resident_whole()).then(|| row.fields_apart()).flatten() {
                        Some(apart) => {
                            let apart = UnsortedPartition::new(partition.key, apart);
                            serializer.serialize(&apart, apart.size)?
                        }
                        None => serializer.serialize(&**partition, partition.size)?,
                    },
                    strip: false,
                }),
                MaybeRow::Tombstone => Ok(Captured::Shadow),
            },
            MaybeLoaded::Accessible(read) => match &read.archived().row {
                ArchivedMaybeRow::Row(row) => {
                    // its fields for a page of fields alone, made where the row lies and never reading the
                    // bytes it keeps apart, the same partition as a loaded row's fields (O190)
                    let apart = if fields && R::KEEPS_FIELDS_APART && !crate::server::faults::resident_whole() {
                        R::fields_apart_archived(row)?
                    } else {
                        None
                    };
                    match apart {
                        Some(apart) => {
                            // serialized as the loaded arm's fields are, at the size the table counts them
                            let apart = UnsortedPartition::new(read.archived().key.to_native(), apart);
                            Ok(Captured::Whole {
                                rows: 1,
                                bytes: serializer.serialize(&apart, apart.size)?,
                                strip: false,
                            })
                        }
                        // a row that keeps nothing apart, or a page of whole rows, shares it uncopied
                        None => Ok(Captured::Shared {
                            pieces: vec![crate::server::tables::SharedRecord::from(read.shared_record())],
                        }),
                    }
                }
                ArchivedMaybeRow::Tombstone => Ok(Captured::Shadow),
            },
        }
    }

    /// An unsorted partition's pieces, which it never has: one row is one step, and needs no fold
    /// (M23)
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key, for the error
    /// * `_parts` - The parts, which no step of this table makes
    /// * `_archived` - Its archive, unread
    /// * `_steps` - The page's steps
    /// * `_room` - The fold's room on its page's draws, never drawn on
    fn walk_pieces<'a>(
        key: u64,
        _parts: Vec<WalkPart>,
        _archived: Option<crate::server::tables::storage::fs::ChainRead<crate::server::tables::partitions::RecordBytes>>,
        _steps: &'a mut crate::server::steps::Steps,
        _room: crate::server::tables::walk::FoldRoom<'a>,
    ) -> crate::server::tables::walk::WalkFolding<'a> {
        // always refused, since a step takes an unsorted partition whole
        Box::pin(async move {
            Err(ServerError::GlommioGeneric(format!(
                "unsorted partition {key:016x} was folded in pieces, which one row never is"
            )))
        })
    }

    /// Make the partition a walk hands out from an archived record
    ///
    /// An unsorted partition is one row, so a resident copy is always whole and is never folded;
    /// an archived record is handed out as it lies if its row is live, never copied
    /// ([F134](../../../../docs/src/features/walked-records-uncopied.md)).
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key, for an error
    /// * `archived` - A look at the record its archive holds, if it has one, which validates it unless
    ///   an earlier look kept that it was
    ///   ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    /// * `resident` - A resident copy, which an unsorted table never asks to fold
    fn walk_fold(
        key: u64,
        archived: Option<Look<'_>>,
        resident: Option<&[u8]>,
    ) -> Result<Option<Folded>, ServerError> {
        // a resident copy is the newer, if one is ever handed in, and an archived record is looked at
        // through what an earlier look kept of it, if it kept anything (O173)
        let look = match (resident, archived) {
            (Some(bytes), _) => Look::bytes(bytes),
            (None, Some(look)) => look,
            (None, None) => return Ok(None),
        };
        // validated before it is handed out, unless an earlier look kept that it was, and left out if
        // its row was deleted
        let partition = look
            .archived::<crate::server::tables::partitions::ArchivedUnsortedPartition<R>>()
            .map_err(|error| {
                ServerError::GlommioGeneric(format!(
                    "walked partition {key:016x} does not validate: {error}"
                ))
            })?;
        match (&partition.row, resident) {
            // a resident copy handed in is copied, and an archived record is handed out as it lies
            (ArchivedMaybeRow::Row(_), Some(bytes)) => Ok(Some(Folded::Made(1, aligned(bytes)))),
            (ArchivedMaybeRow::Row(_), None) => Ok(Some(Folded::AsItLies(1))),
            (ArchivedMaybeRow::Tombstone, _) => Ok(None),
        }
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
            // an unsorted partition is one row, so what is in memory is all of it
            let live = match entry {
                MaybeLoaded::Loaded { partition, .. } => matches!(partition.row, MaybeRow::Row(_)),
                MaybeLoaded::Accessible(read) => matches!(read.archived().row, ArchivedMaybeRow::Row(_)),
            };
            (*id, if live { ResidentSize::Whole(entry.size() as u64) } else { ResidentSize::Deleted })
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
            MaybeLoaded::Loaded { partition, .. } => match &partition.row {
                MaybeRow::Row(row) => sizes::key_of(row).map(ResidentKey::Named),
                MaybeRow::Tombstone => Ok(ResidentKey::Deleted),
            },
            MaybeLoaded::Accessible(read) => Ok(match &read.archived().row {
                ArchivedMaybeRow::Row(row) => ResidentKey::Named(row.values_of(&sizes::key_fields::<R>())),
                ArchivedMaybeRow::Tombstone => ResidentKey::Deleted,
            }),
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
            let mut aligned = AlignedVec::<16>::with_capacity(bytes.len());
            aligned.extend_from_slice(&bytes);
            let archived = <UnsortedPartition<R> as RkyvSupport>::access(&aligned)?;
            let partition: UnsortedPartition<R> =
                <UnsortedPartition<R> as RkyvSupport>::deserialize(archived)?;
            partitions.push((key, partition));
        }
        self.evict_tablets(tablets);
        let generation = self.generation;
        for (key, partition) in partitions {
            // a record with nothing live in it is absence, not a partition
            if !matches!(partition.row, MaybeRow::Row(_)) {
                continue;
            }
            let size = crate::tables::partitions::PartitionSupport::size(&partition);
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
    /// # Arguments
    ///
    /// * `generation` - The newest generation that has been compacted
    /// * `partitions` - The partitions to consider marking as evictable
    #[instrument(name = "PersistentTable::mark_evictable", skip(self, partitions), fields(partition_count = partitions.len()))]
    pub fn mark_evictable(&mut self, generation: u64, partitions: Vec<u64>) {
        let mut marked = 0;
        // track how far our data has been compacted
        self.flushed_generation = self.flushed_generation.max(generation);
        // check each partition that we find might be evictable now
        for partition in partitions {
            // try to get this partition
            if let Some(maybe_loaded) = self.partitions.get(&partition) {
                // check if this partition is now evictable
                if maybe_loaded.is_evictable(generation) {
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
        // once per flush per shard, so it is detail rather than news
        // ([O66](../../../../../docs/src/appendix/optimizations.md#o66-a-partitioned-peer-floods-the-log))
        event!(
            Level::DEBUG,
            marked,
            flushed_generation = self.flushed_generation
        );
    }

    /// Evict partitions from memory
    #[instrument(name = "PersistentTable::evict", skip_all, fields(victim_count = victims.len()))]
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

impl<T: ShoalUnsortedTable + RkyvSupport> IntentReadSupport<T> for UnsortedPartition<T>
where
    <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
    <T::UpdateData as Archive>::Archived:
        rkyv::Deserialize<T::UpdateData, Strategy<Pool, rkyv::rancor::Error>>,
    for<'a> <T as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    for<'a> <<T as ShoalTableSupport>::UpdateData as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    /// A tombstone: a partition whose one row was deleted
    fn erased(key: u64) -> Self {
        UnsortedPartition::tombstone(key)
    }

    /// An insert or a delete replaces an unsorted partition's one row whole
    ///
    /// `apply_intents` sets the partition anew on an insert and drops it on a delete, so a
    /// fold that begins with either holds the same partition, and the same `deleted_here`,
    /// whatever was loaded, and every intent after it is folded over that. A conditional
    /// write never qualifies, even one whose write is an insert: its condition is judged
    /// against the row the fold holds, which is the archived one when it comes first
    /// ([O150](../../../../docs/src/appendix/optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole)).
    ///
    /// # Arguments
    ///
    /// * `first` - The first intent a merge folds for a partition
    fn replaces_whole(first: &Self::Intent) -> bool {
        matches!(first, UnsortedIntents::Insert(_) | UnsortedIntents::Delete { .. })
    }

    /// Whether an intent removes its partition's row
    ///
    /// # Arguments
    ///
    /// * `intent` - The intent
    fn deletes(intent: &Self::Intent) -> bool {
        matches!(intent, UnsortedIntents::Delete { .. })
    }

    /// Validate and deserialize a partition archived whole
    ///
    /// # Arguments
    ///
    /// * `bytes` - The partition's archived bytes
    fn decode(bytes: &[u8]) -> Result<Self, ServerError> {
        Ok(<Self as RkyvSupport>::deserialize(<Self as RkyvSupport>::access(bytes)?)?)
    }

    /// A partition keeps its row's bytes apart when its row does (F155)
    const KEEPS_FIELDS_APART: bool = T::KEEPS_FIELDS_APART;

    /// The partition of the row without the bytes it keeps apart, archived, or none for a
    /// tombstone or a row that holds none (F155)
    fn fields_record(&self) -> Result<Option<AlignedVec>, ServerError> {
        // a tombstone keeps nothing, and a row its type says keeps nothing apart is its own fields
        let MaybeRow::Row(row) = &self.row else {
            return Ok(None);
        };
        let Some(fields) = row.fields_apart() else {
            return Ok(None);
        };
        // the same partition, its row without those bytes, archived as a record is
        let partition = UnsortedPartition::new(self.key, fields);
        Ok(Some(<Self as RkyvSupport>::serialize(&partition)?))
    }

    /// The intent type to use
    type Intent = UnsortedIntents<T>;

    /// A partition of one row is never cut into records, so a merge places nothing of it (O167)
    type Place = ();

    /// Name the partitions an intent needs loaded before it can be replayed
    ///
    /// # Arguments
    ///
    /// * `read` - The intent to name the partitions of
    /// * `to_load` - The set of partition keys to add to
    fn scan_keys(read: &ReadResult, to_load: &mut HashSet<u64>) -> Result<(), ServerError> {
        // access our data
        let intent = UnsortedIntents::<T>::access(read)?;
        // only an update needs its base row to already be there
        match intent {
            // a declared table's delete removes its row's entry, which only its row can say (F164)
            ArchivedUnsortedIntents::Delete { partition_key, .. } if T::DECLARED_ORDER => {
                to_load.insert(partition_key.to_native());
            }
            // we don't need to load inserts or deletes to replay its intent
            ArchivedUnsortedIntents::Insert(_) | ArchivedUnsortedIntents::Delete { .. } => (),
            // we need the data loaded in order to update it
            ArchivedUnsortedIntents::Update(update) => {
                to_load.insert(update.partition_key.to_native());
            }
            // a condition is judged against the row, so the row has to be there to judge
            ArchivedUnsortedIntents::Conditional(conditional) => {
                to_load.insert(conditional.partition_key());
            }
            // a bounded write is judged against its row too (item 378)
            ArchivedUnsortedIntents::BoundedConditional { bounded } => {
                to_load.insert(bounded.conditional.partition_key());
            }
            ArchivedUnsortedIntents::Bounded { bounded } => {
                to_load.insert(bounded.update.partition_key.to_native());
            }
            // a named write as its plain twin: an update or a conditional is judged against its row, and a
            // table that names its writes declares no order, so its insert and delete need nothing (item 453)
            ArchivedUnsortedIntents::Named { named } => match &**named {
                ArchivedNamedUnsortedIntent::Insert(_) | ArchivedNamedUnsortedIntent::Delete { .. } => (),
                ArchivedNamedUnsortedIntent::Update { update, .. } => {
                    to_load.insert(update.partition_key.to_native());
                }
                ArchivedNamedUnsortedIntent::Conditional { conditional, .. } => {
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
        // access our data
        let archived = UnsortedIntents::<T>::access(read)?;
        // deserialize it, since every intent but a delete is read into rows anyway
        let intent = rkyv::deserialize::<UnsortedIntents<T>, rkyv::rancor::Error>(archived)?;
        // and add it to our map
        Self::replay_intent(intent, generation, partitions, memory_usage, stats, order)
    }

    /// Apply an intent to this partition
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
    ) -> ShouldPrune {
        // start from this partitions current archive copy if it has one, since an
        // update can target a row whose insert was compacted generations ago
        let mut maybe_partition = loaded.remove(&key);
        // a delete here drops the partition outright rather than tombstoning it, so
        // without remembering that this batch is what dropped it an update that
        // correctly lost its row looks exactly like one whose insert we lost
        let mut deleted_here = false;
        // apply all of our intents to this partition
        for intent in intents {
            // a conditional write is judged against the partition as this fold has left it,
            // which is the state it was judged against at apply, and only a write whose
            // condition held is folded, as the plain write it guarded
            // ([F68](../../../../docs/src/features/conditional-writes.md)); a bounded update keeps
            // the bound it carried, which it is judged against again below (item 378)
            let (intent, bound) = intent.unbounded();
            let intent = match intent {
                UnsortedIntents::Conditional(conditional) => {
                    // judge the condition against the row this fold holds, if any
                    let judged = match &maybe_partition {
                        Some(partition) => partition.judge(&conditional.condition),
                        None => conditional.condition.judge(None),
                    };
                    // a refused write changed nothing, so it is not folded
                    if judged.is_err() {
                        continue;
                    }
                    UnsortedIntents::guarded_intent(conditional.write)
                }
                plain => plain,
            };
            // apply this intent to our partition
            match intent {
                // a conditional, bounded or named write was made plain above
                UnsortedIntents::Conditional(_)
                | UnsortedIntents::Bounded { .. }
                | UnsortedIntents::BoundedConditional { .. }
                | UnsortedIntents::Named { .. } => {
                    unreachable!("a conditional, bounded or named intent was made plain")
                }
                UnsortedIntents::Insert(row) => {
                    // insert a new partition
                    maybe_partition = Some(Self::new(key, row));
                    // this partition is live again, so a later miss is not a delete
                    deleted_here = false;
                }
                UnsortedIntents::Delete { .. } => {
                    maybe_partition = None;
                    // remember that this batch is what took this partition
                    deleted_here = true;
                }
                UnsortedIntents::Update(update) => {
                    // apply this update if we have a partition
                    let mut update = update.into_query();
                    match &mut maybe_partition {
                        Some(partition) => match partition.update_within(&mut update, bound) {
                            // applied to a live row
                            Ok(Some(true)) => (),
                            // a false here means this partition is a tombstone, which
                            // is the delete working rather than data going missing
                            Ok(Some(false)) => stats.updates_after_delete += 1,
                            // an update past the bound it carried was refused at apply, as it is
                            // here, so it is not folded (item 378)
                            Ok(None) => (),
                            // a row whose archive cannot be measured was refused at apply too
                            Err(error) => {
                                tracing::warn!("Skipping an update to partition {key} whose row cannot be measured: {error}");
                            }
                        },
                        // a delete in this batch took this partition, so dropping
                        // this update is that delete working rather than a loss
                        None if deleted_here => stats.updates_after_delete += 1,
                        // this updates base row is gone, so there is nothing to
                        // apply it to and nothing we can do but drop it
                        None => {
                            tracing::warn!("Skipping update intent for missing partition {}", key);
                            // this one really is data we no longer have
                            stats.orphaned_updates += 1;
                        }
                    }
                }
            }
        }
        // only insert this partition if we ended with live row data
        match maybe_partition {
            // a tombstone is never written to an archive, the partition is pruned instead
            Some(partition) if !partition.is_tombstoned() => {
                // insert this partition
                loaded.insert(key, partition);
                // we have a partition still so this partition should not be pruned
                ShouldPrune::No
            }
            // we do not have a partition so prune it
            _ => ShouldPrune::Yes,
        }
    }

    /// Get the partition key for a specific intent
    fn partition_key_and_intent(read: &ReadResult) -> Result<(u64, UnsortedIntents<T>), ServerError>
    where
        for<'a> ArchivedUnsortedIntents<T>: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // try to deserialize this row from our intent log
        let archived = <Self::Intent as RkyvSupport>::access(&read)?;
        // deserialize this intent
        let intent = rkyv::deserialize::<UnsortedIntents<T>, rkyv::rancor::Error>(archived)?;
        // get this intent entries partition key
        let partition_key = intent.partition_key();
        Ok((partition_key, intent))
    }

    /// Get the partition key for an intent that arrived as bytes, validating them first
    fn partition_key_and_intent_checked(
        bytes: &[u8],
    ) -> Result<(u64, UnsortedIntents<T>), ServerError>
    where
        for<'a> ArchivedUnsortedIntents<T>: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // an archive is accessed at its alignment, which a command's payload does not promise
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);
        // validated, since the bytes crossed a process boundary
        let archived = <Self::Intent as RkyvSupport>::access(&aligned)?;
        let intent = rkyv::deserialize::<UnsortedIntents<T>, rkyv::rancor::Error>(archived)?;
        let partition_key = intent.partition_key();
        Ok((partition_key, intent))
    }
}

impl<T: ShoalUnsortedTable + RkyvSupport> UnsortedPartition<T>
where
    <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
    <T::UpdateData as Archive>::Archived:
        rkyv::Deserialize<T::UpdateData, Strategy<Pool, rkyv::rancor::Error>>,
    for<'a> <T as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    for<'a> <<T as ShoalTableSupport>::UpdateData as Archive>::Archived:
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
        intent: UnsortedIntents<T>,
        generation: u64,
        partitions: &mut ResidentPartitions<MaybeLoaded<Self>>,
        memory_usage: &mut Arc<RefCell<usize>>,
        stats: &mut RecoveryStats,
        order: Option<&crate::server::tables::storage::fs::order_index::OrderIndex>,
    ) -> Result<(), ServerError> {
        // add this intent to our map
        match intent {
            UnsortedIntents::Insert(row) => {
                // get the partition key for this row
                let key = row.get_partition_key();
                // a declared table's entry put as its apply put it, over whatever entry the
                // partition held then (F164)
                if let Some(order) = order {
                    order::put_row_over(order, &row, key, partitions.get(&key), generation);
                }
                // build a new partition for this row
                let partition = UnsortedPartition::new(key, row);
                // charge what the partition holds, which is what an eviction releases: the
                // row and the partition's own fields, never the row alone (item 196)
                let size = partition.size;
                // insert this new partition
                match partitions.insert(
                    key,
                    MaybeLoaded::Loaded {
                        partition: Box::new(partition),
                        generation,
                    },
                ) {
                    // if we had an existing partition then get the difference in size
                    Some(old) => {
                        // calculate the change in size
                        let size_diff = size.cast_signed() - old.size().cast_signed();
                        // do a saturating add on our memory usage
                        let new_size = memory_usage.borrow().saturating_add_signed(size_diff);
                        // adjust our memory usage correctly
                        *memory_usage.borrow_mut() = new_size;
                    }
                    // we did not have an existing partition so just increment our sizes
                    None => *memory_usage.borrow_mut() += size,
                }
            }
            UnsortedIntents::Delete { partition_key, .. } => {
                // a declared table's entry removed with its row, which the start loaded (F164)
                if let (Some(order), Some(partition)) = (order, partitions.get(&partition_key)) {
                    order::remove_partition(order, partition, generation);
                }
                // build the tombstone for this deleted partition, since the pre-delete
                // copy may still be in an archive that has not been compacted yet
                let tombstone = UnsortedPartition::tombstone(partition_key);
                // get the size of our tombstone
                let size = tombstone.size;
                // wrap our tombstone as a loaded partition
                let wrapped = MaybeLoaded::Loaded {
                    partition: Box::new(tombstone),
                    generation,
                };
                // replace this partition with its tombstone
                match partitions.insert(partition_key, wrapped) {
                    // if we had an existing partition then get the difference in size
                    Some(old) => {
                        // calculate the change in size
                        let size_diff = size.cast_signed() - old.size().cast_signed();
                        // do a saturating add on our memory usage
                        let new_size = memory_usage.borrow().saturating_add_signed(size_diff);
                        // adjust our memory usage correctly
                        *memory_usage.borrow_mut() = new_size;
                    }
                    // we did not have an existing partition so just increment our sizes
                    None => *memory_usage.borrow_mut() += size,
                }
            }
            UnsortedIntents::Update(update) => {
                // the update this plain intent applies
                let update = update.into_query();
                // try to get the partition containing our target row
                match partitions.get_mut(&update.partition_key) {
                    // update this row
                    Some(partition) => {
                        // an update onto a deleted row is dropped, but that is the
                        // delete working rather than data going missing
                        if partition.is_tombstoned() {
                            // count this as a drop that cost us nothing
                            stats.updates_after_delete += 1;
                        }
                        // get the size of not yet updated partition
                        let old_size = partition.size();
                        // update our row in place if its loaded or by replacement if its not
                        if let Some(loaded) = partition.update(&update)? {
                            // replace our old partition with its updated data
                            *partition = MaybeLoaded::Loaded {
                                partition: Box::new(loaded),
                                generation,
                            };
                        }
                        // a declared table's entry put as the update left it (F164)
                        if let Some(order) = order {
                            order::put_partition(order, partition, update.partition_key, generation);
                        }
                        // calculate the change in size
                        let size_diff = partition.size().cast_signed() - old_size.cast_signed();
                        // do a saturating add on our memory usage
                        let new_size = memory_usage.borrow().saturating_add_signed(size_diff);
                        // adjust our total memory usage based on our newly updated row
                        *memory_usage.borrow_mut() = new_size;
                    }
                    // This updates base row is neither resident nor on disk, so the
                    // insert it was built on is gone. Skip it rather than crashing a
                    // shard that would otherwise start.
                    None => {
                        tracing::warn!(
                            "Skipping update intent for missing partition {}",
                            update.partition_key
                        );
                        // this one really is data we no longer have
                        stats.orphaned_updates += 1;
                    }
                }
            }
            UnsortedIntents::Conditional(conditional) => {
                // judge the condition against the row as the replay so far left it
                let judged = match partitions.get(&conditional.partition_key()) {
                    Some(partition) => partition.judge(&conditional.condition),
                    None => conditional.condition.judge(None),
                };
                // a write whose condition held is replayed as the plain write it guarded
                if judged.is_ok() {
                    let guarded = UnsortedIntents::guarded_intent(conditional.write);
                    Self::replay_intent(guarded, generation, partitions, memory_usage, stats, order)?;
                }
            }
            UnsortedIntents::BoundedConditional { bounded } => {
                let BoundedUnsortedConditional { conditional, bound } = bounded;
                // judge the condition against the row as the replay so far left it
                let judged = match partitions.get(&conditional.partition_key()) {
                    Some(partition) => partition.judge(&conditional.condition),
                    None => conditional.condition.judge(None),
                };
                // a write whose condition held is replayed as the write it guarded, an update held to
                // the bound it carried (item 378)
                if judged.is_ok() {
                    let guarded = match conditional.write {
                        UnsortedWriteIntent::Update(update) => UnsortedIntents::Bounded {
                            bounded: BoundedUnsortedUpdate { update, bound },
                        },
                        write => UnsortedIntents::guarded_intent(write),
                    };
                    Self::replay_intent(guarded, generation, partitions, memory_usage, stats, order)?;
                }
            }
            UnsortedIntents::Bounded { bounded } => {
                let BoundedUnsortedUpdate { update, bound } = bounded;
                let mut update = update.into_query();
                // judged against the bound it carried on the row as the replay so far left it, as it
                // was at apply, and replayed as the plain update only if it was applied (item 378)
                let grows = match partitions.get_mut(&update.partition_key) {
                    Some(partition) => partition.grows_past(&mut update, bound)?,
                    None => false,
                };
                if !grows {
                    let plain = UnsortedIntents::update(update);
                    Self::replay_intent(plain, generation, partitions, memory_usage, stats, order)?;
                }
            }
            // a named write replays as its plain twin, held to the bound it carried: its name was judged at
            // apply, and a refused one never reached this log's archive (item 453)
            UnsortedIntents::Named { named } => {
                let plain = match named {
                    NamedUnsortedIntent::Insert(row) => UnsortedIntents::Insert(row),
                    NamedUnsortedIntent::Delete { partition_key, names } => UnsortedIntents::delete(partition_key, &names),
                    NamedUnsortedIntent::Update { update, bound } => UnsortedIntents::Bounded {
                        bounded: BoundedUnsortedUpdate {
                            update: UnsortedUpdateIntent::of(update),
                            bound,
                        },
                    },
                    NamedUnsortedIntent::Conditional { conditional, bound } => UnsortedIntents::BoundedConditional {
                        bounded: BoundedUnsortedConditional {
                            conditional: UnsortedConditionalIntent::of(conditional),
                            bound,
                        },
                    },
                };
                Self::replay_intent(plain, generation, partitions, memory_usage, stats, order)?;
            }
        }
        Ok(())
    }
}
