//! The queries for an unsorted table in shoal. This is a table where each
//! partition contains only a single row.

use rkyv::rancor::Strategy;
use rkyv::ser::allocator::ArenaHandle;
use rkyv::ser::sharing::Share;
use rkyv::util::AlignedVec;
use rkyv::with::{Map, Unshare};
use rkyv::{Archive, Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

use super::WriteCondition;
use crate::shared::aggregates::AggregateTerm;
use crate::shared::key_names::KeyEncodings;
use crate::shared::totals::terms_as_bytes;
use crate::shared::traits::{RkyvSupport, ShoalTableSupport, ShoalUnsortedTable};

/// The different types of queries for a single datatype
#[derive(Debug, Archive, Serialize, Deserialize, Clone)]
pub enum UnsortedQuery<T: ShoalUnsortedTable + std::fmt::Debug + RkyvSupport> {
    /// Insert a row into shoal
    Insert { key: u64, row: T },
    /// Get some data from shoal
    Get(UnsortedGet<T>),
    /// Delete a row from shoal
    Delete {
        /// The key of the partition to delete
        key: u64,
        /// What its key is named by beside its identity
        /// ([item 441](../../../../docs/src/appendix/resolved/key-named-beside-its-identity.md),
        /// [item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
        names: KeyEncodings,
    },
    /// Update a row in a shoal
    Update(UnsortedUpdate<T>),
    /// Check if data exists in shoal
    Exists(UnsortedExists<T>),
    /// Insert, delete or update a row only if the row stored under its key is as expected
    ///
    /// Appended rather than inserted, since rkyv derives this enum's wire representation from
    /// its order ([F68](../../../../docs/src/features/conditional-writes.md)).
    Conditional(UnsortedConditional<T>),
    /// Fold the rows a get would answer with into totals, and answer with those alone
    ///
    /// Appended for the reason a conditional write is, and behind a box so no other query's archive is larger
    /// for it ([F195](../../../../docs/src/features/partition-totals.md)).
    Aggregate(Box<UnsortedAggregate<T>>),
}

impl<T: ShoalUnsortedTable + std::fmt::Debug> UnsortedQuery<T> {
    /// The query for the totals of the rows this get would answer with
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    ///
    /// # Arguments
    ///
    /// * `terms` - What is asked of them beside how many there are
    ///
    /// # Errors
    ///
    /// Why it has none: it is no get, or it asks for some of its rows alone.
    pub fn into_total(self, terms: &[AggregateTerm]) -> Result<Self, &'static str> {
        let UnsortedQuery::Get(mut get) = self else {
            return Err("only a get's rows have totals");
        };
        // a limit cuts rows, and a total hands none out
        if get.limit.is_some() {
            return Err("a total takes no limit: it is of every row its keys and filters keep");
        }
        // no row is answered with, so which of its fields were asked for says nothing
        get.projection = T::Projection::default();
        Ok(UnsortedQuery::Aggregate(Box::new(UnsortedAggregate {
            get,
            terms: terms_as_bytes(terms),
        })))
    }

    /// Get the subset of each rows fields this query asked to be answered with
    ///
    /// Only a get returns rows, so every other query answers with the whole row it would have
    /// carried. That is the same answer a get that named no projection gives, which is what
    /// lets the database dispatch on this one value rather than on the query kind as well.
    pub fn projection(&self) -> T::Projection {
        // only a get returns rows there is a subset of
        match self {
            UnsortedQuery::Get(get) => get.projection,
            _ => T::Projection::default(),
        }
    }

    /// Get the most rows this query asked for, if it set a limit
    pub fn limit(&self) -> Option<usize> {
        // only a get returns rows that a limit could apply to
        match self {
            UnsortedQuery::Get(get) => get.limit,
            _ => None,
        }
    }

    /// The wire version this write's condition needs, or none if it is held by none
    ///
    /// A replicated one is refused until the cluster activates it
    /// ([F68](../../../../docs/src/features/conditional-writes.md),
    /// [F190](../../../../docs/src/features/conditions-on-any-field.md)).
    pub fn condition_wire(&self) -> Option<u8> {
        match self {
            UnsortedQuery::Conditional(conditional) => Some(conditional.condition.wire()),
            _ => None,
        }
    }

    /// Get the partitions this query named, in the order it named them
    ///
    /// This is the order the rows come back in, so the shard collecting the shares of a
    /// split query uses it to put them back together. Only a get returns rows there is an
    /// order to, so every other query names none.
    pub fn partition_keys(&self) -> &[u64] {
        // only a get returns rows whose order this could describe
        match self {
            UnsortedQuery::Get(get) => &get.partition_keys,
            // a total's shares fold to the same whatever order they are in
            _ => &[],
        }
    }

    /// Get every partition this query reads, writes or checks, whatever its kind
    ///
    /// What a client routing by topology sends a query by: unlike
    /// [`UnsortedQuery::partition_keys`], a write and an exists name their partitions here too
    /// ([F74](../../../../docs/src/features/client-routing.md)).
    pub fn route_keys(&self) -> &[u64] {
        // a get names several, every other query the one it changes or checks
        match self {
            UnsortedQuery::Get(get) => &get.partition_keys,
            UnsortedQuery::Aggregate(total) => &total.get.partition_keys,
            UnsortedQuery::Exists(exists) => std::slice::from_ref(&exists.partition_key),
            UnsortedQuery::Insert { key, .. } | UnsortedQuery::Delete { key, .. } => {
                std::slice::from_ref(key)
            }
            UnsortedQuery::Update(update) => std::slice::from_ref(&update.partition_key),
            UnsortedQuery::Conditional(conditional) => match &conditional.write {
                UnsortedWrite::Insert { key, .. } => std::slice::from_ref(key),
                UnsortedWrite::Delete { partition_key, .. } => std::slice::from_ref(partition_key),
                UnsortedWrite::Update(update) => std::slice::from_ref(&update.partition_key),
            },
        }
    }

    /// Why this query's names of its keys cannot be judged, if they cannot
    ///
    /// Every table's query names every key it reads or writes beside its identity, in buffers that hold
    /// together. A declared table's write names are no longer than an encoding's bound, since its name rides
    /// the log; a get or an exists naming a key past the bound simply names no row a table holds. A table
    /// that declares no order holds its names to no bound, so no key of it is refused for its length
    /// ([item 441](../../../../docs/src/appendix/resolved/key-named-beside-its-identity.md),
    /// [item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
    pub fn names_error(&self) -> Option<crate::shared::order::OrderEntryError> {
        use crate::shared::order::{OrderEntryError, MAX_ORDER_KEY};
        // the names a query carries, the keys they must cover, and whether they ride a log
        let (names, key, write) = match self {
            UnsortedQuery::Insert { .. } => return None,
            UnsortedQuery::Get(get) => {
                return (!get.names.covers(&get.partition_keys)).then_some(OrderEntryError::KeyUnnamed)
            }
            UnsortedQuery::Aggregate(total) => {
                let get = &total.get;
                return (!get.names.covers(&get.partition_keys)).then_some(OrderEntryError::KeyUnnamed);
            }
            UnsortedQuery::Exists(exists) => (&exists.names, exists.partition_key, false),
            UnsortedQuery::Delete { key, names } => (names, *key, true),
            UnsortedQuery::Update(update) => (&update.names, update.partition_key, true),
            UnsortedQuery::Conditional(conditional) => match &conditional.write {
                UnsortedWrite::Insert { .. } => return None,
                UnsortedWrite::Delete { partition_key, names } => (names, *partition_key, true),
                UnsortedWrite::Update(update) => (&update.names, update.partition_key, true),
            },
        };
        // every key named, then a declared table's write names held to the bound its log keeps
        if !names.covers(std::slice::from_ref(&key)) {
            return Some(OrderEntryError::KeyUnnamed);
        }
        let longest = names.longest();
        (T::DECLARED_ORDER && write && longest > MAX_ORDER_KEY).then_some(OrderEntryError::KeyTooLong(longest))
    }

    /// Whether this query changes the table, and so is proposed through its group's leader
    pub fn is_write(&self) -> bool {
        // everything but a read changes the table
        matches!(
            self,
            UnsortedQuery::Insert { .. }
                | UnsortedQuery::Delete { .. }
                | UnsortedQuery::Update(_)
                | UnsortedQuery::Conditional(_)
        )
    }
}

impl<T: ShoalUnsortedTable> RkyvSupport for UnsortedQuery<T> where
    for<'a> <T as ShoalTableSupport>::Filters: rkyv::Serialize<
        Strategy<rkyv::ser::Serializer<AlignedVec, ArenaHandle<'a>, Share>, rkyv::rancor::Error>,
    >
{
}

/// A single query tagged with client info
pub struct TaggedUnsortedQuery<R: ShoalUnsortedTable> {
    /// The id for this query
    pub id: Uuid,
    /// This queries index in the queries vec
    pub index: usize,
    /// The query to execute
    pub query: UnsortedQuery<R>,
}

impl<R: ShoalUnsortedTable> TaggedUnsortedQuery<R> {
    /// Create a new tagged query
    ///
    /// # Arguments
    ///
    /// * `id` - The id for this query's bundle
    /// * `index` - The index for this query in its parent bundle
    /// * `query` - The query to execute
    pub fn new(id: Uuid, index: usize, query: UnsortedQuery<R>) -> Self {
        Self { id, index, query }
    }
}

/// A get query
#[derive(Debug, Archive, Serialize, Deserialize, Clone)]
pub struct UnsortedGet<R: ShoalUnsortedTable> {
    /// The partition keys to get data from
    pub partition_keys: Vec<u64>,
    /// Any filters to apply to rows
    ///
    /// Shared rather than owned, so a copy of this get for some of its partitions, a share of it split
    /// across shards and a copy parked on one partition's read clone a count, never the filter's values
    /// ([O233](../../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)). Archived inline, as the owned filter it replaced was, so not a byte on the wire
    /// changed.
    #[rkyv(with = Map<Unshare>)]
    pub filters: Option<Arc<R::Filters>>,
    /// The number of rows to get at most
    pub limit: Option<usize>,
    /// The subset of each rows fields this get is asking to be answered with
    pub projection: R::Projection,
    /// What each key is named by beside its identity
    ///
    /// Kept by identity rather than beside each key, since a get's keys are deduplicated by identity
    /// before a table reads them ([item 441](../../../../docs/src/appendix/resolved/key-named-beside-its-identity.md),
    /// [item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
    pub names: KeyEncodings,
}

impl<R: ShoalUnsortedTable> UnsortedGet<R> {
    /// Create a get for just some of this gets partitions
    ///
    /// Everything but the partition keys and their names is copied as is, including the limit, and the
    /// filter is shared rather than copied ([O233](../../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)). The limit is deliberately not divided up, because each shard keeps the rows of the partitions this
    /// get named first, and the shard collecting their shares trims their union back down. Every name
    /// of a kept partition is kept, so a get naming two colliding keys still names both.
    ///
    /// # Arguments
    ///
    /// * `partition_keys` - The keys of the partitions this get should cover
    pub fn for_partitions(&self, partition_keys: Vec<u64>) -> Self {
        // the names of the partitions kept, before the keys move into the narrowed get
        let names = self.names.narrowed(&partition_keys);
        UnsortedGet {
            partition_keys,
            filters: self.filters.clone(),
            limit: self.limit,
            // a narrowed get answers with the same rows the get it came from asked for
            projection: self.projection,
            names,
        }
    }

    /// Create a single partition get from another get
    ///
    /// A get parks one of these for each partition it must read from disk, so it shares the get's filter
    /// rather than copying its values once a partition ([O233](../../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)).
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The key of the partition that needs to be loaded from disk
    pub fn to_blocked(&self, partition_key: u64) -> Self {
        // the get narrowed to this one partition, its filter shared
        self.for_partitions(vec![partition_key])
    }

    /// Check if we have already found every row this get asked for
    ///
    /// An unsorted partition holds at most one row, so this only ever bites on a get naming
    /// several partitions, or on a limit of zero.
    ///
    /// The rows are counted rather than inspected, so this says nothing about what a get is
    /// being answered with: a projected get fills its limit with the same number of rows an
    /// unprojected one does, and a get answering with rows it borrowed fills it with the same
    /// number as one answering with copies.
    ///
    /// # Arguments
    ///
    /// * `found` - How many rows this get has found so far
    pub fn limit_reached(&self, found: usize) -> bool {
        // check whether this get was given a limit at all
        match self.limit {
            // we are done once we hold as many rows as we were asked for
            Some(limit) => found >= limit,
            // a get with no limit can never fill
            None => false,
        }
    }
}

/// A query for the totals of the rows a get would answer with
/// ([F195](../../../../docs/src/features/partition-totals.md))
#[derive(Debug, Archive, Serialize, Deserialize, Clone)]
pub struct UnsortedAggregate<R: ShoalUnsortedTable> {
    /// The get whose rows are folded, which has no limit and no projection
    pub get: UnsortedGet<R>,
    /// What is folded of them beside their count, as [`terms_as_bytes`] writes it
    pub terms: Vec<u8>,
}

/// An exists query to check if data exists
#[derive(Debug, Archive, Serialize, Deserialize, Clone)]
pub struct UnsortedExists<R: ShoalUnsortedTable> {
    /// The partition keys to check for data in
    pub partition_key: u64,
    /// Any filters to apply to rows
    ///
    /// Shared rather than owned, so a copy of this exists for some of its partitions, a share of it split
    /// across shards and a copy parked on one partition's read clone a count, never the filter's values
    /// ([O233](../../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)). Archived inline, as the owned filter it replaced was, so not a byte on the wire
    /// changed.
    #[rkyv(with = Map<Unshare>)]
    pub filters: Option<Arc<R::Filters>>,
    /// What its key is named by beside its identity (items 441 and 453)
    pub names: KeyEncodings,
}

/// An update query for a single row in Shoal
#[derive(Debug, Archive, Serialize, Deserialize, Clone)]
pub struct UnsortedUpdate<T: ShoalUnsortedTable + RkyvSupport> {
    /// The key to the partition to update data in
    pub partition_key: u64,
    /// The updates to apply
    pub update: T::UpdateData,
    /// What its key is named by beside its identity
    ///
    /// Every copy holds the row it updates to the key it names at apply: a declared table's plain update
    /// intent carries it, and every other table's named intent (items 441 and 453).
    pub names: KeyEncodings,
}

impl<T: ShoalUnsortedTable> RkyvSupport for UnsortedUpdate<T> {}

/// The write a condition guards on an unsorted table
#[derive(Debug, Archive, Serialize, Deserialize, Clone)]
pub enum UnsortedWrite<T: ShoalUnsortedTable + RkyvSupport> {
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
        /// What its key is named by beside its identity (items 441 and 453)
        names: KeyEncodings,
    },
    /// Update the row stored under a key
    Update(UnsortedUpdate<T>),
}

impl<T: ShoalUnsortedTable> UnsortedWrite<T> {
    /// Get the key of the partition this write is to
    pub fn partition_key(&self) -> u64 {
        // every write names its partition, an insert beside its row
        match self {
            UnsortedWrite::Insert { key, .. } => *key,
            UnsortedWrite::Delete { partition_key, .. } => *partition_key,
            UnsortedWrite::Update(update) => update.partition_key,
        }
    }
}

/// A write to an unsorted table that is applied only if its condition holds
///
/// The condition is judged against the one row of the write's partition, at apply in committed
/// order ([F68](../../../../docs/src/features/conditional-writes.md)).
#[derive(Debug, Archive, Serialize, Deserialize, Clone)]
pub struct UnsortedConditional<T: ShoalUnsortedTable + RkyvSupport> {
    /// What the write expects to find stored under its key
    pub condition: WriteCondition<T>,
    /// The write to apply if the condition holds
    pub write: UnsortedWrite<T>,
}

impl<T: ShoalUnsortedTable> UnsortedConditional<T> {
    /// Get the key of the partition this write is to
    pub fn partition_key(&self) -> u64 {
        self.write.partition_key()
    }
}

impl<T: ShoalUnsortedTable> ArchivedUnsortedConditional<T> {
    /// Get the key of the partition this write is to, without deserializing it
    ///
    /// An insert carries its key beside its row, so no archived row is ever hashed to route
    /// one.
    pub fn partition_key(&self) -> u64 {
        // every write names its partition
        match &self.write {
            ArchivedUnsortedWrite::Insert { key, .. } => key.to_native(),
            ArchivedUnsortedWrite::Delete { partition_key, .. } => partition_key.to_native(),
            ArchivedUnsortedWrite::Update(update) => update.partition_key.to_native(),
        }
    }
}
