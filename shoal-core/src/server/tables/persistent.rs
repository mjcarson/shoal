//! Persistent tables cache hot data in memory while also storing data on disk.
//!
//! This means that data is retained through restarts at the cost of speed.

pub(crate) mod order;
pub(crate) mod sorted;
pub(crate) mod unsorted;

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use uuid::Uuid;

pub use sorted::PersistentSortedTable;
pub use unsorted::{intent_row, PersistentUnsortedTable};

use crate::server::messages::{Answer, QueryMetadata};
use crate::server::stage_profile::StageStamps;
use crate::shared::aggregates::{AggregateError, Partial};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::responses::{GetRows, Response, ResponseAction, ResponseError, RowGroup};
use crate::shared::row_ref::RowRef;
use crate::shared::totals::{terms_from_bytes, TotalAnswer};
use crate::shared::traits::{ShoalProjection, ShoalTableSupport};
use rkyv::Archive;
use tracing::{event, Level};

/// Replace what a query answered with the failure it was released with, if it was released by one
///
/// A query parked on a read that gave up is replayed rather than answered on the spot, because it
/// may still be parked on *another* partition — answering it here would put a second response at
/// an index that already has one. Applying the failure where the query finally produces a response
/// is what keeps it to exactly one, and keeps the `end` flag and the index the ones this query
/// would have answered with.
///
/// A query that produced nothing here is still parked, so it carries its failure onward untouched.
///
/// # Arguments
///
/// * `answered` - What executing the query produced, if anything
/// * `failed` - The failure this query was released with, if it was released by one
/// Wrap an answer that was always a value in the shape every query now answers in
///
/// Only a get can answer with rows, so only a get can answer with rows it did not copy. Every
/// other query already held its whole answer in a `bool`, and goes through here rather than
/// through a match at each of its call sites.
///
/// # Arguments
///
/// * `answered` - What the query produced, if it produced anything
pub(crate) fn open<P>(
    answered: Option<(Uuid, Uuid, StageStamps, Response<P>)>,
) -> Option<(Uuid, Uuid, StageStamps, Answer<Response<P>>)> {
    answered.map(|(client, id, stamps, response)| (client, id, stamps, Answer::Open(response)))
}

pub(crate) fn apply_failure<P>(
    answered: Option<(Uuid, Uuid, StageStamps, Answer<Response<P>>)>,
    failed: Option<ResponseError>,
) -> Option<(Uuid, Uuid, StageStamps, Answer<Response<P>>)> {
    // only a query that produced a response has anything to swap
    match answered {
        Some((client, id, stamps, Answer::Open(mut response))) => {
            // a read that gave up is a failure whatever kind of query was waiting on it - a
            // get that could not read its partition and a delete that could not read the row
            // it was deleting are both failures, not "found nothing" and "deleted nothing"
            if let Some(error) = failed {
                response.data = ResponseAction::Error(error);
            }
            Some((client, id, stamps, Answer::Open(response)))
        }
        // a sealed answer cannot be carrying a failure, and the two conditions are exclusive by
        // construction rather than by luck: a failure reaches a query only when a read it was
        // parked on gave up, and a query that has parked is never answered in place
        sealed @ Some((_, _, _, Answer::Sealed(_))) => {
            debug_assert!(
                failed.is_none(),
                "a query answered in place was released with a failure, which means it parked"
            );
            sealed
        }
        // this query is still parked somewhere else, so its failure travels on with it
        None => None,
    }
}

/// Build the failure a client is told when an archive could not be read back
///
/// What the client is told names the table and the partition and nothing else. The path, the
/// archive id and the validation error stay in the `ERROR` event the caller emits: with no
/// authentication yet, the server's filesystem layout is not something to hand to whoever opened
/// a socket.
///
/// # Arguments
///
/// * `table` - The table the unreadable partition belongs to
/// * `partition_id` - The partition that could not be read
pub(crate) fn corrupt_archive<T: std::fmt::Display>(table: T, partition_id: u64) -> ResponseError {
    ResponseError::new(
        ErrorCode::CorruptArchive,
        format!("partition {partition_id} of {table} could not be read"),
    )
}

/// What applying a replicated command came to
///
/// A command is applied on the shard loop in committed order, so it cannot park the way a
/// client's query does: a partition it needs that is not resident is asked for, the rest of the
/// batch waits, and the command is applied again once the read lands
/// ([F40](../../../docs/src/features/replication.md)).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyStep {
    /// The command was applied, and this is its result
    Done(crate::server::replication::CommandResult),
    /// The command needs this partition read from disk before it can be applied
    NeedsLoad(u64),
    /// The command's payload does not decode as this table's intent, and this is why
    ///
    /// Applied as a refusal: the log moved, the table did not, and the client is told.
    Refused(String),
}

/// Which form of its intent a cluster's write is proposed as, by the wire its cluster has activated
///
/// Every copy applies a command by the form it was logged in, never by what its cluster has activated since,
/// so every copy decides alike: a plain form is what a build before
/// [`ROW_BOUND_WIRE_VERSION`](crate::shared::protocol::ROW_BOUND_WIRE_VERSION) reads, a bounded form carries its
/// update's row bound ([item 378](../../../docs/src/appendix/resolved/update-row-bound.md)), and a named form
/// carries its key's name beside its identity too, so every copy refuses a write of another key's partition
/// ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md)). A standalone node judges a write
/// before it logs it and logs the plain form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntentForm {
    /// The intent a build before wire 25 reads, its key named in none and its update bound by none
    Plain,
    /// An update carries the largest row it may leave
    Bounded(u64),
    /// A write of a table that declares no order names its key beside its identity, and an update carries the
    /// largest row it may leave
    Named(u64),
}

impl IntentForm {
    /// The form a cluster that has activated a wire version proposes its writes in
    ///
    /// # Arguments
    ///
    /// * `activated` - The wire version the cluster has activated
    /// * `row_bound` - The largest row an update may leave on this node
    #[must_use]
    pub fn at(activated: u8, row_bound: u64) -> Self {
        use crate::shared::protocol::{KEY_NAMED_WIRE_VERSION, ROW_BOUND_WIRE_VERSION};
        // the newest form every member reads
        if activated >= KEY_NAMED_WIRE_VERSION {
            IntentForm::Named(row_bound)
        } else if activated >= ROW_BOUND_WIRE_VERSION {
            IntentForm::Bounded(row_bound)
        } else {
            IntentForm::Plain
        }
    }

    /// The row bound an update of this form carries, if it carries one
    #[must_use]
    pub fn bound(self) -> Option<u64> {
        // a bounded and a named form both carry it
        match self {
            IntentForm::Plain => None,
            IntentForm::Bounded(bound) | IntentForm::Named(bound) => Some(bound),
        }
    }
}

/// What a partition read left behind for the queries that were parked on it
///
/// A read has three outcomes and only two of them used to be expressible. Before this, a load
/// that failed part way through returned its error out of the function, which meant the queries
/// parked on that partition were never drained out of `blocked` and their clients waited on
/// responses that nothing would ever produce.
#[derive(Debug)]
pub enum PartitionLoad<Q> {
    /// Nothing was waiting on this partition
    Idle,
    /// The archive is resident now, and these queries can be replayed against it
    ///
    /// The generation is the newest compacted one, which is what the caller marks this
    /// partition evictable at.
    Loaded(Vec<(QueryMetadata, Q)>, u64),
    /// The archive could not be made usable, and these queries answer with the failure instead
    ///
    /// There is no generation because nothing entered the table and nothing came out of the lru
    /// that has to be put back, which is the same reason a reported failure sends no
    /// `MarkEvictable` message either.
    Failed(Vec<(QueryMetadata, Q)>),
}

/// The rows one get has found so far, kept in the order its query named its partitions
///
/// A get names its partitions in the order it wants their rows back in, but a partition that
/// has to be read from disk is replayed long after the ones that were already resident. Each
/// partition is given its own slot here rather than appending to one shared vec, so a replayed
/// partition lands where the query asked for it instead of wherever it happened to finish.
///
/// It keeps the get's filter held for lookup too, the table's `FilterSet` (`S`), so every replay reads
/// the lookup the get's first execution built ([O233](../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)).
#[derive(Debug)]
pub(crate) struct PendingGet<R, S> {
    /// The partition keys this get named, in the order it named them
    keys: Vec<u64>,
    /// The rows found for each key above, or None for a partition we have not read yet
    slots: Vec<Option<Vec<R>>>,
    /// The most rows this get asked for, if it set a limit
    limit: Option<usize>,
    /// The failure this get answers with once every partition has been dealt with, if a read
    /// it needed could not even be asked for
    failed: Option<ResponseError>,
    /// The get's filter held for lookup, built by its first execution and kept while it is parked
    ///
    /// A replay reads one partition, so it would otherwise search a long filter in a line for an
    /// unsorted row, or build the whole lookup again for a sorted partition's rows, once a partition
    /// the get parked on
    /// ([O233](../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)).
    /// None until an execution keeps one, and while one is running.
    set: Option<S>,
}

impl<R, S> PendingGet<R, S> {
    /// Start tracking the partitions a get named
    ///
    /// # Arguments
    ///
    /// * `keys` - The partition keys this get named, in the order it named them
    /// * `limit` - The most rows this get asked for, if it set a limit
    pub fn new(keys: &[u64], limit: Option<usize>) -> Self {
        PendingGet {
            keys: keys.to_vec(),
            slots: (0..keys.len()).map(|_| None).collect(),
            limit,
            failed: None,
            set: None,
        }
    }

    /// Take the filter's lookup an earlier execution of this get kept, if one did
    ///
    /// An execution takes it as it starts and keeps it again if it parks, so a replay holds its rows
    /// to the lookup the get's first execution built rather than building or searching its own
    /// ([O233](../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)).
    pub fn take_set(&mut self) -> Option<S> {
        self.set.take()
    }

    /// Keep the filter's lookup this execution held its rows to, for the replays of what it parked on
    ///
    /// # Arguments
    ///
    /// * `set` - The lookup this execution held its rows to
    pub fn keep_set(&mut self, set: S) {
        self.set = Some(set);
    }

    /// Find the slot a partitions rows belong in, if it still needs reading
    ///
    /// Partition keys are deduplicated before a get reaches a table, so a key names at most
    /// one slot. A key we have already read gives back None, since a partition is only ever
    /// worth reading once per get.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key to find the slot for
    pub fn rank(&self, key: u64) -> Option<usize> {
        // find where this get named this partition
        let rank = self.keys.iter().position(|found| *found == key)?;
        // a slot we have already filled has nothing left to read
        match self.slots[rank] {
            Some(_) => None,
            None => Some(rank),
        }
    }

    /// Record the rows a partition gave us
    ///
    /// # Arguments
    ///
    /// * `rank` - The slot these rows belong in
    /// * `rows` - The rows this partition gave us
    pub fn fill(&mut self, rank: usize, rows: Vec<R>) {
        self.slots[rank] = Some(rows);
    }

    /// Record that a partition this get named could not be read, and why
    ///
    /// The slot is filled empty so the get stops waiting on it, and the first failure is kept
    /// for the get to answer with once nothing of it is parked. Answering at once could put a
    /// second response at this get's index, since part of it may still be parked elsewhere
    /// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    ///
    /// # Arguments
    ///
    /// * `rank` - The slot of the partition that could not be read
    /// * `error` - Why it could not be
    pub fn fail(&mut self, rank: usize, error: ResponseError) {
        // stop waiting on this partition
        self.slots[rank] = Some(Vec::new());
        // keep the first failure, which is the one the client is told
        self.failed.get_or_insert(error);
    }

    /// Take the failure this get answers with, if a partition it named could not be read
    pub fn take_failure(&mut self) -> Option<ResponseError> {
        self.failed.take()
    }

    /// Whether the partitions named before this one already hold every row this get asked for
    ///
    /// A partition can only be passed over once every partition named before it has been read,
    /// because an unread one could still supply rows that come before any of these and push
    /// this partitions rows out of the answer. A get with no limit can never fill, so nothing
    /// is ever passed over for one.
    ///
    /// # Arguments
    ///
    /// * `rank` - The slot to check the partitions before
    pub fn filled_before(&self, rank: usize) -> bool {
        // a get with no limit wants every row every one of its partitions holds
        let Some(limit) = self.limit else {
            return false;
        };
        // count the rows held by the partitions named before this one
        let mut found = 0;
        for slot in &self.slots[..rank] {
            // an unread partition could still hold rows that come before these
            let Some(rows) = slot else {
                return false;
            };
            found += rows.len();
        }
        found >= limit
    }

    /// Whether any partition this get named is still waiting to be read
    pub fn is_pending(&self) -> bool {
        self.slots.iter().any(Option::is_none)
    }

    /// Fold our slots into the rows this get answers with, and the index naming their partitions
    ///
    /// The slots are in the order the query named its partitions, so this is where that order
    /// becomes the order of the rows. Each partition stopped at the limit on its own, so their
    /// total can still be over it and is trimmed here.
    ///
    /// **The grouping is kept rather than flattened away.** This used to collect every row into
    /// one fresh `Vec` and throw away which partition each came from, after which the shard
    /// collecting a split get had to hash every row's partition key to work it back out
    /// ([O18](../../../docs/src/appendix/optimizations.md)). The slots already hold exactly that
    /// index, in exactly the right order.
    pub fn finish(self) -> GetRows<R> {
        // pair each slot with the partition it was read from, in the order they were named
        let slots = self
            .keys
            .iter()
            .copied()
            .zip(self.slots)
            .map(|(key, rows)| (key, rows.unwrap_or_default()));
        let mut data = GetRows::from_slots(slots);
        // drop anything past the limit this get asked for
        if let Some(limit) = self.limit {
            data.truncate(limit);
        }
        data
    }
}

/// What a total has come to so far, kept while any partition it names is still being read
/// ([F195](../../../docs/src/features/partition-totals.md))
///
/// A total that waits on a read is replayed for that partition alone, so each partition is folded once whatever
/// order they are read in, and a sum, a least and a greatest come to the same in any.
#[derive(Debug)]
pub(crate) struct PendingTotal {
    /// The partitions still being read
    waiting: Vec<u64>,
    /// What the partitions read so far came to
    total: Partial,
    /// Why this total cannot be answered, told once no partition of it is still being read
    failed: Option<ResponseError>,
}

impl PendingTotal {
    /// Start a total of a table's rows, once the table is known to have what it asks
    ///
    /// # Arguments
    ///
    /// * `terms` - What the total asks, as its query carries it
    ///
    /// # Errors
    ///
    /// Terms this build does not read, or one over a field the table does not aggregate.
    pub fn start<R: ShoalTableSupport>(terms: &[u8]) -> Result<Self, ResponseError> {
        let terms = terms_from_bytes(terms)
            .map_err(|error| ResponseError::new(ErrorCode::InvalidRequest, format!("this total cannot be read: {error}")))?;
        // every field is judged before a row is, so a total of no row is refused as one of many is
        if let Some(term) = terms.iter().find(|term| R::aggregate_kind(term.field).is_none()) {
            return Err(ResponseError::new(
                ErrorCode::InvalidRequest,
                format!("this total asks of field {}, which this table does not aggregate", term.field),
            ));
        }
        Ok(PendingTotal {
            waiting: Vec::new(),
            total: Partial::empty(&terms),
            failed: None,
        })
    }

    /// Wait for a partition to be read
    ///
    /// # Arguments
    ///
    /// * `key` - The partition
    pub fn wait_for(&mut self, key: u64) {
        self.waiting.push(key);
    }

    /// Stop waiting for a partition, which is about to be folded or was found to have no row
    ///
    /// # Arguments
    ///
    /// * `key` - The partition
    pub fn arrived(&mut self, key: u64) {
        self.waiting.retain(|waiting| *waiting != key);
    }

    /// Whether any partition is still being read
    pub fn is_waiting(&self) -> bool {
        !self.waiting.is_empty()
    }

    /// Fail the total, which still waits for the rest of its partitions so that it is answered once
    ///
    /// # Arguments
    ///
    /// * `error` - Why
    pub fn fail(&mut self, error: ResponseError) {
        // the first failure is the one the client is told
        self.failed.get_or_insert(error);
    }

    /// Fold a partition's rows into the total
    ///
    /// # Arguments
    ///
    /// * `fold` - What folds them
    pub fn fold(&mut self, fold: impl FnOnce(&mut Partial) -> Result<(), AggregateError>) {
        // nothing more is worth reading of a total that has failed
        if self.failed.is_some() {
            return;
        }
        if let Err(error) = fold(&mut self.total) {
            self.fail(ResponseError::new(
                ErrorCode::InvalidRequest,
                format!("this total could not be folded: {error}"),
            ));
        }
    }

    /// Answer the total's query, with why it failed if it did
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata of the query
    pub fn answer<P>(self, meta: QueryMetadata) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
        if let Some(error) = self.failed {
            return refuse(meta, error);
        }
        let response = Response {
            id: meta.id,
            index: meta.index,
            data: ResponseAction::Total(Box::new(TotalAnswer::of(&self.total))),
            end: meta.end,
        };
        Some((meta.client, meta.id, meta.stamps, response))
    }
}

/// Where a row a get found currently lives
///
/// A get that named no projection can answer with the row wherever the table is keeping it: with
/// the row itself if its partition is resident, and with the archived row if its partition is
/// still the archive it was read from. Only a projection has to build what it answers with, and
/// that built row lives in the sink's own scratch space until the reply is serialized.
enum Found<'a, P: ShoalProjection> {
    /// Still in the partition that holds it
    Resident(&'a P),
    /// Still in the archive its partition was read from
    ///
    /// Held as the *row's* archived type rather than the projection's, because that is the type
    /// the archive holds and the type [`ShoalProjection::from_archived`] takes if this row ever
    /// has to be materialized after all. Only the identity projection can put a row here, and
    /// [`ShoalProjection::ARCHIVED_IDENTITY`] is what says so.
    InArchive(&'a <<P as ShoalProjection>::Row as Archive>::Archived),
    /// Built by this get, and held at this index of the scratch space
    ///
    /// An index rather than a reference, because the scratch space is a `Vec` that grows as the
    /// scan runs and a reference into it would dangle the moment it reallocated.
    Built(usize),
}

impl<P: ShoalProjection> std::fmt::Debug for Found<'_, P> {
    /// Say where a row lives, without requiring an archived row to be printable
    ///
    /// Deriving this would put a `Debug` bound on the *archived* row type, which a schema is not
    /// otherwise required to ask rkyv for, so a table whose rows did not would stop compiling.
    ///
    /// # Arguments
    ///
    /// * `formatter` - The formatter to write where this row lives into
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Found::Resident(_) => formatter.write_str("Found::Resident(..)"),
            Found::InArchive(_) => formatter.write_str("Found::InArchive(..)"),
            Found::Built(at) => write!(formatter, "Found::Built({at})"),
        }
    }
}

/// The rows one execution of a get found, borrowed wherever they could be
///
/// This is what makes [O2](../../../docs/src/appendix/optimizations.md)'s resident half work for
/// a get that names several partitions of which only some are resident. The alternative was a
/// homogeneity rule — borrow only when *every* named partition is resident — which is simpler and
/// gives up the common case, because a partition read from disk stays an archive and a long lived
/// table is a mixture.
#[derive(Debug)]
pub struct RowSink<'a, P: ShoalProjection> {
    /// Where each row this get found currently lives, in the order it was found
    ///
    /// **Empty until this get finds a row it can point at.** A get every one of whose rows had to
    /// be built — which is every projected get — keeps its rows in `scratch` alone and this stays
    /// empty, because an index that says "the *i*th row is the *i*th built row" for every row
    /// carries nothing. See [`Self::mixed`].
    found: Vec<Found<'a, P>>,
    /// The rows this get had to build, in the order it built them
    scratch: Vec<P>,
    /// Whether this get has found rows in both places, and so needs `found` to tell them apart
    ///
    /// This exists because of a measurement. `push_built` writing to both vectors cost the
    /// archived scans **5–14%** against the shape they had before
    /// ([F27](../../../docs/src/features/grouped-responses.md)) — a second push per row, on what
    /// was then the one path that gained nothing from being able to point at rows. An archived
    /// row is pointed at now ([F28](../../../docs/src/features/rearchived-rows.md)) and the
    /// remaining path that builds every row is a projection, but the shape is kept because the
    /// measurement that produced it applies to that path unchanged. While this is false the
    /// second push does not happen, and `found` is backfilled if a row that can be pointed at
    /// ever arrives.
    mixed: bool,
    /// Which partition each run of those rows came from, in the order they were scanned
    groups: Vec<RowGroup>,
    /// How many rows had been found when the run being scanned started
    run_started_at: usize,
}

impl<P: ShoalProjection> Default for RowSink<'_, P> {
    fn default() -> Self {
        RowSink {
            found: Vec::new(),
            scratch: Vec::new(),
            mixed: false,
            groups: Vec::new(),
            run_started_at: 0,
        }
    }
}

impl<'a, P: ShoalProjection> RowSink<'a, P> {
    /// Answer with a row the partition is already holding
    ///
    /// # Arguments
    ///
    /// * `row` - The row to answer with, where it lies
    pub fn push_resident(&mut self, row: &'a P) {
        // the moment a row can be pointed at, where each row lives stops being implied by its
        // position and has to be recorded - so catch `found` up with what `scratch` already holds
        if !self.mixed {
            self.found.extend((0..self.scratch.len()).map(Found::Built));
            self.mixed = true;
        }
        self.found.push(Found::Resident(row));
    }

    /// Answer with a row that is still in the archive its partition was read from
    ///
    /// The archived twin of [`RowSink::push_resident`], and it keeps the same bookkeeping: a row
    /// pointed at here is a row that was not built, so `found` has to start saying where each row
    /// lives from this point on.
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived row to answer with, where it lies
    pub fn push_archived(
        &mut self,
        archived: &'a <<P as ShoalProjection>::Row as Archive>::Archived,
    ) {
        // the moment a row can be pointed at, where each row lives stops being implied by its
        // position and has to be recorded - so catch `found` up with what `scratch` already holds
        if !self.mixed {
            self.found.extend((0..self.scratch.len()).map(Found::Built));
            self.mixed = true;
        }
        self.found.push(Found::InArchive(archived));
    }

    /// Answer with a row this get had to build
    ///
    /// # Arguments
    ///
    /// * `row` - The row this get built
    pub fn push_built(&mut self, row: P) {
        // while every row is a built one, its position in `scratch` is its position in the
        // answer, and saying so per row is a second write for nothing
        if self.mixed {
            self.found.push(Found::Built(self.scratch.len()));
        }
        self.scratch.push(row);
    }

    /// How many rows this get has found so far
    #[must_use]
    pub fn len(&self) -> usize {
        // until a row is pointed at, every row this get found is a built one
        if self.mixed {
            self.found.len()
        } else {
            self.scratch.len()
        }
    }

    /// Whether this get has found no rows at all
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Record that everything found since the last call came from this partition
    ///
    /// Called once per partition the get visited, whether or not it gave anything, so the caller
    /// does not have to remember where each run started. A partition that gave nothing closes no
    /// group, which is the same rule [`GetRows::from_slots`] follows.
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition the rows found since the last close came from
    pub fn close_group(&mut self, partition: u64) {
        // a partition that gave nothing is an absence rather than an empty group
        let len = self.len() - self.run_started_at;
        if len > 0 {
            self.groups.push(RowGroup {
                partition,
                len: len as u64,
            });
        }
        self.run_started_at = self.len();
    }

    /// How many of the rows this get found it had to build rather than point at
    ///
    /// This is the number [O2](../../../docs/src/appendix/optimizations.md) is about. A get that
    /// named no projection and read only resident partitions builds **none** of its rows, and a
    /// test asserts exactly that — the entry's claim is a count, so it is checked as one rather
    /// than inferred from a benchmark.
    #[must_use]
    pub fn built(&self) -> usize {
        self.scratch.len()
    }

    /// Point at every row this get found, wherever it lives
    ///
    /// This yields a [`RowRef`] rather than a `&P` because a row still in an archive is not a
    /// row: what the partition holds is `Archived<P::Row>`, and the two are only interchangeable
    /// once they are being written to the wire, which is what `RowRef` is for.
    ///
    /// # Arguments
    ///
    /// * `self` - The sink to walk
    pub fn iter(&self) -> impl Iterator<Item = RowRef<'_, P>> {
        // only the identity projection can have pointed at an archived row, so it set this
        let identity = P::ARCHIVED_IDENTITY;
        // a get that pointed at nothing is its scratch space, in order
        let built = (!self.mixed).then(|| self.scratch.iter().map(RowRef::new));
        let placed = self.mixed.then(move || {
            self.found.iter().map(move |found| match found {
                Found::Resident(row) => RowRef::new(*row),
                Found::InArchive(archived) => {
                    // an archived row reached the sink, so the constant that let it in is set
                    let identity = identity
                        .expect("only the identity projection can point at an archived row");
                    RowRef::archived(identity(*archived))
                }
                Found::Built(at) => RowRef::new(&self.scratch[*at]),
            })
        });
        built
            .into_iter()
            .flatten()
            .chain(placed.into_iter().flatten())
    }

    /// Take every row this get found as an owned row, cloning the ones it borrowed
    ///
    /// This is what a get that cannot answer where its rows lie uses — one that parked on a disk
    /// read, or one answering a share of a split get. Cloning a borrowed row here costs exactly
    /// what `P::from_row` cost before it was borrowed, so the path this feeds is no worse than it
    /// was; it is simply no better either.
    #[must_use]
    pub fn into_owned(self) -> Vec<P>
    where
        P: Clone,
    {
        // a get that pointed at nothing already owns every row it found, in order
        if !self.mixed {
            return self.scratch;
        }
        // the built rows come out in the order they went in, which is the order they are named in
        let mut built = self.scratch.into_iter();
        self.found
            .into_iter()
            .map(|found| match found {
                Found::Resident(row) => row.clone(),
                Found::InArchive(archived) => P::from_archived(archived),
                Found::Built(_) => built
                    .next()
                    .expect("every built row was pushed to the scratch space it is indexed into"),
            })
            .collect()
    }

    /// Point at every row this get found, wherever it lives, with the index naming its partitions
    ///
    /// The borrow is the sink's rather than the partition's, because a built row lives in the
    /// sink. That is what obliges the reply to be serialized while the sink is still alive, and
    /// is the reason a get that has to park cannot take this path at all. A row pointed at in a
    /// partition or in an archive outlives the sink, but the sink cannot say so without splitting
    /// its lifetime in two, and the caller that needs it to is the one that cannot park anyway.
    #[must_use]
    pub fn rows(&self) -> GetRows<RowRef<'_, P>> {
        let rows = self.iter().collect();
        GetRows {
            rows,
            groups: self.groups.clone(),
        }
    }
}

/// The gets a table has parked while it waits for their partitions to be read from disk
///
/// A get can be answered with whole rows or with any of its tables projections, so what a
/// parked get has found so far is a `PendingGet` of a different type for each of them. A table
/// has one of these rather than one map per projection, so the row type is erased here and
/// recovered when the get is picked back up, with the table's `FilterSet` beside it (O233).
///
/// The erasure costs an allocation and a downcast, and only ever on the path that is already
/// waiting on a disk read: a get every one of whose partitions is resident finishes in one
/// execution and is never parked at all.
#[derive(Default)]
pub(crate) struct PendingGets {
    /// What each parked get has found so far, keyed by the query it answers
    parked: HashMap<ParkKey, Box<dyn Any>>,
}

/// Which execution of which query a parked read is, across its replays
///
/// The query id and the index are the client's own choice, so they alone do not tell two
/// queries apart: a client that reuses an id while a query under it is parked sends a second
/// query under the same pair. Keyed by those two alone, the second one picked up the first
/// one's progress, skipped its own partitions and parked on the first one's read, and was never
/// answered ([Resolved #123](../../../docs/src/appendix/resolved/parked-get-key.md)).
///
/// The attempt is minted by the coordinator for every bundle it takes off a socket, and a
/// replay carries the metadata of the execution that parked, so the attempt is the same on
/// every replay of one query and different for every bundle that reuses its id. The client
/// closes the case of two clients choosing the same id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ParkKey {
    /// The client the query came from
    client: Uuid,
    /// The query id the client chose for the bundle
    id: Uuid,
    /// The query's index in its bundle
    index: usize,
    /// Which arrival of a bundle the coordinator took this query from
    attempt: u64,
}

impl ParkKey {
    /// The key a query parks and is picked back up under
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata of the query being executed
    pub fn of(meta: &QueryMetadata) -> Self {
        ParkKey {
            client: meta.client,
            id: meta.id,
            index: meta.index,
            attempt: meta.read.attempt,
        }
    }
}

impl std::fmt::Debug for PendingGets {
    /// Print how many gets are parked, since what they hold has no type to print
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingGets")
            .field("parked", &self.parked.len())
            .finish()
    }
}

impl PendingGets {
    /// Build somewhere to park gets waiting on a disk read
    ///
    /// # Arguments
    ///
    /// * `capacity` - The number of parked gets to make room for up front
    pub fn with_capacity(capacity: usize) -> Self {
        PendingGets {
            parked: HashMap::with_capacity(capacity),
        }
    }

    /// Pick a parked get back up, or start it fresh if it has never run before
    ///
    /// A get is replayed with the projection it was sent with, because the query parked on the
    /// partition is a copy of the one that parked it, so the type asked for by a replay is
    /// always the type stored. A downcast that fails means two gets share a key while asking
    /// for different rows. Since the key names the attempt that cannot happen, but it used to
    /// panic the shard when the key was the client's id and index alone, so it is still
    /// answered: the parked get is put back, untouched, so it still finishes, and the get that
    /// collided is refused ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    ///
    /// `S` is the table's `FilterSet`, the same for every get one table parks, which the parked get
    /// carries for its replays (O233).
    ///
    /// # Arguments
    ///
    /// * `key` - The key of the get being executed
    /// * `partition_keys` - The partition keys this get named, in the order it named them
    /// * `limit` - The most rows this get asked for, if it set a limit
    pub fn resume<P: 'static, S: 'static>(
        &mut self,
        key: &ParkKey,
        partition_keys: &[u64],
        limit: Option<usize>,
    ) -> Result<PendingGet<P, S>, ResponseError> {
        // take this gets progress back out, if it has run before
        match self.parked.remove(key) {
            // carry on filling the slots this get already has
            Some(parked) => match parked.downcast::<PendingGet<P, S>>() {
                Ok(pending) => Ok(*pending),
                Err(parked) => {
                    // the get that parked is not this one, so it goes back where it was
                    self.parked.insert(*key, parked);
                    Err(ResponseError::new(
                        ErrorCode::InvalidRequest,
                        "a get with this key is already waiting on a partition read".to_owned(),
                    ))
                }
            },
            // this query has never been executed before so start it off
            None => Ok(PendingGet::new(partition_keys, limit)),
        }
    }

    /// Whether this get has already run once and parked on a partition read
    ///
    /// A get that has parked cannot be answered out of borrowed rows: what it found on its
    /// earlier passes is owned and outlives the execution that found it, which is the whole
    /// reason it could be parked at all.
    ///
    /// # Arguments
    ///
    /// * `key` - The key of the get being executed
    pub fn is_parked(&self, key: &ParkKey) -> bool {
        self.parked.contains_key(key)
    }

    /// Park a get until the partitions it is still waiting on have been read
    ///
    /// # Arguments
    ///
    /// * `key` - The key of the get being parked
    /// * `pending` - What this get has found so far
    pub fn park<P: 'static, S: 'static>(&mut self, key: ParkKey, pending: PendingGet<P, S>) {
        self.parked.insert(key, Box::new(pending));
    }
}

/// What asking to park a query on a partition read came to
///
/// A query that would park past the table's `max_parked_queries` is refused before anything is
/// pushed or asked for, so the caller answers it `Shedding` having run nothing
/// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)).
#[derive(Debug, Clone)]
pub(crate) enum Parking {
    /// The query is parked behind a read and is answered when it is replayed
    Parked,
    /// The partition has nothing on disk to wait for, so the caller answers now
    Absent,
    /// The table already holds as many parked queries as it may, so the caller sheds this one
    Shed,
    /// The read could not be asked for, so nothing was parked and the caller answers with this
    ///
    /// This used to be an `unwrap` on the request to the loader
    /// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    Failed(ResponseError),
}

/// Log a partition read that could not even be asked for, and say what its query answers with
///
/// The loader's channel is the only thing that can refuse the request, and it only does once the
/// loader has gone, so nothing was parked and no read will ever land for this query to wait on
/// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
///
/// # Arguments
///
/// * `table` - The table the partition belongs to
/// * `partition_id` - The partition whose read could not be asked for
/// * `error` - Why the request could not be sent
pub(crate) fn read_not_asked<T: std::fmt::Display>(
    table: T,
    partition_id: u64,
    error: &crate::server::ServerError,
) -> Parking {
    // the whole error goes to the log, where the operator can act on it
    event!(
        Level::ERROR,
        msg = "a partition read could not be asked for",
        %table,
        partition_id,
        ?error
    );
    // and the query is told its partition could not be read
    Parking::Failed(ResponseError::new(
        ErrorCode::StorageRead,
        format!("partition {partition_id} of {table} could not be read"),
    ))
}

/// The queries a table holds parked on partition reads, counted
///
/// A map from partition to the queries waiting on its read, with the number of queries across
/// every partition kept beside it, so the parked bound is one comparison rather than a walk
/// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)). Every push and
/// every take goes through here, which is what keeps the count honest.
#[derive(Debug)]
pub(crate) struct ParkedQueries<Q> {
    /// The queries parked on each partition's read
    by_partition: HashMap<u64, Vec<(QueryMetadata, Q)>>,
    /// How many queries are parked across every partition
    count: usize,
}

impl<Q> ParkedQueries<Q> {
    /// Create an empty set of parked queries with room for this many partitions
    ///
    /// # Arguments
    ///
    /// * `capacity` - The number of partitions to make room for
    pub fn with_capacity(capacity: usize) -> Self {
        ParkedQueries {
            by_partition: HashMap::with_capacity(capacity),
            count: 0,
        }
    }

    /// How many queries are parked across every partition
    #[must_use]
    pub fn len(&self) -> usize {
        self.count
    }

    /// Whether any query is parked on this partition's read
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The partition to check
    #[must_use]
    pub fn contains_key(&self, partition_key: &u64) -> bool {
        self.by_partition.contains_key(partition_key)
    }

    /// Every partition some query is parked on
    pub fn keys(&self) -> impl Iterator<Item = &u64> {
        self.by_partition.keys()
    }

    /// Park a query behind a read of this partition only if one is already parked there
    ///
    /// Hands the query back if nothing is parked on this partition, so the caller can decide
    /// whether a read has to be asked for.
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The partition the query waits on
    /// * `meta` - The metadata of the query to park
    /// * `query` - The query to replay once the partition has been read
    pub fn join(&mut self, partition_key: u64, meta: &QueryMetadata, query: Q) -> Result<(), Q> {
        // only a partition with a read already in flight has a queue to join
        match self.by_partition.get_mut(&partition_key) {
            Some(parked) => {
                // queue behind the queries already waiting on this read
                parked.push((meta.clone(), query));
                self.count += 1;
                Ok(())
            }
            None => Err(query),
        }
    }

    /// Park a query on this partition's read
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The partition the query waits on
    /// * `meta` - The metadata of the query to park
    /// * `query` - The query to replay once the partition has been read
    pub fn park(&mut self, partition_key: u64, meta: &QueryMetadata, query: Q) {
        // add this query to the ones waiting on this partition, starting the queue if need be
        self.by_partition
            .entry(partition_key)
            .or_default()
            .push((meta.clone(), query));
        self.count += 1;
    }

    /// Take every query parked on this partition's read
    ///
    /// # Arguments
    ///
    /// * `partition_key` - The partition whose read landed or gave up
    pub fn take(&mut self, partition_key: &u64) -> Option<Vec<(QueryMetadata, Q)>> {
        // take this partition's queue and stop counting what was in it
        let released = self.by_partition.remove(partition_key)?;
        self.count -= released.len();
        Some(released)
    }
}

/// Build the answer a query is shed with before it ran
///
/// The index and the `end` flag are the ones this query would have answered with, so a shed
/// query still takes up exactly its own place in its bundle. Nothing was committed, parked or
/// read for it, which is what makes `Shedding` safe to try again
/// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)).
///
/// # Arguments
///
/// * `meta` - The metadata of the query being shed
/// * `msg` - What to tell the client about why
pub(crate) fn shed<P>(
    meta: QueryMetadata,
    msg: String,
) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
    // answer in this query's own place with a failure that says to try again
    refuse(meta, ResponseError::new(ErrorCode::Shedding, msg))
}

/// Build the answer a query is refused with, in its own place in its bundle
///
/// # Arguments
///
/// * `meta` - The metadata of the query being refused
/// * `error` - What to tell the client
pub(crate) fn refuse<P>(
    meta: QueryMetadata,
    error: ResponseError,
) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
    // the index and the end flag are the ones this query would have answered with
    let response = Response {
        id: meta.id,
        index: meta.index,
        data: ResponseAction::Error(error),
        end: meta.end,
    };
    Some((meta.client, meta.id, meta.stamps, response))
}

/// Build the answer a write is refused with when its table could not commit it
///
/// Every caller answers this having left the table exactly as it found it, so the write did not
/// apply and saying so is a definite refusal. The client is told the table and the partition;
/// the error itself goes to the `ERROR` event, like [`corrupt_archive`]'s
/// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
///
/// # Arguments
///
/// * `meta` - The metadata of the write being refused
/// * `table` - The table the write named
/// * `partition_id` - The partition the write named
/// * `error` - Why the commit failed
pub(crate) fn storage_write<P, T: std::fmt::Display>(
    meta: QueryMetadata,
    table: T,
    partition_id: u64,
    error: &crate::server::ServerError,
) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
    // the whole error goes to the log, where the operator can act on it
    event!(
        Level::ERROR,
        msg = "a write could not be committed and was refused",
        %table,
        partition_id,
        ?error
    );
    // and the client is told only what it asked for and that it did not apply
    refuse(
        meta,
        ResponseError::new(
            ErrorCode::StorageWrite,
            format!("the write to partition {partition_id} of {table} could not be committed"),
        ),
    )
}

/// Build the answer a query is refused with when a partition it needs could not be read back
///
/// # Arguments
///
/// * `meta` - The metadata of the query being refused
/// * `table` - The table the partition belongs to
/// * `partition_id` - The partition that could not be read
/// * `error` - Why its archive could not be deserialized
pub(crate) fn unreadable<P, T: std::fmt::Display>(
    meta: QueryMetadata,
    table: T,
    partition_id: u64,
    error: &rkyv::rancor::Error,
) -> Option<(Uuid, Uuid, StageStamps, Response<P>)> {
    // the whole error goes to the log, where the operator can act on it
    event!(
        Level::ERROR,
        msg = "a resident archive could not be deserialized",
        %table,
        partition_id,
        ?error
    );
    // and the client is told the table and the partition, as a corrupt archive always is
    refuse(meta, corrupt_archive(table, partition_id))
}

/// Apply a signed change in size to a shards total memory usage
///
/// A shrink is applied with `saturating_add_signed` rather than a cast to `usize`,
/// which would wrap a negative diff to near `usize::MAX` and floor the counter at 0.
///
/// # Arguments
///
/// * `memory_usage` - The total memory usage for this shard
/// * `diff` - The signed change in size to apply
pub(crate) fn adjust_memory_usage(memory_usage: &RefCell<usize>, diff: isize) {
    // compute the new usage first since RefCell panics on an overlapping mutable borrow
    let adjusted = memory_usage.borrow().saturating_add_signed(diff);
    // store our updated usage
    *memory_usage.borrow_mut() = adjusted;
}

/// Settle a read that landed on a partition already resident as an archive
///
/// Two reads of one partition can be in flight at once, and the second to land finds the first
/// already resident ([Resolved #30, 120, 121](../../../docs/src/appendix/resolved/resident-copy-collision.md)).
/// The resident copy wins: queries may already have answered from it, and an archive is only
/// ever resident while nothing has written its partition - a write turns it into a loaded
/// partition first - so its bytes are the archive's bytes. Nothing new is kept, so nothing is
/// charged.
///
/// The two copies are compared rather than assumed to agree, because this is the end of an IO
/// path and a disagreement here would otherwise pass in silence. Returns whether they differed.
/// A partition in pieces is compared record by record, as each was read
/// ([F133](../../../docs/src/features/bounded-records.md)).
///
/// # Arguments
///
/// * `table` - The table the partition belongs to
/// * `partition_id` - The partition the read landed on
/// * `resident` - The bytes of each record already resident for it, in sort order
/// * `read` - The bytes of each record the read produced, in sort order
pub(crate) fn settle_resident_read<T: std::fmt::Display>(
    table: T,
    partition_id: u64,
    resident: &[&[u8]],
    read: &[&[u8]],
) -> bool {
    // a duplicate read of the same extent holds the same bytes, record for record
    if resident == read {
        // which is expected when two reads raced, so it is not worth more than a debug line
        event!(
            Level::DEBUG,
            msg = "A read landed on a resident copy of the same archive",
            table = %table,
            partition_id,
        );
        return false;
    }
    // two copies of one partition disagree, and the resident one is kept regardless
    event!(
        Level::ERROR,
        msg = "A read landed on a resident copy it disagrees with",
        table = %table,
        partition_id,
        resident_len = resident.iter().map(|record| record.len()).sum::<usize>(),
        read_len = read.iter().map(|record| record.len()).sum::<usize>(),
        resident_records = resident.len(),
        read_records = read.len(),
    );
    true
}

/// Summarize what an eviction pass reclaimed
///
/// Both values saturate because the shard counter is an estimate that drifts, so no
/// ordering between `pre`, `post`, and `removed` may be assumed. A plain subtraction
/// here panics the shard from a log statement in a debug build and wraps to near
/// `usize::MAX` in a release one.
///
/// # Arguments
///
/// * `pre` - Shard memory usage before the eviction pass
/// * `post` - Shard memory usage after the eviction pass
/// * `removed` - The total size of the partitions the pass actually dropped
///
/// # Returns
///
/// The bytes the shard counter moved by, and the bytes the dropped partitions were
/// accounted for beyond that — non zero only when the counter had already drifted low.
pub(crate) fn eviction_totals(pre: usize, post: usize, removed: usize) -> (usize, usize) {
    // what the shard counter actually moved by
    let reclaimed = pre.saturating_sub(post);
    // what the dropped partitions were accounted for beyond that, which is only
    // non zero when the counter had already drifted low and floored at 0
    let drift = removed.saturating_sub(reclaimed);
    (reclaimed, drift)
}

#[cfg(test)]
mod tests {
    use super::{adjust_memory_usage, eviction_totals, ParkKey, PendingGets};
    use crate::server::messages::QueryMetadata;
    use crate::shared::protocol::error::ErrorCode;
    use std::cell::RefCell;
    use uuid::Uuid;

    #[test]
    /// A get resumed with another projection than the one parked under its key is refused,
    /// and the get that parked is kept to finish
    ///
    /// The key used to be the query's id and index, both the client's choice, so two gets
    /// could share one while asking for different rows. That used to panic the shard
    /// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    fn a_get_resumed_with_another_projection_is_refused_and_the_parked_one_kept() {
        // park a get answering in one row type, part way through its two partitions
        let key = ParkKey::of(&meta(Uuid::new_v4(), Uuid::new_v4(), 1));
        let mut parked = PendingGets::with_capacity(1);
        let mut pending = parked
            .resume::<u32, ()>(&key, &[1, 2], None)
            .expect("a fresh get was refused");
        pending.fill(0, vec![7]);
        parked.park(key, pending);
        // a get under the same key asking for another row type is refused, by name
        let Err(error) = parked.resume::<u64, ()>(&key, &[1, 2], None) else {
            panic!("a get with another projection took over a parked one");
        };
        assert_eq!(error.code(), ErrorCode::InvalidRequest);
        // and the parked get is still there, holding what it had found
        assert!(parked.is_parked(&key));
        let mut resumed = parked
            .resume::<u32, ()>(&key, &[1, 2], None)
            .expect("the parked get was not kept");
        assert_eq!(resumed.rank(1), None);
        assert_eq!(resumed.rank(2), Some(1));
        resumed.fill(1, vec![8]);
        assert_eq!(resumed.finish().rows, vec![7, 8]);
    }

    /// The metadata of a query from a client, under an attempt at its bundle
    ///
    /// # Arguments
    ///
    /// * `client` - The client
    /// * `id` - The bundle's query id
    /// * `attempt` - Which arrival of a bundle with this id this is
    fn meta(client: Uuid, id: Uuid, attempt: u64) -> QueryMetadata {
        let mut meta = QueryMetadata::untimed(client, id, 0, true, None, tracing::Span::none());
        meta.read.attempt = attempt;
        meta
    }

    #[test]
    /// A query reusing a parked query's id and index in another bundle is keyed apart from it
    ///
    /// The id and the index are the client's; the attempt is the coordinator's, minted per
    /// bundle, so two bundles that share an id never share a key, while every replay of one
    /// query does ([Resolved #123](../../../docs/src/appendix/resolved/parked-get-key.md)).
    fn a_reused_id_in_another_bundle_is_another_key() {
        let (client, id) = (Uuid::new_v4(), Uuid::new_v4());
        // a replay carries the metadata of the execution that parked, so its key is the same
        let first = meta(client, id, 1);
        assert_eq!(ParkKey::of(&first), ParkKey::of(&first.clone()));
        // the same id and index in another bundle is another key
        assert_ne!(ParkKey::of(&first), ParkKey::of(&meta(client, id, 2)));
        // and so is the same id from another client
        assert_ne!(
            ParkKey::of(&first),
            ParkKey::of(&meta(Uuid::new_v4(), id, 1))
        );
        // so a get parked under one is never resumed by the other
        let mut parked = PendingGets::with_capacity(1);
        let mut pending = parked
            .resume::<u32, ()>(&ParkKey::of(&first), &[1], None)
            .expect("a fresh get was refused");
        pending.fill(0, vec![7]);
        parked.park(ParkKey::of(&first), pending);
        let second = parked
            .resume::<u32, ()>(&ParkKey::of(&meta(client, id, 2)), &[2], None)
            .expect("a get in another bundle was refused");
        assert_eq!(second.rank(2), Some(0));
        assert!(parked.is_parked(&ParkKey::of(&first)));
    }

    #[test]
    /// A get whose partition could not be read stops waiting on it and answers with why
    fn a_failed_partition_fills_its_slot_and_keeps_the_first_failure() {
        // a get of two partitions, neither read yet
        let mut pending = super::PendingGet::<u32, ()>::new(&[1, 2], None);
        // the first could not be read, which stops it waiting on that one alone
        pending.fail(
            0,
            crate::shared::responses::ResponseError::new(
                ErrorCode::StorageRead,
                "first".to_owned(),
            ),
        );
        assert!(pending.is_pending());
        assert_eq!(pending.rank(1), None);
        // a second failure does not replace the first
        pending.fail(
            1,
            crate::shared::responses::ResponseError::new(ErrorCode::Internal, "second".to_owned()),
        );
        assert!(!pending.is_pending());
        let failure = pending.take_failure().expect("the failure was not kept");
        assert_eq!(failure.code(), ErrorCode::StorageRead);
        // and it is taken once
        assert!(pending.take_failure().is_none());
    }

    #[test]
    /// A parked get gives its replay back the filter's lookup its first execution kept, and a fresh get
    /// has none until an execution keeps one
    /// ([O233](../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition))
    fn a_parked_get_keeps_its_lookup_for_its_replays() {
        // a fresh get of two partitions holds no lookup yet
        let key = ParkKey::of(&meta(Uuid::new_v4(), Uuid::new_v4(), 1));
        let mut parked = PendingGets::with_capacity(1);
        let mut pending = parked
            .resume::<u32, Vec<u64>>(&key, &[1, 2], None)
            .expect("a fresh get was refused");
        assert_eq!(pending.take_set(), None);
        // its first execution reads one partition, keeps the lookup it built and parks on the other
        pending.fill(0, vec![7]);
        pending.keep_set(vec![11, 12]);
        parked.park(key, pending);
        // the replay is handed that lookup, which it takes for its own execution
        let mut resumed = parked
            .resume::<u32, Vec<u64>>(&key, &[1, 2], None)
            .expect("the parked get was not kept");
        assert_eq!(resumed.take_set(), Some(vec![11, 12]));
        assert_eq!(resumed.take_set(), None);
        // and what it found is still there beside it
        assert_eq!(resumed.rank(2), Some(1));
        resumed.fill(1, vec![8]);
        assert_eq!(resumed.finish().rows, vec![7, 8]);
    }

    #[test]
    /// An eviction pass summarizes itself without underflowing on a drifted counter
    fn eviction_logging_cannot_underflow() {
        // an ordinary pass takes the partitions it dropped off of the counter
        assert_eq!(eviction_totals(1000, 600, 400), (400, 0));
        // a counter that had already drifted low floors at 0, so the partitions we
        // dropped are accounted for more than the counter could give back
        assert_eq!(eviction_totals(300, 0, 900), (300, 600));
        // and a counter that somehow grew across the pass reports nothing reclaimed
        // rather than taking the shard down from a log statement
        assert_eq!(eviction_totals(600, 1000, 0), (0, 0));
    }

    #[test]
    /// A shrinking partition subtracts its diff instead of wrapping the counter
    fn memory_usage_shrinks_without_wrapping() {
        // a shrink takes exactly its own size off of our usage
        let memory_usage = RefCell::new(1000);
        adjust_memory_usage(&memory_usage, -100);
        assert_eq!(*memory_usage.borrow(), 900);
        // growing adds the diff back on
        adjust_memory_usage(&memory_usage, 250);
        assert_eq!(*memory_usage.borrow(), 1150);
        // a shrink larger than our usage saturates at 0 rather than wrapping
        adjust_memory_usage(&memory_usage, -2000);
        assert_eq!(*memory_usage.borrow(), 0);
        // and a shrink against an empty counter stays there
        adjust_memory_usage(&memory_usage, -1);
        assert_eq!(*memory_usage.borrow(), 0);
    }
}
