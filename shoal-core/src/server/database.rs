//! The trait a Shoal database implements to be served
//!
//! This is the server half of a schema. Every one of its methods names something only an engine
//! has - a glommio task queue, the shard's channels, the storage loaders, the server config.
//!
//! It used to live in `shared/traits.rs`, where nine of its methods carried
//! `#[cfg(feature = "server")]` and four did not, and where the gating could not have worked
//! either way: the imports those signatures needed sat at module scope with no `cfg` on them at
//! all. Turning the feature off produced a build failure rather than a client. It moved here in
//! F15, and the nine attributes went with it - a trait that only exists in the engine has no use
//! for a flag saying so.
//!
//! A `#[shoal::db(client)]` schema does not implement this, and that is the whole difference
//! between a client build and a server one.

use glommio::TaskQueueHandle;
use kanal::{AsyncReceiver, AsyncSender};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::Span;
use uuid::Uuid;

use crate::server::messages::{Answer, LoadedPartitionKinds, QueryMetadata, ServerMsg};
use crate::server::replication::CommandResult;
use crate::server::replication::PendingDigest;
use crate::server::routing::{ArchivedShardRouting, ShardRouting};
use crate::server::tables::ApplyStep;
use crate::server::{Conf, ServerError};
use crate::shared::identity::TableId;
use crate::shared::protocol::peer::Command;
use crate::shared::queries::{ArchivedQueries, Queries};
use crate::shared::responses::ResponseError;
use crate::shared::traits::{QuerySupport, TableNameSupport};
use crate::storage::{CompactionJob, FullArchiveMap, LoaderMsg, Loaders, RecoveryStats};

/// The core trait that all databases in shoal must support
pub trait ShoalDatabase: 'static + Sized
where
    // a share a peer forwards back is bytes on the wire, checked and deserialized where it is
    // merged, so every database's response type has to round trip through rkyv the same way its
    // queries do ([F38](../../../docs/src/features/inter-node-transport.md)). A `where` on the
    // trait makes this an implied bound wherever `D: ShoalDatabase` appears, rather than one
    // every caller of the pool has to repeat
    for<'a> <<Self::ClientType as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    <<Self::ClientType as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
        rkyv::Deserialize<
            <Self::ClientType as QuerySupport>::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// This databases external client type
    ///
    /// Its queries have to be routable both ways, because only something that owns a ring
    /// implements this trait at all: [`ArchivedShardRouting`] is what the coordinator routes a
    /// bundle by without deserializing it, and [`ShardRouting`] is the same decision over a
    /// deserialized query, kept as the reference the tests check that against. A
    /// `#[shoal::db(client)]` schema implements neither, which is what keeps them - and
    /// therefore the ring and the shard - out of a client build.
    type ClientType: QuerySupport<QueryKinds: ShardRouting + ArchivedShardRouting, TableNames = Self::TableNames>
        + Sized;

    /// The different tables in this database
    type TableNames: TableNameSupport;

    /// Create a new shoal db instance
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The name of the shard that owns this table
    /// * `conf` - A shoal config
    #[allow(async_fn_in_trait)]
    async fn new(
        shard_name: &str,
        shard_archive_map: &FullArchiveMap<Self::TableNames>,
        loader_channels: &mut HashMap<
            Loaders,
            (
                AsyncSender<LoaderMsg<Self::TableNames>>,
                AsyncReceiver<LoaderMsg<Self::TableNames>>,
            ),
        >,
        conf: &Conf,
        medium_priority: TaskQueueHandle,
        merge_priority: TaskQueueHandle,
        memory_usage: &Arc<RefCell<usize>>,
        lru: &Arc<RefCell<crate::server::memory::EvictionList<(Self::TableNames, u64)>>>,
        shard_local_tx: &AsyncSender<ServerMsg<Self>>,
    ) -> Result<Self, ServerError>;

    /// Initialize the different loaders for our storage kinds
    #[allow(async_fn_in_trait)]
    async fn init_storage_loaders(
        &self,
        table_map: &FullArchiveMap<Self::TableNames>,
        loader_channels: &mut HashMap<
            Loaders,
            (
                AsyncSender<LoaderMsg<Self::TableNames>>,
                AsyncReceiver<LoaderMsg<Self::TableNames>>,
            ),
        >,
        shard_local_tx: &AsyncSender<ServerMsg<Self>>,
    ) -> Result<(), ServerError>;

    /// Get what replaying every tables intent logs had to discard
    ///
    /// Tables are built before a shard finishes starting, so this is the whole of
    /// what this shards recovery lost by the time its startup summary is emitted.
    fn recovery_stats(&self) -> RecoveryStats;

    /// The bytes every table's partition index holds, estimated from their capacities
    fn index_bytes(&self) -> usize {
        // a schema that does not say holds none it can count
        0
    }

    /// Build a default queries bundle
    #[must_use]
    fn queries() -> Queries<Self::ClientType> {
        Queries::default()
    }

    /// Read a bundle back out of the buffer it arrived in, without validating it again
    ///
    /// This is how a shard reaches the query it was routed: the coordinator hands on the
    /// bundle's buffer rather than a deserialized query, and the shard reads its own query out
    /// of it ([F26](../../../docs/src/features/archive-routed-requests.md)). Validating here
    /// would mean every shard walking the whole bundle to reach one query in it, which costs
    /// more than the copy this exists to avoid.
    ///
    /// # Arguments
    ///
    /// * `buff` - The bundle's buffer, already validated
    ///
    /// # Safety
    ///
    /// `buff` must be bytes some caller has already validated as an `ArchivedQueries` of this
    /// schema, with [`crate::shared::queries::Queries::access`], and must not have been written
    /// to since. The coordinator validates once per bundle before sharing it and the buffer it
    /// shares is an immutable [`bytes::Bytes`], which is what discharges both halves of that on
    /// the only path that calls this. Bytes off a socket do not satisfy it.
    unsafe fn unarchive_queries(buff: &[u8]) -> &ArchivedQueries<Self::ClientType> {
        // load an archived type from a slice
        unsafe { rkyv::access_unchecked::<ArchivedQueries<Self::ClientType>>(buff) }
    }

    /// Turn one query of an already validated bundle back into a query this shard can execute
    ///
    /// This is the only copy a request pays for now. The coordinator routes by the scalars in
    /// the archive and hands the buffer on, so every `String`, `Vec` and filter a query carries
    /// is copied out here, once, on the shard that is about to read them
    /// ([F26](../../../docs/src/features/archive-routed-requests.md)).
    ///
    /// # Arguments
    ///
    /// * `archived` - The query to deserialize, read out of the bundle it arrived in
    ///
    /// # Errors
    ///
    /// Returns whatever rkyv failed to deserialize the query with.
    /// This has no default body on purpose. Writing one means proving
    /// `Archived<QueryKinds>: Deserialize<QueryKinds, _>` for every schema at once, which is
    /// not provable from the bounds this trait has - the derive knows the concrete enum and
    /// rkyv has already written that impl for it, so the one line lives there instead.
    fn deserialize_query(
        archived: &<<Self::ClientType as QuerySupport>::QueryKinds as rkyv::Archive>::Archived,
    ) -> Result<<Self::ClientType as QuerySupport>::QueryKinds, rkyv::rancor::Error>;

    /// Handle messages for different table types
    ///
    /// The answer comes back as an [`Answer`] rather than a response, because a get whose
    /// partitions are all resident is serialized inside the table that found its rows rather
    /// than after ([O2](../../../docs/src/appendix/optimizations.md)). Those rows cannot outlive
    /// the scan, so the bytes come back where the response would have.
    #[allow(async_fn_in_trait)]
    async fn handle(
        &mut self,
        meta: QueryMetadata,
        typed_query: <Self::ClientType as QuerySupport>::QueryKinds,
    ) -> Option<(
        Uuid,
        Uuid,
        crate::server::stage_profile::StageStamps,
        Answer<<Self::ClientType as QuerySupport>::ResponseKinds>,
    )>;

    /// Mark partitions as evictable if they are no longer in the intent log
    ///
    /// # Arguments
    ///
    /// * `table_name` - The name of the table with the partition to mark as evictable
    /// * `generation` - The generation of data to mark as evictable
    /// * `partitions` - The partitions to mark as evictable
    fn mark_evictable(
        &mut self,
        table_name: Self::TableNames,
        generation: u64,
        partitions: Vec<u64>,
    );

    /// Evict specific partitions from a table
    ///
    /// # Arguments
    ///
    /// * `table_name` - The name of the table to evict data from
    /// * `victims` - The partitions to evict
    #[allow(async_fn_in_trait)]
    fn evict(&mut self, table_name: Self::TableNames, victims: Vec<u64>);

    /// Flush any in flight writes to disk
    #[allow(async_fn_in_trait)]
    async fn flush(&mut self) -> Result<(), ServerError>;

    /// Check if any of our tables intent logs are due to be rotated
    ///
    /// The shard asks this on every message it handles, so it is deliberately
    /// synchronous — it only reads position counters and never touches storage.
    fn compaction_due(&self) -> bool;

    /// Get all flushed messages and send their response back
    ///
    /// Each carries its client, its bundle, the coordinator's attempt at the bundle - which a
    /// relay judges a cancel by ([F75](../../../docs/src/features/client-cancel.md)) - its span,
    /// its stamps and its response.
    ///
    /// # Arguments
    ///
    /// * `flushed` - The flushed response to send back
    #[allow(async_fn_in_trait)]
    async fn handle_flushed(
        &mut self,
        flushed: &mut Vec<(
            Uuid,
            Uuid,
            u64,
            tracing::Span,
            crate::server::stage_profile::StageStamps,
            <Self::ClientType as QuerySupport>::ResponseKinds,
        )>,
    ) -> Result<(), ServerError>;

    /// Load a partition and execute any pending queries
    #[allow(async_fn_in_trait)]
    async fn load_partition(
        &mut self,
        loaded: LoadedPartitionKinds<Self>,
        shard_local_tx: &AsyncSender<ServerMsg<Self>>,
    ) -> Result<(), ServerError>;

    /// Release the queries waiting on a partition that could not be read
    ///
    /// This is the other half of [`ShoalDatabase::load_partition`]: between them they cover
    /// every outcome a partition read can have, and a read whose outcome reaches neither
    /// leaves its queries parked for the life of the process.
    ///
    /// # Arguments
    ///
    /// * `table` - The table the partition that could not be read belongs to
    /// * `span` - The span of the read that gave up, which the queries it releases are linked to
    /// * `partition_id` - The partition that could not be read
    /// * `error` - What the released queries should answer with, if this was a failure at all
    /// * `shard_local_tx` - The channel to replay the released queries on
    #[allow(async_fn_in_trait)]
    async fn fail_partition(
        &mut self,
        table: Self::TableNames,
        partition_id: u64,
        span: &Span,
        error: Option<ResponseError>,
        shard_local_tx: &AsyncSender<ServerMsg<Self>>,
    ) -> Result<(), ServerError>;

    /// The command a write proposes through its tablet group, or none for a read
    ///
    /// The table the write names, the partition key it names, and the table's intent serialized
    /// once - the bytes every replica's log and state machine see
    /// ([F40](../../../docs/src/features/replication.md)).
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    /// * `form` - Which form of its intent the write is proposed as, by the wire its cluster has activated:
    ///   an update's row bound past wire 25 ([item 378](../../../docs/src/appendix/resolved/update-row-bound.md)),
    ///   and its key's name too past wire 26
    ///   ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md))
    ///
    /// # Errors
    ///
    /// Fails if the write's intent cannot be archived, which fails that one write
    /// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    fn write_command(
        &self,
        query: &<Self::ClientType as QuerySupport>::QueryKinds,
        form: crate::server::tables::IntentForm,
    ) -> Result<Option<(Self::TableNames, u64, Vec<u8>)>, ServerError>;

    /// The wire version a query's condition needs, or none if it is not a conditional write
    ///
    /// A replicated conditional write is refused until the cluster has activated the wire
    /// version whose replicas all judge its kind
    /// ([F68](../../../docs/src/features/conditional-writes.md),
    /// [F174](../../../docs/src/features/conditions-on-any-field.md)).
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    fn condition_wire(query: &<Self::ClientType as QuerySupport>::QueryKinds) -> Option<u8>;

    /// Apply a committed command to the table it names, in committed order
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `command` - The command
    /// * `generation` - The WAL generation the command's frame is in
    /// * `skip_disk` - Whether to answer without reading, because a read was already tried
    fn apply_command(
        &mut self,
        table: Self::TableNames,
        command: &Command,
        generation: u64,
        skip_disk: bool,
    ) -> ApplyStep;

    /// The stripe row a command of a bucket's stripe table inserts, if it is a stripe commit
    ///
    /// What the apply reads to judge a stripe commit's placement claim and to derive the missed
    /// record from once it applied ([F88](../../../docs/src/features/recovery-and-moves.md)).
    /// None for every other table and command.
    ///
    /// # Arguments
    ///
    /// * `table` - The table the command names
    /// * `command` - The command
    fn stripe_commit_of(
        table: Self::TableNames,
        command: &Command,
    ) -> Option<crate::shared::stripes::StripeRow> {
        // a schema with no bucket has no stripe table
        let _ = (table, command);
        None
    }

    /// The response a proposal's result is answered with, in the table's own variant
    ///
    /// # Arguments
    ///
    /// * `table` - The table the write named
    /// * `id` - The bundle the write arrived in
    /// * `index` - The index the answer is owed under
    /// * `end` - Whether the write was the last of its stream
    /// * `result` - What applying it produced
    fn write_response(
        table: Self::TableNames,
        id: Uuid,
        index: usize,
        end: bool,
        result: CommandResult,
    ) -> <Self::ClientType as QuerySupport>::ResponseKinds;

    /// Ask a table for a partition a replicated apply needs, saying whether a read is coming
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `partition_key` - The partition
    /// * `span` - The span the read hangs off
    #[allow(async_fn_in_trait)]
    async fn request_load(
        &mut self,
        table: Self::TableNames,
        partition_key: u64,
        span: &Span,
    ) -> Result<bool, ServerError>;

    /// Every table's compactor channel, for the shard to hand a WAL segment to
    ///
    /// A table with no compactor - an ephemeral one - is not listed.
    fn compaction_sinks(&self) -> Vec<(Self::TableNames, AsyncSender<CompactionJob>)>;

    /// Hash a table's applied state, for a fixture comparing replicas
    ///
    /// Reads the archived partitions beside the resident ones, so it is asynchronous
    /// ([F43](../../../docs/src/features/node-recovery.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    #[allow(async_fn_in_trait)]
    async fn digest_table(&self, table: Self::TableNames) -> Result<(u64, u64), ServerError>;

    /// Compare a table's order index on this shard with its live partitions
    /// ([F164](../../../docs/src/features/order-index-at-apply.md))
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    #[allow(async_fn_in_trait)]
    async fn check_order(&self, table: Self::TableNames) -> Result<crate::server::replication::OrderCheck, ServerError>;

    /// A table's order index on this shard, none for a table that declares no order
    /// ([F165](../../../docs/src/features/order-index-carried.md))
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    fn order_index(&self, table: Self::TableNames) -> Option<std::rc::Rc<crate::storage::fs::order_index::OrderIndex>>;

    /// Take a canonical cut of some tablets of a table, for a scrub
    ///
    /// Hashes the resident partitions on the loop and collects the archived ones to be read
    /// off it ([F44](../../../docs/src/features/repair.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablets` - The tablets
    #[allow(async_fn_in_trait)]
    async fn canonical_cut(
        &self,
        table: Self::TableNames,
        tablets: &[u16],
    ) -> Result<PendingDigest, ServerError>;

    /// Every resident partition of some tablets of a table, as its key and archived bytes
    ///
    /// What a volatile group's snapshot is cut from: an ephemeral table has no archive, and
    /// its resident partitions are the whole of its state
    /// ([F43](../../../docs/src/features/node-recovery.md)). A deleted row is not there.
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablets` - The tablets
    fn snapshot_partitions(&self, table: Self::TableNames, tablets: &[u16]) -> Vec<(u64, Vec<u8>)>;

    /// Capture one page of a walk of a tablet of a table, to be read off the loop
    ///
    /// The table's resident partitions in the page's range and its archive map's view of the
    /// same range, taken in one step on the loop so both describe the page's boundary
    /// ([F87](../../../docs/src/features/tablet-walk.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `bounds` - What the page asks for
    ///
    /// # Errors
    ///
    /// Fails if a resident partition cannot be serialized.
    fn walk_tablet(
        &self,
        table: Self::TableNames,
        bounds: &crate::server::tables::walk::WalkBounds,
    ) -> Result<crate::server::tables::walk::PendingWalk, ServerError>;

    /// Read a scan's spec of a table once, as the table's own filter and projection, for its page to
    /// carry through its admission, its route, its wait and every walk of its task: whether it keeps
    /// every row and every field, the only scan answered in partitions
    /// ([F143](../../../docs/src/features/scan-rows.md)), and whether it names a projection, which a page
    /// answered as an aggregate may not ([F156](../../../docs/src/features/shard-aggregates.md)), are judged
    /// as it is read
    /// ([O176](../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `spec` - The scan's spec, as a page carried it
    ///
    /// # Errors
    ///
    /// Bytes that are not the table's filter and projection, by name, or a table no scan reads.
    fn read_scan_spec(
        table: Self::TableNames,
        spec: &[u8],
    ) -> Result<crate::server::tables::walk::spec::ReadSpec, &'static str>;

    /// Write some of a scan page's partitions of a table into its answer in rows, each row held
    /// to the spec's filter and built as its projection (F143)
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `spec` - The scan's spec, as its page's admission read it for this table (O176)
    /// * `partitions` - The partitions, as the walk handed them out, in key order
    /// * `open` - Whether the page stopped inside the last of them
    /// * `body` - The page's answer so far
    /// * `budget` - The node's scan budget, which each chunk is drawn from before it is made
    /// * `steps` - The page's steps, taken after every chunk
    /// * `given_up` - Whether the page's waiter gave it up
    #[allow(clippy::too_many_arguments)]
    fn scan_rows<'a>(
        table: Self::TableNames,
        spec: &'a crate::server::tables::walk::spec::ReadSpec,
        partitions: &'a [crate::server::tables::walk::WalkedPartition],
        open: bool,
        body: &'a mut crate::server::tables::walk::rows::RowsBody,
        budget: &'a std::sync::Arc<crate::server::budget::Budget>,
        steps: &'a mut crate::server::steps::Steps,
        given_up: &'a dyn Fn() -> bool,
    ) -> crate::server::tables::walk::rows::Encoding<'a>;

    /// Write some of a listing's partitions of a bucket's `ObjectMeta` table into its answer: each
    /// live entry's fields as a `ListedObject`, never an object's bytes
    /// ([F158](../../../docs/src/features/bucket-listing-on-the-shard.md))
    ///
    /// Every other table refuses: a listing reads a bucket's object table alone.
    ///
    /// # Arguments
    ///
    /// * `table` - The table, a bucket's `ObjectMeta`
    /// * `partitions` - The partitions, as the walk handed them out, in key order
    /// * `open` - Whether the page stopped inside the last of them
    /// * `body` - The page's answer so far
    /// * `budget` - The node's scan budget, which each chunk is drawn from before it is made
    /// * `steps` - The page's steps, taken for every entry and after every chunk
    /// * `given_up` - Whether the page's waiter gave it up
    #[allow(clippy::too_many_arguments)]
    fn scan_listing<'a>(
        table: Self::TableNames,
        partitions: &'a [crate::server::tables::walk::WalkedPartition],
        open: bool,
        body: &'a mut crate::server::tables::walk::rows::RowsBody,
        budget: &'a std::sync::Arc<crate::server::budget::Budget>,
        steps: &'a mut crate::server::steps::Steps,
        given_up: &'a dyn Fn() -> bool,
    ) -> crate::server::tables::walk::rows::Encoding<'a>;

    /// What kind of number the field at a position of a table's rows is, if a scan's aggregate may name
    /// it: none for a field not marked `#[shoal(aggregate)]`, a position past its row's fields, and every
    /// field of a bucket's generated tables (F156)
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `position` - The field's position among its row's fields
    fn aggregate_kind(
        table: Self::TableNames,
        position: u16,
    ) -> Option<crate::shared::aggregates::AggregateKind>;

    /// What a scan may be grouped by of a table: its rows' fields and what kind of key each is, none for a
    /// bucket's generated tables, and the least a row of it takes archived
    /// ([F175](../../../docs/src/features/grouped-aggregates.md))
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    fn group_table(table: Self::TableNames) -> crate::shared::groups::GroupTable;

    /// Fold some of a scan page's partitions of a table into its aggregate, each row held to the spec's
    /// filter, and each one kept counted and folded into every term (F156)
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `spec` - The scan's spec, as its page's admission read it for this table (O176)
    /// * `partitions` - The partitions, as the walk handed them out, in key order
    /// * `body` - The page's aggregate so far
    /// * `steps` - The page's steps
    fn scan_aggregate<'a>(
        table: Self::TableNames,
        spec: &'a crate::server::tables::walk::spec::ReadSpec,
        partitions: &'a [crate::server::tables::walk::WalkedPartition],
        body: &'a mut crate::server::tables::walk::aggregate::AggregateBody,
        steps: &'a mut crate::server::steps::Steps,
    ) -> crate::server::tables::walk::aggregate::AggregateFold<'a>;

    /// Whether a table holds any partition of a tablet, resident or archived, from counts it
    /// keeps and never from a read
    ///
    /// What a scan's page skips a tablet by on its shard's loop
    /// ([F141](../../../docs/src/features/scan-pages-over-tablets.md)). It errs toward holding:
    /// a tablet whose every partition is dead still holds them until a merge rewrites them.
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablet` - The tablet
    fn tablet_holds(&self, table: Self::TableNames, tablet: u16) -> bool;

    /// What a table holds of a tablet, resident and archived, from the counts it keeps and never from
    /// a read: what a scan page's capture step judges a tablet small enough to take ahead of its walk by
    /// ([O174](../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablet` - The tablet
    fn tablet_counts(&self, table: Self::TableNames, tablet: u16) -> crate::server::tables::walk::TabletCounts;

    /// What a table holds in memory of each partition of a tablet, and how it lies over the archives
    /// ([F177](../../../docs/src/features/hot-partitions.md))
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablet` - The tablet
    fn resident_sizes(
        &self,
        table: Self::TableNames,
        tablet: u16,
    ) -> std::collections::HashMap<u64, crate::server::tables::sizes::ResidentSize>;

    /// The key of a partition as a table's memory has it, which a bucket's generated table never says (F177)
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `id` - The partition
    ///
    /// # Errors
    ///
    /// Fails if a row of it cannot be archived.
    fn resident_key(&self, table: Self::TableNames, id: u64) -> Result<crate::server::tables::sizes::ResidentKey, ServerError>;

    /// The key of the partition an archived record of a table is of, from a row in it: none for a record that
    /// holds no row, and for a bucket's generated table (F177)
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `bytes` - The record
    ///
    /// # Errors
    ///
    /// Fails if the bytes do not validate as a partition of the table.
    fn record_key(table: Self::TableNames, bytes: &[u8]) -> Result<Option<Vec<String>>, ServerError>;

    /// An encode step of some of a table's planned partitions, each as a fresh lookup of its key
    /// finds it: the first as a step of one partition takes it, and each after it whole into the
    /// room the step has left or not at all
    /// ([F137](../../../docs/src/features/encode-steps-together.md))
    ///
    /// Returns what the step encoded; every key it took is answered in `out`, in order.
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `batch` - What the step asks for
    /// * `out` - Where each key's answer goes
    ///
    /// # Errors
    ///
    /// Fails if a step's cursor does not validate, or a partition cannot be serialized.
    fn encode_tablet(
        &self,
        table: Self::TableNames,
        batch: &crate::server::tables::walk::EncodeBatch,
        out: &mut Vec<Option<crate::server::tables::walk::Captured>>,
    ) -> Result<crate::server::tables::walk::EncodeTook, ServerError>;

    /// A walked partition of a bucket's `StripeMeta` table as a stripe row, or none for any other table
    ///
    /// # Arguments
    ///
    /// * `table` - The table the partition was walked from
    /// * `bytes` - The walked partition's archived bytes
    fn walked_stripe(
        table: Self::TableNames,
        bytes: &[u8],
    ) -> Option<Result<crate::shared::stripes::StripeRow, ServerError>>;

    /// A walked partition of a bucket's `ObjectMeta` table as its row, or none for any other table
    /// (M20)
    ///
    /// # Arguments
    ///
    /// * `table` - The table the partition was walked from
    /// * `bytes` - The walked partition's archived bytes
    fn walked_object(
        table: Self::TableNames,
        bytes: &[u8],
    ) -> Option<Result<crate::shared::objects::ObjectRow, ServerError>>;

    /// Drop every resident partition of some tablets of a table
    ///
    /// What a snapshot install ends with on a persistent table, whose archives now hold the
    /// installed generation ([F43](../../../docs/src/features/node-recovery.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablets` - The tablets
    fn evict_tablets(&mut self, table: Self::TableNames, tablets: &[u16]);

    /// Replace every resident partition of some tablets of a table with a snapshot's records
    ///
    /// What a snapshot install is on an ephemeral table
    /// ([F43](../../../docs/src/features/node-recovery.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablets` - The tablets
    /// * `records` - The partitions, as their keys and archived bytes
    fn install_partitions(
        &mut self,
        table: Self::TableNames,
        tablets: &[u16],
        records: Vec<(u64, Vec<u8>)>,
    ) -> Result<(), ServerError>;

    /// The table a stable identity names, if the schema has it
    ///
    /// # Arguments
    ///
    /// * `id` - The identity
    fn table_of_id(id: TableId) -> Option<Self::TableNames>;

    /// The names of every persistent table, whose storage a configuration can set
    fn persistent_tables() -> Vec<&'static str>;

    /// Fold a shard's intent logs of a table into its archives, with no table built
    ///
    /// The rehome's first step on a standalone node
    /// ([F47](../../../docs/src/features/local-rehome.md)); an ephemeral table folds nothing.
    /// Returns how many partitions were written.
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The name of the shard whose logs are folded
    /// * `table` - The table
    /// * `conf` - The Shoal config
    #[allow(async_fn_in_trait)]
    async fn fold_intents(
        shard_name: &str,
        table: Self::TableNames,
        conf: &Conf,
    ) -> Result<u64, ServerError>;

    /// Write every archived partition some shards hold of a table as one snapshot file
    ///
    /// The export of a standalone node, after a fold
    /// ([F49](../../../docs/src/features/backup-and-recovery.md)); an ephemeral table
    /// refuses. Returns the manifest of the file written.
    ///
    /// # Arguments
    ///
    /// * `shard_names` - The shards whose archives are exported
    /// * `table` - The table
    /// * `conf` - The Shoal config
    /// * `path` - The file to write
    /// * `provenance` - Where the export is made and which file format it is written in
    /// * `group` - The group the file is written under, which a restore ignores
    /// * `table_fingerprint` - The table's own fingerprint
    #[allow(async_fn_in_trait)]
    async fn export_archives(
        shard_names: &[String],
        table: Self::TableNames,
        conf: &Conf,
        path: &std::path::Path,
        provenance: &crate::server::replication::snapshot::SnapshotProvenance,
        group: crate::shared::identity::GroupId,
        table_fingerprint: u64,
    ) -> Result<crate::server::replication::snapshot::SnapshotManifest, ServerError>;

    /// Shutdown this table and flush any data to disk if needed
    #[allow(async_fn_in_trait)]
    async fn shutdown(self) -> Result<(), ServerError>;
}
