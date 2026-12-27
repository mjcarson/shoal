//! The file system storage module for shoal

use conf::{Durability, FileSystemTableConf};
use futures::stream::FuturesUnordered;
use futures::{AsyncWriteExt, StreamExt};
use glommio::io::{DmaStreamWriter, DmaStreamWriterBuilder, OpenOptions, ReadResult};
use glommio::{Task, TaskQueueHandle};
use gxhash::GxHasher;
use kanal::{AsyncReceiver, AsyncSender};
use rkyv::bytecheck::CheckBytes;
use rkyv::de::Pool;
use rkyv::rancor::Strategy;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::Archive;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::hash::Hasher;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{event, instrument, Level, Span};

mod compactor;
pub mod conf;
pub(crate) mod index;
mod loader;
pub(crate) mod map;
mod pieces;
pub mod order_index;
pub(crate) mod reader;
mod stream;
#[cfg(test)]
mod stream_tests;
pub mod sweep;
#[cfg(test)]
mod tests;

use compactor::FileSystemCompactor;
use index::Probe;
pub use map::{
    record_checksum, ArchiveMap, ChainEntry, ChainRead, CheckFn, FoldFn, FragmentFoldFn, GroupUsage, Loadable, OpenArchive,
    RecordRead,
    TabletUsage, UsageVersion,
    MAX_BASE_RECORDS, UNPACKED_BASE_RECORDS,
};
use reader::IntentLogReader;
use stream::StreamWriter;

use super::{
    CompactionJob, FlushProgress, IntentReadSupport, LogFault, RecoveryStats, StorageSupport,
};
use crate::server::database::ShoalDatabase;
use crate::server::messages::ServerMsg;
use crate::server::replication::{ArchivedCut, LostArchive};
use crate::server::shard::inbox::LoadLevel;
use crate::server::stage_profile::StageDurability;
#[cfg(feature = "stage-profile")]
use crate::server::stage_profile::StageStamps;
use crate::server::{Conf, ServerError, ShoalError};
use crate::shared::levels::LatencyLevel;
use crate::shared::traits::{PartitionKeySupport, RkyvSupport, TableNameSupport};
use crate::storage::{ArchiveMapKinds, FilteredFullArchiveMap, FullArchiveMap, LoaderMsg, Loaders};
use crate::tables::partitions::{
    CheckRefused, CheckedRecord, DecodedPieces, MaybeLoaded, PartitionBytes, PartitionSupport, ValidatedArchive,
};
use crate::tables::ResidentPartitions;
use loader::FsLoader;
use uuid::Uuid;

/// Find inactive intent log files for this shard, sorted by generation ascending
///
/// # Arguments
///
/// * `intent_dir` - The intent log directory to scan
/// * `shard_name` - The name of the shard to find inactive logs for
pub fn find_inactive_intent_logs(intent_dir: &PathBuf, shard_name: &str) -> Vec<(u64, PathBuf)> {
    let prefix = format!("{shard_name}-inactive-");
    let mut inactive_logs: Vec<(u64, PathBuf)> = Vec::new();
    // use std::fs::read_dir since this only runs during startup recovery
    if let Ok(entries) = std::fs::read_dir(intent_dir) {
        for entry in entries.flatten() {
            let file_name = entry.file_name();
            let name = file_name.to_string_lossy();
            if let Some(gen_str) = name.strip_prefix(&prefix) {
                if let Ok(gen) = gen_str.parse::<u64>() {
                    inactive_logs.push((gen, entry.path()));
                }
            }
        }
    }
    // sort by generation ascending so we replay in order
    inactive_logs.sort_by_key(|(gen, _)| *gen);
    inactive_logs
}

/// Where a table's writes are logged before they reach an archive
///
/// A standalone node's table writes its own intent log. On a cluster node the shard's shared
/// WAL is the log - every write is a replicated command the tablet group commits and the shard
/// applies - so the table writes none of its own, and what it keeps is the WAL generation the
/// shard tells it a command was applied in ([F40](../../../docs/src/features/replication.md)).
/// Decided once, at construction, from whether the configuration carries a `cluster:` block.
pub enum LogSink<D: ShoalDatabase> {
    /// This table's own intent log, which standalone writes
    Intent(StreamWriter<D>),
    /// The shard's shared WAL, which the shard writes and this engine only hears the generation of
    Shared {
        /// The WAL's active generation, as the shard last said
        generation: u64,
    },
}

/// Deserialize one checked piece of a merge read as a table's partition type and join it onto the
/// pieces decoded before it: what the loader decodes a get's merge with, a step a piece, in its own task
/// ([O201](../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
///
/// The piece is made an archive from the loader's check of it, never validated again (O165), and its
/// rows joined with [`IntentReadSupport::join_piece`], which counts their size as it goes, so this
/// walks its one piece and nothing before it.
///
/// # Arguments
///
/// * `joined` - The pieces decoded so far, none for the first
/// * `piece` - The next piece, checked
///
/// # Errors
///
/// A piece checked as another type or not at all, one that does not deserialize, a joined copy of
/// another type, or a kind never written in pieces, each as why.
fn decode_piece<P, R>(joined: Option<DecodedPieces>, piece: CheckedRecord) -> Result<DecodedPieces, CheckRefused>
where
    P: IntentReadSupport<R> + 'static,
    R: PartitionKeySupport + 'static,
    <P as Archive>::Archived: rkyv::Deserialize<P, Strategy<Pool, rkyv::rancor::Error>>,
{
    // the piece read where it lies as the check found it, and deserialized
    let archive = ValidatedArchive::<P, _>::from_checked(piece).map_err(|error| CheckRefused::of(&error))?;
    // a test may hold this piece's decode on the cpu, as a large deserialization would
    crate::server::faults::stretch_piece_decode();
    let later = hotpath::measure_block!("decode_piece::deserialize", {
        <P as RkyvSupport>::deserialize(archive.archived()).map_err(|error| CheckRefused::of(&error))?
    });
    // the pieces before it taken back as the same type, which only a decode of this table made them
    let joined = match joined {
        Some(joined) => Some(
            joined
                .into_partition::<P>()
                .ok_or_else(|| CheckRefused::of(&"pieces decoded as another partition type"))?,
        ),
        None => None,
    };
    // its rows joined onto theirs, its size counted from its own rows alone
    let joined = P::join_piece(joined, later).map_err(|error| CheckRefused::of(&error))?;
    Ok(DecodedPieces::of(joined))
}

/// Deserialize one checked fragment of a get's chain of pieces as a table's partition type and fold it over the
/// partition its pieces were decoded into: what the loader folds a chain's fragments with, a step a fragment, in
/// its own task, after it has decoded every piece as [`decode_piece`] decodes a merge's
/// ([O228](../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
///
/// The fragment is made an archive from the loader's check of it, never validated again (O165), and its rows
/// folded with [`IntentReadSupport::fold_decoded`], which counts their size as it goes, so this walks its one
/// fragment and nothing of the partition under it.
///
/// # Arguments
///
/// * `joined` - The partition the pieces were decoded into, and the fragments before this one folded over
/// * `fragment` - The next fragment, checked
///
/// # Errors
///
/// A fragment checked as another type or not at all, one that does not deserialize, a decoded partition of
/// another type, or a kind never written in pieces, each as why.
fn fold_fragment<P, R>(joined: DecodedPieces, fragment: CheckedRecord) -> Result<DecodedPieces, CheckRefused>
where
    P: IntentReadSupport<R> + 'static,
    R: PartitionKeySupport + 'static,
    <P as Archive>::Archived: rkyv::Deserialize<P, Strategy<Pool, rkyv::rancor::Error>>,
{
    // the fragment read where it lies as the check found it, and deserialized
    let archive = ValidatedArchive::<P, _>::from_checked(fragment).map_err(|error| CheckRefused::of(&error))?;
    // a test may hold this fragment's decode on the cpu, as a large deserialization would
    crate::server::faults::stretch_piece_decode();
    let later = hotpath::measure_block!("fold_fragment::deserialize", {
        <P as RkyvSupport>::deserialize(archive.archived()).map_err(|error| CheckRefused::of(&error))?
    });
    // the decoded pieces taken back as the same type, which only a decode of this table made them
    let joined = joined
        .into_partition::<P>()
        .ok_or_else(|| CheckRefused::of(&"pieces decoded as another partition type"))?;
    // its rows folded over theirs, its size counted from its own rows alone
    let folded = P::fold_decoded(joined, later).map_err(|error| CheckRefused::of(&error))?;
    Ok(DecodedPieces::of(folded))
}

/// Store shoal data in an existing filesytem for persistence
pub struct FileSystem<D: ShoalDatabase> {
    /// The name of the shard we are storing data for
    shard_name: String,
    /// The name of the table we are storing data for, which names its directories
    table: &'static str,
    /// The path to our current intent log
    intent_path: PathBuf,
    /// The log this table's writes go through
    sink: LogSink<D>,
    /// The current intent log generation
    ///
    /// This starts at 1 rather than 0 so that a generation of 0 can be used to mean
    /// "no generation has been compacted yet" by anything gating on durability.
    pub generation: u64,
    /// The medium priority task queue
    medium_priority: TaskQueueHandle,
    /// The queue this table's merges run in, at a goal that makes their steps' yields real
    /// ([O192](../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
    merge_priority: TaskQueueHandle,
    /// The config for this table
    pub table_conf: FileSystemTableConf,
    /// The channel to send intent log compactions on
    pub intent_tx: AsyncSender<CompactionJob>,
    /// The different tasks spawned by this shards file system storage engine
    pub tasks: FuturesUnordered<Task<Result<(), ServerError>>>,
    /// The shard local shared map of archive/partition data
    map: Arc<ArchiveMap>,
    /// Whether this table's intent log failed a write or an fdatasync
    ///
    /// Set once, by [`FileSystem::fail`], and never cleared: a failed log takes no more writes
    /// and is never rotated, synced or compacted again until the server is restarted
    /// ([Resolved #122](../../../../docs/src/appendix/resolved/intent-log-failure.md)).
    failed: bool,
}

/// How many times a canonical cut's archived half is taken again after an archive it named was
/// removed under it, before its last try
const CUT_RETRIES: usize = 3;

/// Where every archived partition of some tablets lives, with a handle per archive
///
/// The index is scanned as it stood when the cut was asked for, which is the boundary, since
/// the shard's loop waits for the cut and the scan's view is taken before it awaits anything.
/// Reading the index's pages lets an archive pass run, and one that removes an archive the
/// scan named makes its handle fail to open; the cut is then taken again, which is the same
/// state: no write is applied while the loop waits, and a pass moves records without changing
/// them ([F76](../../../../docs/src/features/paged-archive-map.md)). An archive still gone on the
/// last try is no race but a loss: the cut is taken with it held as lost, so a scrub's digest
/// counts its records as failures rather than the copy reporting nothing
/// ([Resolved #363](../../../../docs/src/appendix/resolved/lost-archive-repaired.md)).
///
/// # Arguments
///
/// * `map` - The table's archive map
/// * `tablets` - The tablets
/// * `resident` - The keys the table already hashed from memory
pub(crate) async fn cut_archived(
    map: &Arc<ArchiveMap>,
    tablets: &[u16],
    resident: &HashSet<u64>,
) -> Result<ArchivedCut, ServerError> {
    // a few tries, each a whole cut
    let mut tries = 0;
    loop {
        match cut_archived_once(map, tablets, resident, tries == CUT_RETRIES).await {
            Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, .. }))
                if tries < CUT_RETRIES =>
            {
                tries += 1;
                event!(Level::WARN, msg = "an archive a cut named was removed while it read the index; cutting again", %archive, tries);
            }
            outcome => return outcome,
        }
    }
}

/// One try at a canonical cut's archived half: the tablets scanned, then a handle an archive
///
/// # Arguments
///
/// * `map` - The table's archive map
/// * `tablets` - The tablets
/// * `resident` - The keys the table already hashed from memory
/// * `last` - Whether this is the cut's last try, on which an archive whose file is gone is held
///   as lost rather than failing the try
async fn cut_archived_once(
    map: &Arc<ArchiveMap>,
    tablets: &[u16],
    resident: &HashSet<u64>,
    last: bool,
) -> Result<ArchivedCut, ServerError> {
    // every live partition of the tablets that is not resident, in key order, as the index
    // stood before the scan awaited anything; a resident one's archives are counted, since one
    // lost is a partition this copy holds only until it is evicted (item 363)
    let mut scan = map.scan_tablets(tablets);
    let mut entries: Vec<ChainEntry> = Vec::new();
    let mut resident_in: HashMap<Uuid, u64> = HashMap::new();
    while let Some((key, chain)) = scan.next().await? {
        if resident.contains(&key) {
            // each archive once a partition, however many of its records are there
            let mut archives: Vec<Uuid> = chain.records().map(|entry| entry.archive).collect();
            archives.sort_unstable();
            archives.dedup();
            for archive in archives {
                *resident_in.entry(archive).or_default() += 1;
            }
        } else {
            entries.push(chain);
        }
    }
    // a shared handle per distinct archive, which outlives the archive's unlink, and whose
    // format verifies its reads whatever the map does with the archive meanwhile (item 341):
    // every record's archive, a piece's as much as its base's (F133), and every resident
    // partition's, so a lost one is found though no record of it is read
    let mut archives: Vec<Uuid> = entries
        .iter()
        .flat_map(|chain| chain.records().map(|entry| entry.archive))
        .chain(resident_in.keys().copied())
        .collect();
    archives.sort_unstable();
    archives.dedup();
    let mut handles: HashMap<Uuid, OpenArchive> = HashMap::new();
    let mut lost: HashMap<Uuid, LostArchive> = HashMap::new();
    for archive in archives {
        match map.get_archive(&archive).await {
            Ok(handle) => {
                handles.insert(archive, handle);
            }
            // gone on the last try while the map still counts live records in it is a loss, held so
            // the digest counts what it held; one the counters no longer name was removed by a pass
            // that moved its records, a race the cut still fails on as it did
            Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, path }))
                if last && map.counts_live(&archive) =>
            {
                event!(Level::ERROR, msg = "a cut found an archive the map names lost; its records are counted as failures", %archive, path = %path.display());
                let resident = resident_in.get(&archive).copied().unwrap_or(0);
                lost.insert(archive, LostArchive { path, resident });
            }
            // and anything else, a missing archive before the last try among it: the race with a
            // pass that removed it, so the handles taken so far are let go and the cut taken again
            Err(error) => {
                for (_, handle) in handles {
                    let _ = handle.release().await;
                }
                return Err(error);
            }
        }
    }
    Ok(ArchivedCut::new(map.clone(), entries, handles, lost))
}

/// The tablets an order index made again from its archives reads at once, so what it holds is bounded by
/// their partitions ([F165](../../../../docs/src/features/order-index-carried.md))
const ORDER_REBUILD_TABLETS: usize = 64;

// the attribute stays on the impl block it measures: an item put between them takes it, and `measure_all`
// refuses anything but a module or an impl block ([Resolved #452](../../../../docs/src/appendix/resolved/hotpath-attribute-on-its-impl.md))
#[cfg_attr(feature = "hotpath", hotpath::measure_all)]
impl<D: ShoalDatabase> FileSystem<D> {
    /// Stop writing to this table's intent log, having found that it failed
    ///
    /// Logs the failure once, at `ERROR`, with the log it happened to. What was durable before
    /// it stays durable and replays at the next start; nothing more is written, so every write
    /// after this is refused before a byte of it is staged
    /// ([Resolved #122](../../../../docs/src/appendix/resolved/intent-log-failure.md)).
    ///
    /// # Arguments
    ///
    /// * `error` - What the log failed with
    fn fail(&mut self, error: &ServerError) {
        // a log fails once, and is reported once
        if self.failed {
            return;
        }
        self.failed = true;
        // the operator has to act on this, so it says where and what
        event!(
            Level::ERROR,
            msg = "this table's intent log failed and takes no more writes until the server is restarted",
            shard = %self.shard_name,
            path = %self.intent_path.display(),
            generation = self.generation,
            error = %error,
        );
    }

    /// Whether this table's intent log has failed, reported or not
    fn log_failed(&self) -> bool {
        // a background task may have hit the failure before a sweep reported it
        match &self.sink {
            LogSink::Intent(writer) => self.failed || writer.failed(),
            LogSink::Shared { .. } => false,
        }
    }

    ///// Get a new stream writer for this shard
    /////
    ///// # Arguments
    /////
    ///// * `name` - This shards name
    ///// * `table_conf` - The config for this table's storage engine
    //async fn new_writer(
    //    intent_path: &PathBuf,
    //    table_conf: &FileSystemTableConf,
    //) -> Result<DmaStreamWriter, ServerError> {
    //    // open this file
    //    // don't open with append or new writes will overwrite old ones
    //    let file = OpenOptions::new()
    //        .create(true)
    //        .read(true)
    //        .write(true)
    //        .dma_open(&intent_path)
    //        .await?;
    //    // wrap our file in a stream writer
    //    let writer = DmaStreamWriterBuilder::new(file)
    //        .with_buffer_size(table_conf.latency_sensitive.buffer_size)
    //        .with_write_behind(table_conf.latency_sensitive.write_behind)
    //        .build();
    //    Ok(writer)
    //}

    /// Spawn a compactor on this shard
    async fn spawn_intent_compactor<
        T: IntentReadSupport<R> + 'static,
        R: PartitionKeySupport + 'static,
    >(
        &mut self,
        table_name: D::TableNames,
        compact_rx: AsyncReceiver<CompactionJob>,
        shard_local_tx: &AsyncSender<ServerMsg<D>>,
    ) -> Result<(), ServerError>
    where
        <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <T as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
        for<'a> <T::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // build a compactor
        let compactor = FileSystemCompactor::<T, R, D>::with_capacity(
            table_name,
            &self.table_conf,
            compact_rx,
            shard_local_tx,
            &self.map,
            1000,
        )
        .await?;
        // spawn this compactor into the merge queue, whose goal is what makes its steps' yields real: medium's
        // 100 ms arms no preemption a write's disk completion is seen by (O192). A test that holds the merges'
        // steps spawns it into medium, as before
        let queue = if crate::server::faults::merge_yields_held() {
            self.medium_priority
        } else {
            self.merge_priority
        };
        let compactor_handle = glommio::spawn_local_into(async move { compactor.start().await }, queue)?;
        // add this compactor to our task list
        self.tasks.push(compactor_handle);
        Ok(())
    }

    /// Read a single intent log file, collecting its entries and what they need loaded
    ///
    /// This deliberately does not replay anything. Loading a partition an update
    /// names overwrites whatever is already in the partition map, so every log has
    /// to be read, and every partition loaded, before any log is replayed.
    ///
    /// # Arguments
    ///
    /// * `intent_path` - The path to the intent log file to read
    /// * `to_load` - The set of partition keys these intents need loaded
    /// * `stats` - The counts of what this recovery has discarded
    #[instrument(name = "FileSystem::read_intent_log", skip_all, err(Debug))]
    async fn read_intent_log<P: IntentReadSupport<R> + PartitionSupport, R: PartitionKeySupport>(
        &self,
        intent_path: &PathBuf,
        to_load: &mut HashSet<u64>,
        stats: &mut RecoveryStats,
    ) -> Result<Vec<ReadResult>, ServerError> {
        // instance a vec to store this logs intent reads
        let mut reads = Vec::with_capacity(1000);
        // create an intent log reader
        let mut reader = IntentLogReader::new(intent_path).await?;
        // iterate over entries and collect the partitions we need to load
        while let Some(read) = reader.next_buff().await? {
            // name any partitions needed to properly handle updates
            <P as IntentReadSupport<R>>::scan_keys(&read, to_load)?;
            // add this read to our read list
            reads.push(read);
        }
        // a reader that stopped on a bad tail dropped everything after it
        if reader.truncated {
            // count this log as one we could not read to its end
            stats.truncated_logs += 1;
        }
        // close our reader
        reader.close().await?;
        Ok(reads)
    }

    /// Make an order index's entries again from its archives where it may not mirror them: the tablets a
    /// change of their archives left marked, or every tablet the archives hold where it was opened with no
    /// manifest ([F165](../../../../docs/src/features/order-index-carried.md))
    ///
    /// Runs as the table opens, before its logs replay and before any write reaches it, a batch of
    /// tablets at a time so the entries it holds are bounded by a batch's partitions.
    ///
    /// # Arguments
    ///
    /// * `order` - The index
    ///
    /// # Errors
    ///
    /// A record or an index page that cannot be read, or a commit or the marks that cannot be saved:
    /// the table's start is refused, its marks left for the next.
    #[instrument(name = "FileSystem::make_order_again", skip_all, err(Debug))]
    async fn make_order_again(&self, order: &order_index::OrderIndex) -> Result<(), ServerError> {
        // an index that mirrors its archives has nothing to make
        let pending = order.pending();
        let fresh = order.opened_fresh();
        if pending.is_empty() && !fresh {
            return Ok(());
        }
        let Some(encoder) = self.map.order_encoder() else {
            return Ok(());
        };
        // every tablet when it was opened with no manifest, else the ones marked
        #[allow(clippy::cast_possible_truncation)]
        let tablets: Vec<u16> = if fresh {
            (0..crate::server::ring::TABLET_COUNT).map(|tablet| tablet as u16).collect()
        } else {
            pending.clone()
        };
        let started = std::time::Instant::now();
        let (mut put, mut removed, mut skipped) = (0u64, 0u64, 0u64);
        for batch in tablets.chunks(ORDER_REBUILD_TABLETS) {
            // the batch's live archived partitions, each made into its entry
            let cut = self.archived_cut(batch, &HashSet::new()).await?;
            if cut.is_empty() && fresh && !batch.iter().any(|tablet| pending.contains(tablet)) {
                // a fresh index holds nothing of a tablet its archives hold nothing of
                continue;
            }
            let (expected, left_out) = cut.order_entries(encoder).await?;
            skipped += left_out;
            let (batch_put, batch_removed) = order.reconcile(batch, expected).await?;
            put += batch_put;
            removed += batch_removed;
        }
        // and the marks cleared once every tablet's entries are committed
        order.clear_pending(&pending).await?;
        event!(
            Level::INFO,
            msg = "made an order index's entries again from its archives",
            table = self.table,
            fresh,
            tablets = tablets.len(),
            put,
            removed,
            skipped,
            ms = started.elapsed().as_millis() as u64
        );
        Ok(())
    }

    /// Load every partition our intents need, skipping any we already hold
    ///
    /// # Arguments
    ///
    /// * `to_load` - The partition keys to load
    /// * `partitions` - The map of partitions to load into
    /// * `memory_usage` - The memory usage for this shard
    #[instrument(name = "FileSystem::load_scanned", skip_all, err(Debug))]
    async fn load_scanned<P: IntentReadSupport<R> + PartitionSupport, R: PartitionKeySupport>(
        &self,
        to_load: HashSet<u64>,
        partitions: &mut ResidentPartitions<MaybeLoaded<P>>,
        memory_usage: &mut Arc<RefCell<usize>>,
    ) -> Result<(), ServerError>
    where
        for<'a> <P as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // load each partition our intents named
        for partition_key in to_load {
            // never load over a partition we already hold, since ours is the newer copy
            if partitions.contains_key(&partition_key) {
                continue;
            }
            // get this partitions data
            if let Some(partition_read) = self.load_partition_direct(partition_key).await? {
                // a folded chain was deserialized to be folded, so it is held loaded, at
                // generation zero since every row of it is on disk already
                // ([F61](../../../../docs/src/features/fragmented-partitions.md))
                let partition_read = match partition_read {
                    PartitionBytes::Record(read) => read,
                    PartitionBytes::Folded(folded) => {
                        let partition = P::decode(&folded)?;
                        *memory_usage.borrow_mut() += partition.size();
                        partitions.insert(
                            partition_key,
                            MaybeLoaded::Loaded {
                                partition: Box::new(partition),
                                generation: 0,
                            },
                        );
                        continue;
                    }
                };
                // validate this archive once, here, instead of on every query that reads it
                let archive = ValidatedArchive::new(partition_read)?;
                // update the memory usage for this partition, only once it is known to be good
                *memory_usage.borrow_mut() += archive.len();
                // wrap this partition as being accessible, held as its kind holds one record (F133)
                let wrapped = MaybeLoaded::Accessible(P::resident(archive));
                // load this partition
                partitions.insert(partition_key, wrapped);
            }
        }
        Ok(())
    }
}

#[cfg_attr(feature = "hotpath", hotpath::measure_all)]
impl<D: ShoalDatabase> StorageSupport for FileSystem<D> {
    /// The settings for this storage engine
    type Settings = FileSystemTableConf;

    /// The archive map this storage engine uses
    type ArchiveMap = ArchiveMap;

    /// The database type this storage engine is associated with
    type Database = D;

    /// Create a new instance of this storage engine
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The id of the shard that owns this table
    /// * `conf` - The Shoal config
    /// * `medium_priority` - The medium priority task queue
    /// * `merge_priority` - The queue this table's merges run in
    #[allow(async_fn_in_trait)]
    async fn new<
        P: IntentReadSupport<R> + 'static,
        R: PartitionKeySupport + 'static,
        N: TableNameSupport,
    >(
        shard_name: &str,
        table_name: N,
        shard_table_name: D::TableNames,
        shard_archive_map: &FullArchiveMap<N>,
        conf: &Conf,
        medium_priority: TaskQueueHandle,
        merge_priority: TaskQueueHandle,
        shard_local_tx: &AsyncSender<ServerMsg<D>>,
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
        >,
    {
        // get this tables config
        let table_conf = Self::get_settings::<R>(conf)?;
        // setup our paths
        table_conf.setup_paths(R::name()).await?;
        // build the path to this shards intent log
        let mut intent_path = table_conf.get_intent_path(R::name());
        // add our shard name
        intent_path.push(format!("{shard_name}-active"));
        // build the writer for this shards intent log, unless the shard's WAL is the log
        let mut sink = if conf.cluster.is_some() {
            LogSink::Shared { generation: 1 }
        } else {
            LogSink::Intent(
                StreamWriter::builder(&intent_path, shard_local_tx.clone())
                    .buffer_size(table_conf.latency_sensitive.buffer_size)
                    .max_buffer_size(table_conf.latency_sensitive.max_buffer_size)
                    .write_behind(table_conf.latency_sensitive.write_behind)
                    .durability(table_conf.latency_sensitive.durability)
                    .build()
                    .await?,
            )
        };
        // build the channel to our compactor
        let (intent_tx, intent_rx) = kanal::unbounded_async();
        // get this shards shared archive map
        let map = Arc::new(ArchiveMap::new(shard_name, R::name(), &table_conf).await?);
        // the intent log's writes and syncs counted as Standard I/O on its device, at the pace the map has
        // for it once the shard paces its tables (F175)
        if let LogSink::Intent(writer) = &mut sink {
            writer.count_on(map.clone());
        }
        // a chained partition is folded with this table's partition type wherever it is read
        map.set_folder(compactor::fold_chain::<P, R>);
        // and a get's pieces checked as it, in the loader's task, a step between each (O165)
        map.set_checker(CheckedRecord::check::<P>);
        // and a get's merge's pieces deserialized as it there too, a step each, joined as they come (O201)
        map.set_decoder(decode_piece::<P, R>);
        // and a get's chain of pieces' fragments folded over them there too, a step each (O228)
        map.set_fragment_folder(fold_fragment::<P, R>);
        // wrap a clone of our archive map in the filesystem kind
        let wrapped = ArchiveMapKinds::FileSystem(map.clone());
        // add our wrapped map to our shards full map
        shard_archive_map.insert(table_name, wrapped);
        // build our file system storage module
        let mut fs = FileSystem {
            shard_name: shard_name.to_owned(),
            table: R::name(),
            intent_path,
            sink,
            // generations start at 1 so 0 can mean "nothing has been compacted yet"
            generation: 1,
            medium_priority,
            merge_priority,
            table_conf,
            intent_tx,
            tasks: FuturesUnordered::default(),
            map,
            failed: false,
        };
        // spawn our intent compactor
        fs.spawn_intent_compactor::<P, R>(shard_table_name, intent_rx, shard_local_tx)
            .await?;
        Ok(fs)
    }

    /// Get a tables config or use default settings
    ///
    /// # Arguments
    ///
    /// * `conf` - The shoal config to get settings from
    fn get_settings<R: PartitionKeySupport>(conf: &Conf) -> Result<Self::Settings, ServerError> {
        // the one place a table's settings are resolved
        Ok(conf.storage.settings_of(R::name()).clone())
    }

    /// Fold every intent log a shard left for a table into its archives, with no table resident
    ///
    /// The inactive logs in generation order and then the active one, each compacted by a
    /// compactor built for the purpose over the shard's map and shut down after
    /// ([F47](../../../docs/src/features/local-rehome.md)). A shard with no logs folds nothing
    /// and touches nothing.
    ///
    /// The fold is boxed. A compactor's work is otherwise always a task of its own, laid out apart
    /// from whatever spawned it, and this is the one place a caller awaits it inline: a rehome's
    /// future, and the schema's generated `fold_intents` above it, would carry every job's chain
    /// down to glommio's flush, which with `hotpath` on went past the compiler's query depth
    /// ([Resolved #229](../../../../docs/src/appendix/resolved/hotpath-build.md)).
    ///
    /// # Arguments
    ///
    /// * `shard_name` - The name of the shard whose logs are folded
    /// * `shard_table_name` - The table, as the shard's messages name it
    /// * `conf` - The Shoal config
    #[instrument(
        name = "FileSystem::fold_intents",
        skip(shard_table_name, conf),
        err(Debug)
    )]
    async fn fold_intents<P: IntentReadSupport<R> + 'static, R: PartitionKeySupport + 'static>(
        shard_name: &str,
        shard_table_name: D::TableNames,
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
        >,
    {
        // this table's settings, and so where its logs and archives are
        let table_conf = Self::get_settings::<R>(conf)?;
        table_conf.setup_paths(R::name()).await?;
        let intent_dir = table_conf.get_intent_path(R::name());
        // every log the shard left, oldest first, the active one last
        let mut logs: Vec<PathBuf> = find_inactive_intent_logs(&intent_dir, shard_name)
            .into_iter()
            .map(|(_, path)| path)
            .collect();
        let active = intent_dir.join(format!("{shard_name}-active"));
        if active.exists() {
            logs.push(active);
        }
        // nothing to fold leaves the map untouched
        if logs.is_empty() {
            return Ok(0);
        }
        // the shard's map for this table, and a compactor over it whose marks nothing reads
        let map = Arc::new(ArchiveMap::new(shard_name, R::name(), &table_conf).await?);
        // a chained partition is folded with this table's partition type wherever it is read
        map.set_folder(compactor::fold_chain::<P, R>);
        let (mark_tx, _mark_rx) = kanal::unbounded_async::<ServerMsg<D>>();
        let (_jobs_tx, jobs_rx) = kanal::unbounded_async::<CompactionJob>();
        let compactor = FileSystemCompactor::<P, R, D>::with_capacity(
            shard_table_name,
            &table_conf,
            jobs_rx,
            &mark_tx,
            &map,
            1000,
        )
        .await?;
        // fold every log and leave the archives and the map consistent, the fold laid out apart
        // from this future as a compactor's spawned task is
        let folded = Box::pin(compactor.fold(logs)).await?;
        map.close_all().await?;
        Ok(folded)
    }

    /// Write every archived partition some shards hold of a table as one snapshot file
    ///
    /// Every shard's map is opened as it is on disk, every live entry of every map is read
    /// back verified against its checksum, and the records are written in key order under a
    /// header at the file format the provenance names, exactly as a compactor cuts a group's
    /// snapshot ([F49](../../../../docs/src/features/backup-and-recovery.md)). No trailer
    /// entries: a standalone node remembers no replicated requests. A partition in pieces with
    /// nothing over it is written as its records, its base and each piece in sort order, at a format
    /// that carries them, and folded into one before it (O166).
    ///
    /// # Arguments
    ///
    /// * `shard_names` - The shards whose archives are exported
    /// * `conf` - The Shoal config
    /// * `path` - The file to write
    /// * `provenance` - Where the export is made and which file format it is written in
    /// * `group` - The group the file is written under, which a restore ignores
    /// * `table_fingerprint` - The table's own fingerprint, for the header and the manifest
    #[instrument(name = "FileSystem::export_archives", skip_all, err(Debug))]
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
        >,
    {
        use crate::server::replication::snapshot::{self, SnapshotManifest, SnapshotWriter};
        use openraft::vote::RaftLeaderId as _;
        // this table's settings, and so where its archives and maps are
        let table_conf = Self::get_settings::<R>(conf)?;
        table_conf.setup_paths(R::name()).await?;
        // whether the file carries a partition in pieces as its records (O166)
        let carries_pieces = provenance.file_version >= snapshot::SNAPSHOT_VERSION_4;
        // the records a partition's chain is written as: its base and pieces where the file carries
        // them and nothing is written over them, or the one its fold makes
        let records_of = |chain: &ChainEntry| -> u64 {
            if carries_pieces && chain.fragments.is_empty() {
                1 + chain.pieces.len() as u64
            } else {
                1
            }
        };
        // every shard's map, and how many records its live partitions are written as, from a scan
        // of its index, since a partition in pieces is several
        let mut maps = Vec::with_capacity(shard_names.len());
        let mut count = 0u64;
        let mut partitions = 0u64;
        for shard_name in shard_names {
            let map = ArchiveMap::new(shard_name, R::name(), &table_conf).await?;
            // a chained partition is exported whole, folded
            map.set_folder(compactor::fold_chain::<P, R>);
            let mut scan = map.scan_all();
            while let Some((_, chain)) = scan.next().await? {
                count += records_of(&chain);
                partitions += 1;
            }
            drop(scan);
            maps.push(map);
        }
        // the header promises the count, so it is known before a record is written
        let table = crate::shared::identity::TableId::of(R::name());
        let header = provenance.header(table, group, 0, count, table_fingerprint);
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let mut writer = SnapshotWriter::create(path, header).await?;
        // every shard's live partitions merged in key order, each map scanned from its index
        let mut scans: Vec<index::Scan> = maps.iter().map(ArchiveMap::scan_all).collect();
        let mut heads: Vec<Option<(u64, ChainEntry)>> = Vec::with_capacity(scans.len());
        for scan in &mut scans {
            heads.push(scan.next().await?);
        }
        let mut written = 0u64;
        loop {
            // the shard whose next partition has the smallest key
            let next = heads
                .iter()
                .enumerate()
                .filter_map(|(at, head)| head.as_ref().map(|(key, _)| (*key, at)))
                .min();
            let Some((key, at)) = next else {
                break;
            };
            // read this partition's archived bytes, verified, and write them: its records as they
            // lie where the file carries them, or its chain folded into one
            if let Some((_, chain)) = heads[at].take() {
                if records_of(&chain) > 1 {
                    for entry in chain.base_records() {
                        let read = maps[at].read_record(entry).await?;
                        writer.record(key, &read).await?;
                        written += 1;
                    }
                } else {
                    let read = maps[at].read_chain(&chain).await?;
                    writer.record(key, &read).await?;
                    written += 1;
                }
            }
            heads[at] = scans[at].next().await?;
        }
        drop(scans);
        // the header's count and the records have to agree, or the file is refused on restore
        if written != count {
            return Err(ServerError::GlommioGeneric(format!(
                "an export of {} counted {count} records of {partitions} partitions and wrote {written}",
                R::name()
            )));
        }
        let (total, checksum) = writer.finish(&snapshot::SnapshotTrailer::default()).await?;
        if let Some(dir) = path.parent() {
            snapshot::sync_dir(dir).await?;
        }
        for map in maps {
            map.close_all().await?;
        }
        // every tablet: the file is the whole table
        //
        // truncation cannot happen: a tablet id is twelve bits
        #[allow(clippy::cast_possible_truncation)]
        let tablets: Vec<u16> = (0..crate::server::ring::TABLET_COUNT)
            .map(|tablet| tablet as u16)
            .collect();
        let manifest = SnapshotManifest {
            group,
            table,
            table_fingerprint,
            // index zero under the origin's first slot: an export is before any log
            boundary: openraft::LogId::new(
                crate::server::wal::LeaderId::new(
                    0,
                    crate::shared::identity::ShardAddr::new(provenance.origin, 0),
                ),
                0,
            ),
            membership: openraft::StoredMembership::default(),
            tablets,
            records: count,
            total,
            checksum,
            retries: 0,
            expired_before: 0,
            cluster: crate::shared::identity::ClusterId::default(),
            origin: crate::shared::identity::NodeId::default(),
            created_ms: 0,
        };
        event!(Level::INFO, msg = "exported a table's archives", table = %R::name(), shards = shard_names.len(), records = manifest.records, bytes = total);
        Ok(provenance.stamp(manifest, &header))
    }

    /// Commit an operation to this storages intent log
    ///
    /// # Arguments
    ///
    /// * `data` - The data to commit
    #[allow(async_fn_in_trait)]
    async fn commit<I: RkyvSupport>(&mut self, data: &I) -> Result<u64, ServerError> {
        // a cluster node's table never commits: its writes are replicated commands the shard
        // applies, and a commit here is a write that skipped the group
        let LogSink::Intent(writer) = &mut self.sink else {
            return Err(ServerError::GlommioGeneric(
                "a table on a cluster node committed to an intent log it does not have; every write goes through its tablet group".to_string(),
            ));
        };
        // a log that failed takes nothing more, and is refused before a byte is staged
        if self.failed || writer.failed() {
            return Err(ServerError::LogFailed {
                path: self.intent_path.clone(),
            });
        }
        // serialize our data, before anything is staged, so a failure here stages nothing
        let archived = RkyvSupport::serialize(data)?;
        // get the size of the data to write
        let size = archived.len();
        // compute a checksum over our serialized data
        let mut hasher = GxHasher::default();
        hasher.write(archived.as_slice());
        let checksum = hasher.finish();
        // get our archived data as a slice
        let archived_slice = archived.as_slice();
        // get the total size of data were about to write
        // 16 bytes for size + checksum and then the size of our data
        let total_size = 16 + archived_slice.len();
        // get a buffer to write this commit data too, at a record boundary so the payload is
        // read back where rkyv can validate it in place (item 228)
        let mut buff = writer.prep_record(total_size).await;
        // write our size
        buff.write_all(&size.to_le_bytes())?;
        // write our checksum
        buff.write_all(&checksum.to_le_bytes())?;
        // write our data
        buff.write_all(archived.as_slice())?;
        // tell our writer that we have consumed some data
        writer.consume(total_size).await;
        // return the offset one past this record, which is the position it will be
        // durable at once our writers watermark reaches it
        Ok(writer.get_unflushed_pos())
    }

    /// Fill in the durability stages for responses that have just been released
    ///
    /// # Arguments
    ///
    /// * `stamps` - The stamps to fill in, each already carrying its commit offset
    #[cfg(feature = "stage-profile")]
    fn fill_durability(&self, stamps: &mut StageStamps) {
        // the writer owns the timeline these stages are looked up in; a shared WAL has none here
        if let LogSink::Intent(writer) = &self.sink {
            writer.fill_durability(stamps);
        }
    }

    /// Get how this storage engine makes a committed intent durable
    fn durability(&self) -> StageDurability {
        // a replicated write is acknowledged on a quorum's fdatasync, whatever this table's
        // own log would have been configured with
        if matches!(self.sink, LogSink::Shared { .. }) {
            return StageDurability::Fsync;
        }
        // report what this tables intent log was actually configured with, since a report
        // that assumed the default would invent an fdatasync stage for a table that has none
        match self.table_conf.latency_sensitive.durability {
            Durability::Fsync => StageDurability::Fsync,
            Durability::Async => StageDurability::Async,
        }
    }

    /// Check if this intent log has grown past the size it rotates at
    ///
    /// Rotation is driven by bytes *accepted* rather than bytes durable, so this only
    /// reads the writers own position counters — no borrow of the shared flush state
    /// and no await. That is what makes it cheap enough for the shard to ask on every
    /// message before deciding whether to sweep its tables.
    fn compaction_due(&self) -> bool {
        // a shared WAL rotates on the shard's say, never on this table's
        let LogSink::Intent(writer) = &self.sink else {
            return false;
        };
        // a failed log is never rotated, so it is never due
        if self.failed {
            return false;
        }
        // get the latency sensistive max intent log size
        let max_size = self.table_conf.latency_sensitive.intent_log_size;
        // our log is due to rotate once it has accepted more than that
        writer.get_unflushed_pos() > max_size
    }

    /// Make the next write or fdatasync of this table's intent log fail as a device error would
    ///
    /// # Arguments
    ///
    /// * `fault` - Which IO fails
    fn inject_log_fault(&mut self, fault: LogFault) {
        // a shared WAL is the shard's, and has no writer here to fail
        if let LogSink::Intent(writer) = &mut self.sink {
            writer.inject(fault);
        }
    }

    /// Set our intent log to be compact if its needed
    ///
    /// Returns how far this tables intent log has been made durable
    ///
    /// # Arguments
    ///
    /// * `force` - Whether to force a compaction of the intent logs
    #[allow(async_fn_in_trait)]
    async fn compact_if_needed<R: PartitionKeySupport>(
        &mut self,
        force: bool,
    ) -> Result<FlushProgress, ServerError> {
        // a shared WAL has no positions of its own to report: nothing is ever parked on it
        // here, and the generation is what the shard last said
        let writer = match &mut self.sink {
            LogSink::Intent(writer) => writer,
            LogSink::Shared { generation } => {
                return Ok(FlushProgress {
                    durable_pos: 0,
                    generation: *generation,
                    rotated: false,
                    failed: false,
                });
            }
        };
        // a log that failed stays where it stopped, and is never rotated again
        if self.failed {
            return Ok(FlushProgress {
                durable_pos: writer.get_flushed_pos(),
                generation: self.generation,
                rotated: false,
                failed: true,
            });
        }
        // surface any error our background write tasks hit, which fails this log for good
        if let Err(error) = writer.check_error() {
            // the watermark stopped below the write that failed, and will never move again
            let durable_pos = writer.get_flushed_pos();
            self.fail(&error);
            return Ok(FlushProgress {
                durable_pos,
                generation: self.generation,
                rotated: false,
                failed: true,
            });
        }
        // check if this intent log is too big or if compaction is being forced
        let due = writer.get_unflushed_pos() > self.table_conf.latency_sensitive.intent_log_size;
        if force || due {
            // get our base intent path
            let mut new_path = self.table_conf.get_intent_path(R::name());
            // build the file name to rename our current intent log too
            let name = format!("{}-inactive-{}", self.shard_name, self.generation);
            // build the path to this shards new intent log
            new_path.push(name);
            // refresh this writer to a write to a new file
            //
            // a rotation that fails is a log that failed: nothing of it was made durable past
            // the watermark, and a rename that landed leaves the old log to be replayed from
            // its inactive name at the next start, since no compaction was asked for it
            let flushed_pos = match writer.refresh(&new_path).await {
                Ok(flushed_pos) => flushed_pos,
                Err(error) => {
                    let durable_pos = writer.get_flushed_pos();
                    self.fail(&error);
                    return Ok(FlushProgress {
                        durable_pos,
                        generation: self.generation,
                        rotated: false,
                        failed: true,
                    });
                }
            };
            // create an intent log compaction job
            self.intent_tx
                .send(CompactionJob::IntentLog {
                    path: new_path,
                    generation: self.generation,
                })
                .await?;
            // increment our writer generation
            self.generation += 1;
            // create an archive compaction job
            self.intent_tx.send(CompactionJob::Archives).await?;
            Ok(FlushProgress {
                durable_pos: flushed_pos,
                generation: self.generation,
                rotated: true,
                failed: false,
            })
        } else {
            // get the current position of durable data
            let flushed_pos = writer.get_flushed_pos();
            Ok(FlushProgress {
                durable_pos: flushed_pos,
                generation: self.generation,
                rotated: false,
                failed: false,
            })
        }
    }

    /// Flush all currently pending writes to storage
    #[allow(async_fn_in_trait)]
    async fn flush(&mut self) -> Result<(), ServerError> {
        // a shared WAL is the shard's to flush
        let LogSink::Intent(writer) = &mut self.sink else {
            return Ok(());
        };
        // a failed log is written to no more, and the sweep is what reports it and answers
        // the writes waiting on it
        //
        // the error is left for `compact_if_needed` to take, and the task that recorded it has
        // already woken the shard to sweep
        if self.failed || writer.failed() {
            return Ok(());
        }
        // sync our intent log to disk
        writer.sync().await?;
        Ok(())
    }

    /// Read an intent log from storage
    ///
    /// Replays any inactive intent logs (from prior compaction cycles that
    /// did not complete) in generation order, then replays the active log.
    ///
    /// An inactive log is a rotation whose compaction never ran, so its rows are in no archive: it is
    /// replayed at its own generation and handed to the compactor as that generation's job, which
    /// removes it once its rows are archived, and the active log takes the generation after the last
    /// of them. Removing it here instead lost every row it held at the next start
    /// ([Resolved #435](../../../../docs/src/appendix/resolved/replayed-intent-logs-compacted.md)).
    ///
    /// # Arguments
    ///
    /// * `conf` - A Shoal config
    /// * `generation` - The generation to replay the active log as when no inactive log is left
    /// * `partitions` - The map of partitions to load intents into
    /// * `memory_usage` - The memory usage for this shard
    #[allow(async_fn_in_trait)]
    #[instrument(
        name = "FileSystem::read_intents",
        skip(self, conf, partitions, memory_usage)
    )]
    async fn read_intents<P: IntentReadSupport<R> + PartitionSupport, R: PartitionKeySupport>(
        &mut self,
        conf: &Conf,
        generation: u64,
        partitions: &mut ResidentPartitions<MaybeLoaded<P>>,
        memory_usage: &mut Arc<RefCell<usize>>,
    ) -> Result<RecoveryStats, ServerError>
    where
        for<'a> <P as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // start with nothing discarded
        let mut stats = RecoveryStats::default();
        // a cluster node's table has no log of its own to replay: its history is the shard's
        // WAL, which the tablet groups re-apply from the checkpoint once they start
        if matches!(self.sink, LogSink::Shared { .. }) {
            return Ok(stats);
        }
        // get this tables settings
        let table_conf = Self::get_settings::<R>(conf)?;
        // get our intent log directory for this table
        let intent_dir = table_conf.get_intent_path(R::name());
        // find any inactive intent logs left by interrupted compactions
        let inactive_logs = find_inactive_intent_logs(&intent_dir, &self.shard_name);
        // our active log is always replayed last, at the generation after every inactive one, so a
        // rotation never takes a name a log still waiting for its compaction holds
        let active_path = intent_dir.join(format!("{}-active", self.shard_name));
        let active_generation = inactive_logs
            .last()
            .map_or(generation, |(last, _)| last.saturating_add(1).max(generation));
        // build the full ordered list of logs to recover, each with the generation it was written in
        let mut paths: Vec<(&PathBuf, u64)> =
            inactive_logs.iter().map(|(gen, path)| (path, *gen)).collect();
        paths.push((&active_path, active_generation));
        // read every log up front, since replaying one and then loading a partition
        // for the next would drop that log straight over what we just replayed
        let mut to_load = HashSet::with_capacity(1000);
        let mut logs = Vec::with_capacity(paths.len());
        for (path, log_generation) in paths {
            // log that we are recovering an intent log
            event!(Level::INFO, msg = "Recovering", path = path.to_str());
            // read this logs entries and note what they need loaded
            let reads = self
                .read_intent_log::<P, R>(path, &mut to_load, &mut stats)
                .await?;
            logs.push((reads, log_generation));
        }
        // load every partition our intents named exactly once, before any replay
        self.load_scanned::<P, R>(to_load, partitions, memory_usage)
            .await?;
        // now replay every log in generation order over those partitions, each partition stamped
        // with the generation of the log its last intent came from, so only that log's compaction
        // marks it evictable; a declared table's index is kept as an apply keeps it (F164)
        let order = self.map.order();
        for (reads, log_generation) in logs {
            for read in reads {
                // apply this intent, skipping it if it was never fully committed
                if let Err(err) = <P as IntentReadSupport<R>>::replay(
                    &read,
                    log_generation,
                    partitions,
                    memory_usage,
                    &mut stats,
                    order.as_deref(),
                ) {
                    tracing::warn!("Skipping intent entry that was not fully committed: {err:#?}");
                    // count this entry as one we could not replay at all
                    stats.unreplayable_entries += 1;
                    continue;
                }
            }
        }
        // every inactive log is compacted by a job of its own generation, in order, ahead of the active
        // log's, which the start's rotation hands on next: its rows are in no archive, so it is the
        // compactor that removes it once they are, and a crash before then replays it again
        for (gen, inactive_path) in &inactive_logs {
            self.intent_tx
                .send(CompactionJob::IntentLog {
                    path: inactive_path.clone(),
                    generation: *gen,
                })
                .await?;
            // log that an intent log was replayed and handed on to be compacted
            event!(Level::INFO, msg = "Replayed and handed to compaction", gen);
        }
        // and the active log rotates as the generation after them
        self.generation = active_generation;
        Ok(stats)
    }

    /// Get the type of loader this storage kind requires
    fn loader_kind() -> Loaders {
        // return the filesystem loader
        Loaders::FileSystem
    }

    /// Spawn a loader for this storage type if not yet spawned
    async fn spawn_loader(
        &self,
        table_map: &FullArchiveMap<D::TableNames>,
        loader_rx: &AsyncReceiver<LoaderMsg<D::TableNames>>,
        shard_local_tx: &AsyncSender<ServerMsg<D>>,
    ) -> Result<(), ServerError> {
        // filter down to just our filesystem archive maps
        let filtered = FilteredFullArchiveMap::<D::TableNames, ArchiveMap>::from(table_map);
        // build a new filesystem loader
        let loader =
            FsLoader::new(&self.medium_priority, filtered, &loader_rx, shard_local_tx).await;
        // spawn our loader onto Critical's task queue, where the shard named one: it only takes each request in turn
        // and spawns its read into its level's queue, so a Critical read is never asked behind a burst of Standard
        // ones waiting for the medium queue's turn (F174)
        let queue = crate::server::level_queues::queue_for(LatencyLevel::Critical, self.medium_priority);
        let task = glommio::spawn_local_into(async move { loader.start().await }, queue).unwrap();
        // add this task to our task queue
        self.tasks.push(task);
        Ok(())
    }

    /// Load a partition from disk if it exists
    ///
    /// Returns true if a partition exists and will be loaded from disk and
    /// false if it does not and wont.
    async fn load_partition<N: TableNameSupport>(
        &self,
        table_name: N,
        partition_id: u64,
        span: &Span,
        merge: bool,
        level: LoadLevel,
        loader_tx: &AsyncSender<LoaderMsg<N>>,
    ) -> Result<bool, ServerError> {
        // ask the archive map what it can say without a read: a partition it rules out hasn't been
        // made yet, and one it names or cannot rule out is asked of the loader, which reads the
        // index page it needs off the shard's loop and answers a partition it finds there is none
        // of as absent ([F76](../../../../docs/src/features/paged-archive-map.md)). We don't use
        // the entry yet to avoid ToCToU issues.
        match self.map.probe(partition_id) {
            Probe::Found(_) | Probe::Unknown => {
                // send our partition load request
                loader_tx
                    .send(LoaderMsg::Request {
                        table_name,
                        partition_id,
                        // the read this asks for belongs in the trace of the query asking
                        span: span.clone(),
                        // a merge's pieces are decoded by the loader, a step each (O201)
                        merge,
                        // and the read runs in its level's queue, its answer at the level of what waits on it (F174,
                        // Resolved #513 and #514)
                        level,
                    })
                    .await?;
                // return true to let our caller know we are loading this
                // partition from disk
                Ok(true)
            }
            Probe::Absent => Ok(false),
        }
    }

    /// Have the loader decode a partition its table holds in place in pieces, a step each, for a write
    /// ([O227](../../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
    ///
    /// Always says it will: the loader decodes them through the decode the table gave the map, or hands them back
    /// as they came where it gave none, and the table deserializes them itself.
    ///
    /// # Arguments
    ///
    /// * `table_name` - The table the partition belongs to
    /// * `partition_id` - The partition
    /// * `span` - The span of the write asking for the decode
    /// * `pieces` - Every piece the table holds, as its validation found it
    /// * `level` - The level the decoded copy waits at, raised by whatever parks on it (Resolved #513 and #514)
    /// * `loader_tx` - The channel to send the request on
    async fn decode_resident<N: TableNameSupport>(
        &self,
        table_name: N,
        partition_id: u64,
        span: &Span,
        pieces: Vec<crate::tables::partitions::CheckedRecord>,
        level: LoadLevel,
        loader_tx: &AsyncSender<LoaderMsg<N>>,
    ) -> Result<bool, ServerError> {
        // the pieces go to the loader by handle, nothing read
        loader_tx
            .send(LoaderMsg::Decode {
                table_name,
                partition_id,
                // the decode belongs in the trace of the write asking for it
                span: span.clone(),
                pieces,
                // and its copy waits at the level of what waits on it
                level,
            })
            .await?;
        Ok(true)
    }

    /// Load a partition from disk if it exists directly
    ///
    /// This doesn't use the loader channel and instead returns the Partition data.
    async fn load_partition_direct(
        &self,
        partition_id: u64,
    ) -> Result<Option<crate::server::tables::PartitionBytes>, ServerError> {
        // read this partition from disk if our archive map names it, verified against its
        // checksums, its chain folded, and followed to where a pass moved it under the read
        self.map.read_current(partition_id).await
    }

    /// Whether the archive map may hold a partition, from its delta, its cached pages and its runs'
    /// filters alone, reading nothing
    ///
    /// Only a probe that rules the partition out says no, which the delta's removal or every run's
    /// filter does; a run that may hold it and whose page is not cached says yes
    /// ([item 241](../../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)).
    ///
    /// # Arguments
    ///
    /// * `partition_id` - The partition
    fn may_hold_archived(&self, partition_id: u64) -> bool {
        // the probe a load asks before it reads, which never rules out a key a run holds
        !matches!(self.map.probe(partition_id), Probe::Absent)
    }

    /// Every partition key the archive map holds a copy of, scanned from its index
    async fn archived_keys(&self) -> Result<Vec<u64>, ServerError> {
        let mut keys = Vec::new();
        let mut scan = self.map.scan_all();
        while let Some((key, _)) = scan.next().await? {
            keys.push(key);
        }
        Ok(keys)
    }

    /// Where every archived partition of some tablets lives, with a handle per archive, as
    /// [`cut_archived`] takes it of this table's map
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    /// * `resident` - The keys the table already hashed from memory
    async fn archived_cut(
        &self,
        tablets: &[u16],
        resident: &HashSet<u64>,
    ) -> Result<ArchivedCut, ServerError> {
        // the cut of this table's map, taken again a few times if a pass removed an archive under it
        cut_archived(&self.map, tablets, resident).await
    }
    /// The map's index over a key range as it stands now, and the map to read it through
    ///
    /// # Arguments
    ///
    /// * `start` - The first key of the range
    /// * `end` - The last key of the range
    /// * `read_on` - How far its view may read the map ahead of its range
    fn archived_walk(
        &self,
        start: u64,
        end: u64,
        read_on: &crate::server::tables::walk::ReadOn,
    ) -> crate::server::tables::walk::ArchivedWalk {
        // the view is taken before this returns, so it is the map as the page found it; its cursors
        // read the map's runs up to sixteen pages ahead of its range, a shard's map holding only its
        // own partitions so the next tablet's entries are the run's next pages
        // ([item 392](../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md)):
        // a driver's past its tablet, since it goes on through its tablets in key order, and a scan's
        // only through the tablets its own page reads, an `Arc`'s count moved and nothing allocated
        // ([O181](../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
        // the bound its merges cut records by, past which a record is a lone row its fold never
        // copies (item 377)
        crate::server::tables::walk::ArchivedWalk::new(
            self.map.clone(),
            self.map.scan_walk(start, end, read_on.to, read_on.then.clone()),
        )
        .record_bound(self.table_conf.throughput_sensitive.record_bound())
    }

    /// The map's index at a walk's named keys as it stands now, handed out in the walk's order, and the map
    /// to read it through
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    ///
    /// # Arguments
    ///
    /// * `named` - The keys the page walks
    fn archived_walk_points(
        &self,
        named: Arc<crate::server::tables::walk::NamedKeys>,
    ) -> crate::server::tables::walk::ArchivedWalk {
        // the view is taken before this returns, of exactly the walk's keys, each map page its cursors
        // read kept in the scans' cache with nothing read ahead past it, since the keys lie scattered
        // over their tablet's
        let scan = self.map.scan_walk_points(named.sorted().clone());
        crate::server::tables::walk::ArchivedWalk::new(self.map.clone(), scan)
            .in_order(named)
            .record_bound(self.table_conf.throughput_sensitive.record_bound())
    }

    /// Whether the map counts any partition on a tablet, a chain of dead records included
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn archive_holds_tablet(&self, tablet: u16) -> bool {
        self.map.holds_any(&[tablet])
    }

    /// How many partitions the map counts on a tablet, chains of dead records included (O174)
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn archive_tablet_partitions(&self, tablet: u16) -> u64 {
        self.map.tablet_partitions(tablet)
    }

    /// Open this table's order index on this shard in its map directory, and give it to the map,
    /// where its compactor and every reader of the map find it (F164)
    ///
    /// # Arguments
    ///
    /// * `memory_usage` - The shard's memory usage, which the index's delta is charged to
    async fn open_order_index(&mut self, memory_usage: &Arc<RefCell<usize>>) -> Result<(), ServerError> {
        // opened once, beside the map's own files and named for this shard
        if self.map.order().is_some() {
            return Ok(());
        }
        let dir = self.table_conf.get_archive_map_path(self.table);
        let order = match order_index::OrderIndex::open(&dir, &self.shard_name).await {
            Ok(order) => order,
            // an index whose files do not check is made again from the archives, which it only mirrors (F165)
            Err(ServerError::Shoal(ShoalError::MapCorruption { .. })) => {
                event!(Level::WARN, msg = "an order index that cannot be read is made again from its archives", table = self.table, shard = %self.shard_name);
                for file in order_index::OrderIndex::files(&dir, &self.shard_name) {
                    order_index::OrderIndex::remove_file(&file).await?;
                }
                order_index::OrderIndex::open(&dir, &self.shard_name).await?
            }
            Err(error) => return Err(error),
        };
        order.charge_to(memory_usage.clone());
        // its map, whose device's pace its ordered pages' reads of it take (F166)
        order.set_map(Arc::downgrade(&self.map));
        let order = std::rc::Rc::new(order);
        self.map.set_order(order.clone());
        // its tablets a change of their archives left marked, or all of them where it was opened with
        // no manifest beside archives, made again before anything replays (F165)
        self.make_order_again(&order).await
    }

    /// This table's order index on this shard, none when it keeps none (F164)
    fn order_index(&self) -> Option<std::rc::Rc<order_index::OrderIndex>> {
        self.map.order()
    }

    /// Give the map how a record of the table is made into its entry (F165)
    ///
    /// # Arguments
    ///
    /// * `encoder` - The table's encoder
    fn set_order_encoder(&self, encoder: map::OrderEncodeFn) {
        self.map.set_order_encoder(encoder);
    }

    /// Note the WAL generation a replicated command is applied in
    fn observe_generation(&mut self, observed: u64) {
        if let LogSink::Shared { generation } = &mut self.sink {
            *generation = observed;
        }
    }

    /// The channel this engine's compactor takes jobs on
    fn compaction_sink(&self) -> Option<AsyncSender<CompactionJob>> {
        Some(self.intent_tx.clone())
    }

    /// Shutdown this storage engine
    #[allow(async_fn_in_trait)]
    async fn shutdown(mut self) -> Result<(), ServerError> {
        // durably flush any remaining intent log writes to disk
        //
        // this has to be the blocking sync, not `flush`, since `flush` only hands
        // another buffer to the kernel and returns without waiting; a shared WAL is the
        // shard's to close
        //
        // a failed log was reported when it failed and can be made no more durable than it is,
        // so it is left as it stopped for the next start to replay
        // ([Resolved #122](../../../../docs/src/appendix/resolved/intent-log-failure.md))
        let failed = self.log_failed();
        if let LogSink::Intent(writer) = &mut self.sink {
            if failed {
                event!(
                    Level::WARN,
                    msg = "not syncing a failed intent log at shutdown",
                    path = %self.intent_path.display(),
                );
            } else {
                writer.sync_blocking().await?;
            }
        }
        // signal our intent log compactor to shutdown
        //
        // a compactor that has already died - a job of its failed, and its loop stops on the
        // first failure (item 91) - has no receiver, and the send fails with `ReceiveClosed`.
        // that is not the error worth reporting: the join below returns the one that killed it,
        // which names the file it could not read rather than the channel nobody was listening on
        if self.intent_tx.send(CompactionJob::Shutdown).await.is_err() {
            event!(
                Level::WARN,
                msg = "the compactor was gone before shutdown reached it"
            );
        }
        // wait for all of our tasks to complete
        while let Some(task) = self.tasks.next().await {
            // check if this task has failed
            task?;
        }
        // close any glommio files
        if let LogSink::Intent(writer) = self.sink {
            writer.close().await?;
        }
        // close our archive map
        self.map.close_all().await?;
        // and the order index beside it, its merges ended with the compactor (F164)
        if let Some(order) = self.map.take_order() {
            order.close().await?;
        }
        Ok(())
    }
}
