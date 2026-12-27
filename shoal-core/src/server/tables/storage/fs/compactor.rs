//! The file system compaction utilties for intent logs/archives

use futures::{select, AsyncWriteExt, FutureExt, StreamExt};
use glommio::io::{BufferedFile, DmaFile, DmaStreamWriter, OpenOptions};
use gxhash::GxHasher;
use kanal::{AsyncReceiver, AsyncSender};
use shoal_channel::KeptReceiver;
use rkyv::bytecheck::CheckBytes;
use rkyv::de::Pool;
use rkyv::rancor::{Error, Strategy};
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::Archive;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::hash::Hasher;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{event, instrument, Level};
use uuid::Uuid;

use super::conf::FileSystemTableConf;
use super::map::{
    is_not_found, write_record, ArchiveEntry, ArchiveFormat, ArchiveMap, ChainEntry, MapIntent,
    MapIntentKinds, ARCHIVE_HEADER_LEN,
};
use super::IntentLogReader;
use crate::server::database::ShoalDatabase;
use crate::server::errors::ShoalError;
use crate::server::faults::MergePhase;
use crate::server::messages::ServerMsg;
use crate::server::replication::snapshot::{
    self, SnapshotManifest, SnapshotProvenance, SnapshotReader, SnapshotTrailer, SnapshotWriter,
};
use crate::server::ring::Ring;
use crate::server::wal::WalLogId;
use crate::server::ServerError;
use crate::shared::identity::{ClusterId, GroupId, NodeId};
use crate::shared::traits::{PartitionKeySupport, RkyvSupport, TableNameSupport as _};
use crate::storage::ArchiveFault;
use crate::storage::{CompactionJob, IntentReadSupport, RecoveryStats, ShouldPrune};

/// The minimum size an active archive must be in order to be considered for compaction
/// This is 10 Mebibytes
const MIN_ARCHIVE_COMPACTABLE: u64 = 10 << 20;

/// What reading an intent log for compaction cost us
///
/// A compaction deletes the log it just read on every path out, so whatever the reader
/// gave up on is gone the moment that delete lands. How much was lost is not the same
/// question as whether anything was: a log that yielded records before it stopped had a
/// tail dropped, and a log that yielded none was dropped whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TailLoss {
    /// This log was read to its end and nothing was discarded
    None,
    /// This log stopped on damage before a single record could be read from it
    Whole,
    /// This log gave us records and then stopped on damage, dropping the rest
    Tail,
}

/// Work out what a compaction is about to throw away with the log it read
///
/// This is split out from `compact_intent` because it is the whole of the decision and
/// the rest of that function cannot be reached without a live shard behind it. The
/// distinction it draws is the point: an empty log is the ordinary result of rotating a
/// table nobody wrote to, so `truncated` alone cannot say whether anything was lost.
///
/// # Arguments
///
/// * `truncated` - Whether the reader gave up on a damaged entry
/// * `read_any` - Whether the reader yielded any records before it stopped
pub(crate) fn classify_tail(truncated: bool, read_any: bool) -> TailLoss {
    // a reader that ran to the end of its log discarded nothing, however little it found
    if !truncated {
        return TailLoss::None;
    }
    // a log we read part of lost only what came after the damage
    if read_any {
        TailLoss::Tail
    } else {
        // and one we read nothing from was discarded in its entirety
        TailLoss::Whole
    }
}

/// Frame a map intent onto the end of a job's staged intents: its size, its checksum, its bytes
///
/// A job's intents are staged rather than written to the map's intent log as they are made,
/// because the log's writer flushes each buffer as it fills: an intent on disk ahead of the
/// record it names is an entry past the end of its archive after a crash
/// ([Resolved #159](../../../../../../docs/src/appendix/resolved/map-ahead-of-archive.md)).
///
/// # Arguments
///
/// * `staged` - The job's staged intents
/// * `intent` - The intent to stage
fn stage_intent(staged: &mut Vec<u8>, intent: &MapIntent) -> Result<(), ServerError> {
    // archive this intent log entry
    let archived_intent = rkyv::to_bytes::<Error>(intent)?;
    // get the size of the data to write
    let size = archived_intent.len();
    // compute a checksum over our serialized data
    let mut hasher = GxHasher::default();
    hasher.write(archived_intent.as_slice());
    let checksum = hasher.finish();
    // the size, the checksum and the intent, the framing the intent log reader expects
    staged.extend_from_slice(&size.to_le_bytes());
    staged.extend_from_slice(&checksum.to_le_bytes());
    staged.extend_from_slice(archived_intent.as_slice());
    Ok(())
}

/// Stage a new intent for our maps intent log, and hand back the entry it carries
///
/// # Arguments
///
/// * `staged` - The job's staged intents
/// * `intent` - The entry intent to stage
macro_rules! stage_map_intent {
    ($staged:expr, $intent:expr, $variant:ident) => {{
        // frame this intent onto the job's staged intents
        stage_intent(&mut $staged, &$intent)?;
        // ensure that during testing/development we always have an entry intent
        debug_assert!($intent.is_kind(MapIntentKinds::$variant));
        // we should only have this variant for the intent since we just wrapped it
        match $intent {
            // save this entry to be added to our map after these writes sync
            MapIntent::$variant(entry) => entry,
            // we cannot have any other type here then an entry
            _ => unsafe { std::hint::unreachable_unchecked() },
        }
    }};
}

/// How many bytes of staged map intents a job holds before it writes them early
///
/// About sixty thousand partitions' intents. A job that rewrites more than that syncs its
/// archive and writes what it staged, so its memory is bounded by this and not by the job.
const STAGED_MAP_LIMIT: usize = 4 << 20;

/// The most bytes of fields records a job holds before it writes them, past which it writes the
/// ones it holds and goes on with its whole records
///
/// A job writes its fields records after its whole records, so a listing reads them together; one
/// over many inline objects holds about a quarter of its bytes in them, so it writes them in
/// stretches of this rather than holding a segment's worth
/// ([F155](../../../../../../docs/src/features/listing-fields-apart.md)).
const FIELDS_STRETCH_BYTES: usize = 4 << 20;

/// The fields records a job has made and not yet written: each beside the base record it was made
/// from, in the order the job wrote those bases, which is key order (F155)
#[derive(Debug, Default)]
struct FieldsStretch {
    /// Each base record and its partition's fields record, archived
    pending: Vec<(ArchiveEntry, rkyv::util::AlignedVec)>,
    /// The bytes they hold
    bytes: usize,
}

impl FieldsStretch {
    /// Hold a partition's fields record until the stretch is written
    ///
    /// # Arguments
    ///
    /// * `base` - The base record it was made from
    /// * `fields` - Its fields record
    fn push(&mut self, base: ArchiveEntry, fields: rkyv::util::AlignedVec) {
        // counted, so a job writes what it holds once it holds enough
        self.bytes += fields.len();
        self.pending.push((base, fields));
    }

    /// Whether it holds enough to be written now
    fn is_full(&self) -> bool {
        self.bytes >= FIELDS_STRETCH_BYTES
    }

    /// Everything it holds, taken, in the order it was pushed
    fn take(&mut self) -> Vec<(ArchiveEntry, rkyv::util::AlignedVec)> {
        // emptied, so the next push begins a stretch again
        self.bytes = 0;
        std::mem::take(&mut self.pending)
    }

    /// Forget everything it holds, for a job given up before its stretch was written
    fn clear(&mut self) {
        self.bytes = 0;
        self.pending.clear();
    }
}

/// A partition's fields record, when it is worth keeping beside its whole record: at most half of
/// it, so a listing of fields alone reads at most about twice its fields from any row (F155)
///
/// # Arguments
///
/// * `fields` - The fields record made, if one was
/// * `whole` - The bytes of the whole record it was made beside
fn fields_worth_keeping(fields: Option<rkyv::util::AlignedVec>, whole: usize) -> Option<rkyv::util::AlignedVec> {
    // a row whose bytes kept apart are fewer than its fields reads as cheaply whole
    fields.filter(|fields| fields.len().saturating_mul(2) <= whole)
}

/// Point a map at the whole records a job wrote, each beside the fields record the job wrote for it,
/// over what the map held (F155)
///
/// Every path that writes whole records repoints through here - a merge, a pass and an install - so
/// a fields record is only ever set beside the base it was made from.
///
/// # Arguments
///
/// * `map` - The map
/// * `entries` - The whole records written, each with its live rows where its writer counted them (O203), drained
/// * `fields` - The fields records written, by partition, drained
/// * `olds` - What the map held for each partition before the job
/// * `stepped` - Whether it offers the core up between entries, which a merge's alone does: each of its
///   partitions is resident until it is marked evictable after the job, so a reader between two steps reads
///   none of them from the map; a pass's and an install's need not be, and are repointed in one poll
///   ([O192](../../../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
async fn repoint_whole(
    map: &ArchiveMap,
    entries: &mut Vec<(u64, ArchiveEntry, Option<u32>)>,
    fields: &mut HashMap<u64, ArchiveEntry>,
    olds: &HashMap<u64, ChainEntry>,
    stepped: bool,
) {
    // each whole record, with its fields record when the job wrote one or its live rows when its writer
    // counted them, a merge's a step each
    for (id, entry, rows) in entries.drain(..) {
        if stepped {
            crate::server::steps::merge_step().await;
        }
        match fields.remove(&id) {
            Some(written) => map.set_chain(ChainEntry::single(entry).with_fields(Some(written)), olds.get(&id)),
            None => map.set_chain(ChainEntry::single(entry).with_rows(rows), olds.get(&id)),
        }
    }
    // a fields record is only ever made beside a whole record of the same job
    debug_assert!(fields.is_empty(), "a job wrote a fields record beside no whole record");
    fields.clear();
}

/// The fields record of a partition read back whole, which a pass makes for each one it moves (F155)
///
/// # Arguments
///
/// * `record` - The partition's whole record, as it was read
fn fields_of_record<T: IntentReadSupport<R>, R: PartitionKeySupport>(
    record: &[u8],
) -> Result<Option<rkyv::util::AlignedVec>, ServerError> {
    // a record is decoded where rkyv accepts it, which a read off sixteen is copied to
    if (record.as_ptr() as usize).is_multiple_of(16) {
        return T::decode(record)?.fields_record();
    }
    let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(record.len());
    aligned.extend_from_slice(record);
    T::decode(&aligned)?.fields_record()
}

/// Write a job's staged map intents to the intent log, once the records they name are durable
///
/// The archive is synced first, so nothing in the intent log ever names a record the archive
/// could lose ([Resolved #159](../../../../../../docs/src/appendix/resolved/map-ahead-of-archive.md)).
/// The intent log itself is not synced here; the job syncs it before it repoints the map.
///
/// # Arguments
///
/// * `writer` - The archive writer the staged intents' records went to, if one was opened
/// * `map_writer` - The map's intent log writer
/// * `staged` - The job's staged intents, emptied
async fn write_staged(
    writer: &mut Option<DmaStreamWriter>,
    map_writer: &mut DmaStreamWriter,
    staged: &mut Vec<u8>,
) -> Result<(), ServerError> {
    // nothing staged is nothing to order
    if staged.is_empty() {
        return Ok(());
    }
    // the records first, if any were written
    if let Some(writer) = writer.as_mut() {
        writer.sync().await?;
    }
    // then the intents that name them
    map_writer.write_all(staged).await?;
    staged.clear();
    Ok(())
}

/// Write a job's staged intents early if they have grown past their bound
///
/// # Arguments
///
/// * `writer` - The archive writer the staged intents' records went to, if one was opened
/// * `map_writer` - The map's intent log writer
/// * `staged` - The job's staged intents
async fn bound_staged(
    writer: &mut Option<DmaStreamWriter>,
    map_writer: &mut DmaStreamWriter,
    staged: &mut Vec<u8>,
) -> Result<(), ServerError> {
    // under the bound, the intents wait for the job's end
    if staged.len() < STAGED_MAP_LIMIT {
        return Ok(());
    }
    write_staged(writer, map_writer, staged).await
}

/// The active archive's writer, creating the archive if nothing has been written to it yet
///
/// # Arguments
///
/// * `writer` - The compactor's writer, if the active archive has one
/// * `map` - The archive map naming the active archive
async fn active_writer<'a>(
    writer: &'a mut Option<DmaStreamWriter>,
    map: &ArchiveMap,
) -> Result<&'a mut DmaStreamWriter, ServerError> {
    // the first record written to the active archive creates it
    if writer.is_none() {
        *writer = Some(map.get_active_writer().await?);
    }
    // the writer is always set by now
    writer
        .as_mut()
        .ok_or_else(|| ServerError::GlommioGeneric("the active archive has no writer".into()))
}

/// Write a partition's records back to back into the active archive, and stage the intent naming
/// them behind them
///
/// One record is an `Entry`, as a whole partition always was; several are a base and the pieces its
/// rows continue in, a `Pieces` intent, so no record a reader verifies or folds is larger than the
/// bound they were cut at ([F133](../../../../../../docs/src/features/bounded-records.md)). The intent
/// is staged only, and reaches the log once the records it names are durable
/// ([Resolved #159](../../../../../../docs/src/appendix/resolved/map-ahead-of-archive.md)).
///
/// Returns the chain the records make, for the map once they are synced.
///
/// # Arguments
///
/// * `writer` - The compactor's writer, if the active archive has one
/// * `map` - The archive map naming the active archive
/// * `map_writer` - The map's intent log writer
/// * `staged` - The job's staged intents
/// * `active` - The active archive the records are written to
/// * `key` - The partition's key
/// * `records` - Its records in sort order, never empty
/// * `rows` - Their live rows, where the writer counted them
///   ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
#[allow(clippy::too_many_arguments)]
async fn write_records(
    writer: &mut Option<DmaStreamWriter>,
    map: &ArchiveMap,
    map_writer: &mut DmaStreamWriter,
    staged: &mut Vec<u8>,
    active: Uuid,
    key: u64,
    records: &[impl std::ops::Deref<Target = [u8]>],
    rows: Option<u32>,
) -> Result<ChainEntry, ServerError> {
    // every record back to back, so a partition's records lie together for a read of them
    let mut written = Vec::with_capacity(records.len());
    for record in records {
        let record: &[u8] = record;
        let offset = write_record(active_writer(writer, map).await?, record).await?;
        written.push(ArchiveEntry {
            key,
            archive: active,
            offset,
            size: record.len(),
        });
    }
    stage_written(writer, map_writer, staged, key, written, rows).await
}

/// One record of a partition in pieces as a merge or a pass writes it: a record kept where it lies, or
/// a new one
/// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
#[derive(Debug)]
enum Slot<B> {
    /// A record of the old chain, unchanged, named where it lies
    Kept(ArchiveEntry),
    /// A record's archived bytes, written into the active archive
    New(B),
}

impl<B: std::ops::Deref<Target = [u8]>> Slot<B> {
    /// The record's payload bytes
    fn size(&self) -> usize {
        match self {
            // what the map names it at
            Slot::Kept(entry) => entry.size,
            // what will be written
            Slot::New(bytes) => bytes.len(),
        }
    }
}

/// Write the new records of a partition in pieces back to back into the active archive, name its kept
/// ones where they lie, and stage the intent naming them all in order behind them
///
/// What a merge writes a partition in pieces with once it rewrote only the pieces its batch lands in,
/// and a pass once it moved only the pieces in its archives
/// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)).
/// The new records lie together whatever is kept between them, and the chain names every record in its
/// pieces' order, which every reader of it takes them in.
///
/// Returns the chain the records make, for the map once they are synced.
///
/// # Arguments
///
/// * `writer` - The compactor's writer, if the active archive has one
/// * `map` - The archive map naming the active archive
/// * `map_writer` - The map's intent log writer
/// * `staged` - The job's staged intents
/// * `active` - The active archive the new records are written to
/// * `key` - The partition's key
/// * `slots` - Its records in sort order, never empty
/// * `rows` - Their live rows, where the writer counted them (O203)
#[allow(clippy::too_many_arguments)]
async fn write_slots<B: std::ops::Deref<Target = [u8]>>(
    writer: &mut Option<DmaStreamWriter>,
    map: &ArchiveMap,
    map_writer: &mut DmaStreamWriter,
    staged: &mut Vec<u8>,
    active: Uuid,
    key: u64,
    slots: &[Slot<B>],
    rows: Option<u32>,
) -> Result<ChainEntry, ServerError> {
    // each new record written after the one before, and each kept one named where it lies
    let mut written = Vec::with_capacity(slots.len());
    for slot in slots {
        match slot {
            Slot::Kept(entry) => written.push(ArchiveEntry { key, ..*entry }),
            Slot::New(record) => {
                let record: &[u8] = record;
                let offset = write_record(active_writer(writer, map).await?, record).await?;
                written.push(ArchiveEntry {
                    key,
                    archive: active,
                    offset,
                    size: record.len(),
                });
            }
        }
    }
    stage_written(writer, map_writer, staged, key, written, rows).await
}

/// A partition a merge writes, in the job's key order
enum Writing<T> {
    /// A partition written whole, in the records it is cut into
    Whole(T),
    /// A fragment written over the partition's chain
    Fragment(T),
    /// A partition in pieces its batch was placed in, its records in order, those it kept named where they lie
    /// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
    /// with their live rows where the job counted them
    /// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    Pieces(Vec<Slot<rkyv::util::AlignedVec>>, Option<u32>),
}

/// The most bytes a merge reads of its segment in one read: a buffered read's kernel copy is made as it is submitted,
/// inside the merge's poll, so a span is a step's copy, about 50 µs of a Zen1 core's
/// ([O192](../../../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
const SEGMENT_SPAN: u64 = 512 << 10;

/// The span of consecutive frames from one, read in one read: its first byte, the byte past its last, and the frame
/// past it
///
/// The span takes frames in the order the job names them, so its intents are sorted under their partitions in the
/// log's order as before, while every byte from its first frame's to its last's stays within [`SEGMENT_SPAN`]. A
/// frame longer than that is a span of its own. A merge whose steps a test holds reads every frame in one span, as
/// every merge did before O192.
///
/// # Arguments
///
/// * `frames` - The frames the job reads
/// * `first` - The first frame of the span
fn frame_span(frames: &[crate::server::wal::FrameRef], first: usize) -> (u64, u64, usize) {
    // the bound a span keeps to, none where a test holds the merges' steps
    let bound = if crate::server::faults::merge_yields_held() {
        u64::MAX
    } else {
        SEGMENT_SPAN
    };
    // the first frame's bytes, and every frame after it while the span holds them
    let mut start = frames[first].offset;
    let mut end = start + u64::from(frames[first].len);
    let mut past = first + 1;
    while let Some(frame) = frames.get(past) {
        let (low, high) = (start.min(frame.offset), end.max(frame.offset + u64::from(frame.len)));
        if high - low > bound {
            break;
        }
        (start, end) = (low, high);
        past += 1;
    }
    (start, end, past)
}

/// Which of a job's maps holds a partition it writes, so the partition is taken out of it only as it is written
/// ([O192](../../../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum WritingKind {
    /// A partition written whole, in `loaded`
    Whole,
    /// A fragment, in `fragments`
    Fragment,
    /// A partition in pieces, in `pieces`
    Pieces,
}

/// How many keys a merge sorts in one step before it offers its core up: about 50 µs of a Zen1 core's
/// ([O192](../../../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
const SORT_RUN: usize = 2048;

/// The keys a merge writes, gathered and sorted a run at a time with a step between, and handed out in key order
/// across the runs as the write loop takes them
/// ([O192](../../../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
///
/// A sort of every partition by value moved each job's tens of thousands of partitions in one poll; its keys
/// alone, sorted in runs of [`SORT_RUN`] and merged by a heap of each run's next key, take a step a run to sort
/// and a few comparisons a key to hand out. The order is the one the whole sort made (F121), every key once. A
/// merge whose steps a test holds sorts every key in one run, as near as keys come to the sort before O192.
#[derive(Debug, Default)]
struct KeyOrder {
    /// Every key and the map it is in, each run of `run` of them sorted
    keys: Vec<(u64, WritingKind)>,
    /// How many keys a run holds
    run: usize,
    /// The next key of each run not spent, and its place, the least first
    heads: std::collections::BinaryHeap<std::cmp::Reverse<((u64, WritingKind), usize)>>,
}

impl KeyOrder {
    /// Gather a job's keys and sort them a run at a time, a step between runs
    ///
    /// # Arguments
    ///
    /// * `loaded` - The partitions it writes whole
    /// * `fragments` - Those it writes as fragments
    /// * `pieces` - Those in pieces its batch was placed in
    async fn of<T, P>(loaded: &HashMap<u64, T>, fragments: &HashMap<u64, T>, pieces: &HashMap<u64, P>) -> Self {
        // every key with the map it is in, a step a run of them gathered; one run of them all where the steps are held
        let total = loaded.len() + fragments.len() + pieces.len();
        let run = if crate::server::faults::merge_yields_held() {
            total.max(1)
        } else {
            SORT_RUN
        };
        let mut keys: Vec<(u64, WritingKind)> = Vec::with_capacity(total);
        let tagged = loaded
            .keys()
            .map(|key| (*key, WritingKind::Whole))
            .chain(fragments.keys().map(|key| (*key, WritingKind::Fragment)))
            .chain(pieces.keys().map(|key| (*key, WritingKind::Pieces)));
        for key in tagged {
            keys.push(key);
            if keys.len() % SORT_RUN == 0 {
                crate::server::steps::merge_step().await;
            }
        }
        // each run sorted in a step of its own, and its first key a head
        let mut heads = std::collections::BinaryHeap::with_capacity(keys.len().div_ceil(run));
        for (at, chunk) in keys.chunks_mut(run).enumerate() {
            chunk.sort_unstable();
            heads.push(std::cmp::Reverse((chunk[0], at * run)));
            crate::server::steps::merge_step().await;
        }
        KeyOrder { keys, run, heads }
    }

    /// The next key in key order across the runs, and the map it is in, none once every run is spent
    fn next(&mut self) -> Option<(u64, WritingKind)> {
        // the least head, and its run's next key in its place
        let std::cmp::Reverse((key, at)) = self.heads.pop()?;
        let next = at + 1;
        // a run ends at its length or the keys' end
        if next % self.run != 0 && next < self.keys.len() {
            self.heads.push(std::cmp::Reverse((self.keys[next], next)));
        }
        Some(key)
    }
}

/// Stage the intent naming a partition's records once they are written: an entry for one, a chain of
/// pieces for more, and a counted chain for either once its writer counted its rows
/// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
///
/// # Arguments
///
/// * `writer` - The compactor's writer, if the active archive has one
/// * `map_writer` - The map's intent log writer
/// * `staged` - The job's staged intents
/// * `key` - The partition's key
/// * `written` - Its records in sort order, never empty
/// * `rows` - Their live rows, where the writer counted them
async fn stage_written(
    writer: &mut Option<DmaStreamWriter>,
    map_writer: &mut DmaStreamWriter,
    staged: &mut Vec<u8>,
    key: u64,
    mut written: Vec<ArchiveEntry>,
    rows: Option<u32>,
) -> Result<ChainEntry, ServerError> {
    // the first record is the base and the rest its pieces
    if written.is_empty() {
        return Err(ServerError::GlommioGeneric(format!(
            "partition {key:016x} was written as no record"
        )));
    }
    let base = written.remove(0);
    let chain = ChainEntry {
        base,
        pieces: written,
        fragments: Vec::new(),
        fields: None,
        rows,
    };
    // a whole record nothing counted is an entry, and a partition in pieces or a counted one its chain
    let intent = if chain.pieces.is_empty() && rows.is_none() {
        MapIntent::Entry(base)
    } else {
        MapIntent::of_chain(&chain)
    };
    stage_intent(staged, &intent)?;
    // a long job writes what it staged early, its records first, to bound its memory
    bound_staged(writer, map_writer, staged).await?;
    Ok(chain)
}

/// Whether a partition in pieces a merge rewrote only some pieces of may be written as those slots, or
/// is rewritten whole instead
/// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
///
/// It is rewritten whole, and cut again evenly, when its records would be more than its map allows, more
/// than an index page holds, more than twice what its bytes need at the bound, or more than one where its
/// bytes fit one record, which re-cut a partition that deletes thinned into many small records; and when a
/// record it keeps is larger than a whole cut of it would write, which converges records cut past the bound
/// on it.
/// The page's room is judged with the new records laid back to back in an archive of their own, as a job
/// writes them into its one active archive, which needs at least as many cells as the records as written.
///
/// # Arguments
///
/// * `slots` - The partition's records in sort order, never empty
/// * `max_bytes` - The most bytes a merge writes in one record
/// * `max_records` - The most records the map allows a partition
fn pieces_hold<B: std::ops::Deref<Target = [u8]>>(slots: &[Slot<B>], max_bytes: usize, max_records: usize) -> bool {
    // no more records than the map names a partition in
    if slots.is_empty() || slots.len() > max_records {
        return false;
    }
    // nor more than its bytes need at the bound, twice over, nor several that one record holds
    let bytes: usize = slots.iter().map(Slot::size).sum();
    let need = bytes.div_ceil(max_bytes.max(1)).max(1);
    if slots.len() > need.saturating_mul(2) || (slots.len() > 1 && bytes <= max_bytes) {
        return false;
    }
    // nor a kept record larger than a whole cut of it would write, as a cluster's below wire 23 are, cut
    // into 128 however large (O164), so such records converge on the bound at the next merge
    let target = max_bytes.max(bytes.div_ceil(max_records.max(1)));
    if slots.iter().any(|slot| matches!(slot, Slot::Kept(entry) if entry.size > target)) {
        return false;
    }
    // and its pieces fit a page, its new records laid one after another where `write_record` lays them
    let mut offset = ARCHIVE_HEADER_LEN as u64 + super::map::RECORD_PREFIX_LEN;
    let pieces: Vec<ArchiveEntry> = slots[1..]
        .iter()
        .map(|slot| match slot {
            Slot::Kept(entry) => *entry,
            Slot::New(bytes) => {
                let entry = ArchiveEntry {
                    key: 0,
                    archive: Uuid::nil(),
                    offset,
                    size: bytes.len(),
                };
                offset = super::index::page::next_offset(offset, bytes.len());
                entry
            }
        })
        .collect();
    super::index::chain_fits(&pieces, 0, false)
}

/// Where the active archive's writer stands, or zero before anything was written to it
///
/// # Arguments
///
/// * `writer` - The compactor's writer, if the active archive has one
fn written_to(writer: Option<&DmaStreamWriter>) -> u64 {
    // an archive not yet created has had nothing written to it
    writer.map_or(0, DmaStreamWriter::current_pos)
}

/// How many runs of archived records a snapshot cut reads at once
///
/// Enough to keep a device queue busy under a node's own load
/// ([O70](../../../../../../docs/src/appendix/optimizations.md#o70-a-snapshot-cut-reads-its-records-one-at-a-time)),
/// and at most this many [`CUT_RUN_BYTES`] buffers held at once.
const CUT_READS_IN_FLIGHT: usize = 8;

/// The most bytes one read of a snapshot cut spans, other partitions' records between included
///
/// A group's records sit among its shard's other groups' records in the same archives, so a cut
/// in offset order reads through the ones between rather than issue a read per record
/// ([O78](../../../../../../docs/src/appendix/optimizations.md#o78-a-snapshot-cut-read-one-record-at-a-time-in-key-order)).
const CUT_RUN_BYTES: u64 = 1024 * 1024;

/// The widest gap of other records a cut's run reads through rather than start a new read
///
/// Past it the bytes between are worth more than the request saved.
const CUT_RUN_GAP: u64 = 128 * 1024;

/// Split a cut's records, in archive and offset order, into runs each read with one read
///
/// A run is records of one archive whose span, from the first's checksum to the last's end, is
/// at most [`CUT_RUN_BYTES`] and whose gaps are at most [`CUT_RUN_GAP`]; a record larger than
/// the span is a run of its own. The rule is the map's, which a scan's page cuts its runs by
/// with bounds of its own (M23).
///
/// # Arguments
///
/// * `entries` - The records, sorted by archive and then offset
#[must_use]
pub fn cut_runs(entries: &[ArchiveEntry]) -> Vec<&[ArchiveEntry]> {
    // a mebibyte at most, through gaps of 128 KiB
    super::map::run_ranges(entries, CUT_RUN_GAP, CUT_RUN_BYTES)
        .into_iter()
        .map(|run| &entries[run])
        .collect()
}

/// How many partition reads a segment merge keeps in flight
///
/// The same bound as a cut's, for the same reason: each is a direct read at a random offset
/// ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)).
const MERGE_READS_IN_FLIGHT: usize = 32;

/// How many archived records an archive pass reads at once
///
/// Fewer than a merge: a pass is background work, and 32 in flight on a Zen1 node cost the
/// foreground's reads their device; 8 made each pass hold the compactor longer than a cut waits ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)).
const PASS_READS_IN_FLIGHT: usize = 16;

/// The first wait before a compaction job that failed before writing is tried again
const COMPACTION_RETRY_MIN: Duration = Duration::from_millis(100);

/// The longest wait between two tries of the same job
const COMPACTION_RETRY_MAX: Duration = Duration::from_secs(5);

/// Why a compaction job did not finish, and whether trying it again could
///
/// A job that failed before it wrote anything - an archive it could not open, a log it could
/// not read - has changed nothing on disk or in the map, so it is tried again after a backoff
/// rather than ending the compactor with every job after it
/// ([Resolved #91](../../../../../../docs/src/appendix/resolved/compaction-retry.md)). A job
/// that failed after writing cannot be redone blind, and ends the compactor as it always did.
#[derive(Debug)]
enum JobFailure {
    /// Nothing was written; the job is tried again after a backoff
    Retry(ServerError),
    /// Something was written that cannot be redone; the compactor ends with the error
    Fatal(ServerError),
}

impl JobFailure {
    /// The error, whichever way it failed
    ///
    /// For the startup fold, which runs before any shard serves and has nothing to try
    /// again: a log it cannot read stops the start, as it always did.
    fn into_error(self) -> ServerError {
        match self {
            JobFailure::Retry(error) | JobFailure::Fatal(error) => error,
        }
    }
}

/// A job that failed before writing, waiting to be tried again
struct RetryJob {
    /// When to try it next
    at: Instant,
    /// The job
    job: CompactionJob,
    /// How many times it has failed
    attempts: u32,
}

/// The backoff before a job's next try
///
/// # Arguments
///
/// * `attempts` - How many times the job has failed
fn retry_backoff(attempts: u32) -> Duration {
    // double from the floor, capped at the ceiling
    COMPACTION_RETRY_MIN
        .saturating_mul(1u32 << attempts.min(16))
        .min(COMPACTION_RETRY_MAX)
}

/// Fold a partition's base record and its fragments into one partition's archived bytes
///
/// What a table's archive map is given as its `FoldFn`, so a reader that holds no partition
/// type - a get's load, a snapshot cut, a scrub, an export - is handed one whole partition
/// ([F61](../../../../../../docs/src/features/fragmented-partitions.md)).
///
/// # Arguments
///
/// * `base` - The base record's payload
/// * `fragments` - Each fragment's payload, oldest first
pub fn fold_chain<T: IntentReadSupport<R>, R: PartitionKeySupport>(
    base: &[u8],
    fragments: &[&[u8]],
) -> Result<rkyv::util::AlignedVec, ServerError>
where
    <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
    for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
        Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
{
    // the base, deserialized
    let mut partition = <T as RkyvSupport>::deserialize(<T as RkyvSupport>::access(base)?)?;
    // a test may hold each record's decode on the cpu, as a large deserialization would, so a fold of a chain is
    // stretched as the loader's decode of its records a step each is (O228)
    crate::server::faults::stretch_piece_decode();
    // every piece and fragment folded over it in one pass, oldest last, so a partition in many
    // records is walked once (item 474)
    let mut later = Vec::with_capacity(fragments.len());
    for fragment in fragments {
        later.push(<T as RkyvSupport>::deserialize(<T as RkyvSupport>::access(fragment)?)?);
        crate::server::faults::stretch_piece_decode();
    }
    partition.fold_all(later);
    // archived again as one partition
    Ok(<T as RkyvSupport>::serialize(&partition)?)
}

/// A chain an archive pass moves, as read
enum Moved {
    /// A partition in pieces with no fragment, its records as they lie, the base first
    Records(Vec<glommio::io::ReadResult>),
    /// A partition in pieces with no fragment and records in archives the pass is not emptying: those in
    /// archives it empties read, the rest kept where they lie
    /// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
    Part(Vec<Slot<glommio::io::ReadResult>>),
    /// A chain with fragments, folded into one partition
    Folded(crate::server::tables::PartitionBytes),
}

/// How many records of one partition in pieces a merge reads at once once it reads every one of them
///
/// A few, since the merge reads up to [`MERGE_READS_IN_FLIGHT`] partitions at once beside it.
const PIECE_READS_IN_FLIGHT: usize = 8;

/// A partition in pieces a merge read to place its batch in its pieces
/// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
enum Placed<T, P> {
    /// A partition its pieces cannot place a batch in, read and folded whole, its batch still to apply
    Whole {
        /// The partition's key
        key: u64,
        /// The partition, every record folded
        partition: T,
    },
    /// The pieces its batch and its fragments land in
    Pieces(PlacedPieces<T, P>),
}

/// The pieces of a partition in pieces its batch and its fragments land in, read, and where each piece the
/// search read begins
struct PlacedPieces<T, P> {
    /// The partition's key
    key: u64,
    /// What the map held for it when the job began
    chain: ChainEntry,
    /// The first place of every piece the search read
    probed: super::pieces::Probed<P>,
    /// Every piece a write or a fragment lands in, read and verified, by its place among the records
    touched: BTreeMap<usize, glommio::io::ReadResult>,
    /// The fragments over the pieces, decoded, oldest first
    fragments: Vec<T>,
}

/// Read what a merge needs of a partition in pieces to place its batch in the pieces it lands in: its
/// fragments, the pieces the search reads to find where each place lands, and every piece one does
/// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
///
/// A batch and fragments whose places number at least a quarter of the partition's records have every
/// piece read at once, which costs fewer waits than the search's reads one after another. A partition whose
/// pieces no merge's cut wrote - a piece with no row, first places that do not rise - is read whole.
///
/// # Arguments
///
/// * `map` - The table's archive map
/// * `chain` - What the map holds for the partition
/// * `places` - Where its batch's intents write
#[instrument(name = "read_placed", skip_all, err(Debug))]
async fn read_placed<T: IntentReadSupport<R>, R: RkyvSupport>(
    map: &Arc<ArchiveMap>,
    chain: ChainEntry,
    mut places: Vec<T::Place>,
) -> Result<Placed<T, T::Place>, ServerError> {
    // the fragments read and decoded, their places with the batch's, since their rows land in pieces too
    let mut fragments = Vec::with_capacity(chain.fragments.len());
    for record in &chain.fragments {
        let fragment = T::decode(&map.read_record(record).await?)?;
        places.extend(fragment.places());
        fragments.push(fragment);
    }
    places.sort_unstable();
    places.dedup();
    // the base and its pieces, and every one read so far by its place among them
    let records: Vec<ArchiveEntry> = chain.base_records().copied().collect();
    let held: Rc<RefCell<BTreeMap<usize, glommio::io::ReadResult>>> = Rc::new(RefCell::new(BTreeMap::new()));
    let probed = if places.len().saturating_mul(4) >= records.len() {
        // most pieces would be read anyway: every one at once, each after the base giving its first place
        let mut reads = futures::stream::iter(records.iter().copied().enumerate())
            .map(|(at, entry)| {
                let map = map.clone();
                async move { map.read_record(&entry).await.map(|bytes| (at, bytes)) }
            })
            .buffered(PIECE_READS_IN_FLIGHT);
        let mut firsts = Vec::with_capacity(records.len());
        let mut rowless = false;
        while let Some(read) = reads.next().await {
            let (at, bytes) = read?;
            if at > 0 {
                match T::first_place(&bytes)? {
                    Some(first) => firsts.push((at, first)),
                    None => rowless = true,
                }
            }
            held.borrow_mut().insert(at, bytes);
        }
        if rowless {
            None
        } else {
            super::pieces::Probed::of(firsts)
        }
    } else {
        // a few pieces: each read only where the places left to place span it
        super::pieces::search(records.len(), &places, |at| {
            let (map, entry, held) = (map.clone(), records[at], held.clone());
            async move {
                let bytes = map.read_record(&entry).await?;
                let first = T::first_place(&bytes)?;
                held.borrow_mut().insert(at, bytes);
                Ok::<_, ServerError>(first)
            }
        })
        .await?
    };
    let mut held = Rc::try_unwrap(held)
        .map(RefCell::into_inner)
        .unwrap_or_else(|shared| shared.borrow_mut().split_off(&0));
    // pieces no cut wrote are read and folded whole, the batch applied to the whole partition
    let Some(probed) = probed else {
        let mut pieces = Vec::with_capacity(records.len());
        for (at, entry) in records.iter().enumerate() {
            let bytes = match held.remove(&at) {
                Some(bytes) => bytes,
                None => map.read_record(entry).await?,
            };
            pieces.push(T::decode(&bytes)?);
        }
        let mut partition = pieces.remove(0);
        pieces.extend(fragments);
        partition.fold_all(pieces);
        return Ok(Placed::Whole {
            key: chain.base.key,
            partition,
        });
    };
    // every piece a place lands in, read if the search did not, and no other kept
    let touched: BTreeSet<usize> = places.iter().map(|place| probed.piece_of(place)).collect();
    let mut read = BTreeMap::new();
    for at in touched {
        let bytes = match held.remove(&at) {
            Some(bytes) => bytes,
            None => map.read_record(&records[at]).await?,
        };
        read.insert(at, bytes);
    }
    Ok(Placed::Pieces(PlacedPieces {
        key: chain.base.key,
        chain,
        probed,
        touched: read,
        fragments,
    }))
}

/// Whether a record read from an archive from before checksums decodes as its table's partition, which
/// it has to before a pass writes it under a checksum a walk trusts
/// ([O225](../../../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
///
/// A chain's records need no such check: a piece and a fields record are written only by builds that
/// write checksums (F133, F155), and a chain with fragments is folded, which decodes every record.
///
/// # Arguments
///
/// * `bytes` - The record's payload, as its read put it
fn decodes_as<T: IntentReadSupport<R>, R: RkyvSupport>(bytes: &[u8]) -> bool {
    // copied to an archive's alignment, since a format 1 record may lie eight past one (Resolved #228)
    let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    // decoded whole, its validation first
    T::decode(&aligned).is_ok()
}

/// Read the records of a partition in pieces that lie in archives a pass is emptying, each verified, and
/// name the rest where they lie, in the chain's order
/// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
///
/// # Arguments
///
/// * `map` - The table's archive map
/// * `chain` - The partition's chain, its base and its pieces with no fragment over them
/// * `passing` - The archives the pass is emptying
#[instrument(name = "read_moving", skip_all, err(Debug))]
async fn read_moving(
    map: &ArchiveMap,
    chain: &ChainEntry,
    passing: &HashSet<Uuid>,
) -> Result<Vec<Slot<glommio::io::ReadResult>>, ServerError> {
    let mut slots = Vec::with_capacity(1 + chain.pieces.len());
    for record in chain.base_records() {
        // a record in an archive the pass empties moves, and any other stays
        if passing.contains(&record.archive) {
            slots.push(Slot::New(map.read_record(record).await?));
        } else {
            slots.push(Slot::Kept(*record));
        }
    }
    Ok(slots)
}

/// A merge's read of the partitions it folds over that failed, which writes nothing and can be tried
/// again
#[derive(Debug)]
struct MergeReadFailure {
    /// What the read failed with
    error: ServerError,
    /// Every partition whose record could not be read for its archive's loss, which
    /// `ArchiveMissing` does not name: their copies are repaired from a peer before the merge can
    /// go on ([Resolved #363](../../../../../../docs/src/appendix/resolved/lost-archive-repaired.md))
    lost: Vec<u64>,
}

impl From<ServerError> for MergeReadFailure {
    /// A failure that lost no record of a partition
    ///
    /// # Arguments
    ///
    /// * `error` - What the read failed with
    fn from(error: ServerError) -> Self {
        MergeReadFailure {
            error,
            lost: Vec::new(),
        }
    }
}

impl From<Error> for MergeReadFailure {
    /// A record read whole that did not validate as the table's partition
    ///
    /// # Arguments
    ///
    /// * `error` - What its validation failed with
    fn from(error: Error) -> Self {
        MergeReadFailure::from(ServerError::from(error))
    }
}

/// What the loop does after a job
enum AfterJob {
    /// Take the next job
    Continue,
    /// The compactor was told to stop
    Stop,
}

pub struct FileSystemCompactor<T: IntentReadSupport<R>, R: PartitionKeySupport, S: ShoalDatabase> {
    /// The name of this table
    table_name: S::TableNames,
    /// The shard local shared map of archive/partition data
    map: Arc<ArchiveMap>,
    /// The file to write compacted partition data too, once a record has been written to it
    ///
    /// The active archive's file is created by the first record written to it, never when
    /// the compactor starts, so a start that ends without a shutdown leaves no empty archive
    /// the map never named ([Resolved #161](../../../../../../docs/src/appendix/resolved/failed-start-empty-archive.md)).
    writer: Option<DmaStreamWriter>,
    /// The writer for updates to our archive maps partition data
    map_writer: DmaStreamWriter,
    /// The partitions whose records failed their checksum at a compaction, reported, with
    /// whether a merge was waiting on them
    reported_corrupt: HashSet<(u64, bool)>,
    /// The archives a pass found the map naming whose file is not there, each warned of once and
    /// never cleared by a job's reset: a pass skips them and goes on
    /// ([Resolved #361](../../../../../../docs/src/appendix/resolved/lost-archive-skipped.md))
    missing_archives: HashSet<Uuid>,
    /// The tablets whose records a lost archive held that the shard was told of, so its copy is
    /// quarantined as unreadable once a compactor run, and again only once an install covering
    /// the tablet has landed ([Resolved #363](../../../../../../docs/src/appendix/resolved/lost-archive-repaired.md))
    reported_lost: HashSet<u16>,
    /// The lost archives whose live records an archive pass gathered and reported, each once a
    /// compactor run (item 363)
    lost_gathered: HashSet<Uuid>,
    /// The boundary of the last snapshot installed for each group since this compactor started
    installed: HashMap<GroupId, u64>,
    /// The boundary of the snapshot the install in progress is reading
    installing_boundary: Option<u64>,
    /// The changes to apply to the already compacted partitions on disk
    changes: HashMap<u64, Vec<T::Intent>>,
    /// The partitions in the intent log currently being compacted
    ///
    /// This is cleared once those partitions have been written, since anything left
    /// in it would be rewritten by every later job for no reason.
    loaded: HashMap<u64, T>,
    /// The fragments of the job in progress, built from their intents alone
    ///
    /// A large sorted partition a job only inserts into or deletes from is written as the rows it
    /// changed rather than read and rewritten whole
    /// ([F61](../../../../../../docs/src/features/fragmented-partitions.md)).
    fragments: HashMap<u64, T>,
    /// The chains to set in our archive map after syncing writes
    chains: Vec<ChainEntry>,
    /// What the map held for every partition of the job in progress, looked up once at its start
    ///
    /// Every repoint moves the map's counters by what it replaces, so the job keeps the chains it
    /// merged over, wrote fragments over or pruned until it repoints them
    /// ([F76](../../../../../../docs/src/features/paged-archive-map.md)).
    olds: HashMap<u64, ChainEntry>,
    /// The partitions in pieces the job in progress rewrote only some pieces of, each its records in sort
    /// order, every one it kept named where it lies, its batch already applied to the rest, with their live
    /// rows where the job counted them (O203)
    /// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
    pieces: HashMap<u64, (Vec<Slot<rkyv::util::AlignedVec>>, Option<u32>)>,
    /// What applying the batches of those partitions to their pieces discarded, which the job's apply
    /// reports with its own
    piece_stats: RecoveryStats,
    /// The smallest base record a merge writes fragments over
    fragment_min_bytes: usize,
    /// How many fragments a chain holds before a merge writes the partition whole
    fragment_max_chain: usize,
    /// The most bytes a merge writes in one record of a partition, past which a sorted one is
    /// written as a base and the pieces its rows continue in
    /// ([F133](../../../../../../docs/src/features/bounded-records.md))
    max_record_bytes: usize,
    /// The entries to add to our archive map after syncing writes, each with its live rows where its writer
    /// counted them (O203)
    entries: Vec<(u64, ArchiveEntry, Option<u32>)>,
    /// The fields records of the job in progress waiting to be written after its whole records
    /// ([F155](../../../../../../docs/src/features/listing-fields-apart.md))
    stretch: FieldsStretch,
    /// The fields records the job in progress wrote, by partition, each set beside the whole record
    /// it was made from when the job repoints the map
    fields: HashMap<u64, ArchiveEntry>,
    /// The partitions that were pruned and so must be dropped from our archive map
    removals: Vec<u64>,
    /// For a declared table, the entries the job in progress held before it and holds in what it writes, which
    /// it puts and removes before its archives are seen
    /// ([Resolved #436](../../../../../../docs/src/appendix/resolved/order-index-follows-its-merges.md))
    merged_order: MergedOrder,
    /// The map intents of the job in progress, framed and not yet written to the intent log
    ///
    /// Written only once the archive holding the records they name is synced
    /// ([Resolved #159](../../../../../docs/src/appendix/resolved/map-ahead-of-archive.md)).
    staged: Vec<u8>,
    /// The channel to listen for paths to intent logs to compact
    ///
    /// Kept, because the wait for a job is raced against the earliest retry, and a bare kanal
    /// receive dropped by that race loses the job handed to it
    /// ([Resolved #152](../../../../../docs/src/appendix/resolved/kanal-receive-races.md)).
    jobs_rx: KeptReceiver<CompactionJob>,
    /// The jobs taken off the channel and not yet run, in the order they were sent
    ///
    /// Drained from the channel before each job so a snapshot cut can be taken ahead of the
    /// merges queued before it ([Resolved #174](../../../../../../docs/src/appendix/resolved/snapshot-cut-queue.md)).
    backlog: VecDeque<CompactionJob>,
    /// The channel to send shard local messages on
    shard_local_tx: AsyncSender<ServerMsg<S>>,
    /// The path to this tables archive folder
    archive_path: PathBuf,
    /// Where the job in progress spent its time, reported if it runs long
    phases: JobPhases,
    /// When the last archive pass began, which the next waits out the interval from
    last_pass: Option<Instant>,
    /// Whether the archive pass queued next continues one that stopped at its budget
    pass_continues: bool,
    /// How many bytes one archive pass copies before it ends and is queued again
    pass_bytes: u64,
    /// The least time between the starts of two archive passes
    pass_interval: Duration,
    /// The percent of an archive that has to be live for a pass to leave it alone
    pass_live_percent: u64,
    /// The last entry of each tablet group merged into the archives since this compactor started
    ///
    /// What a snapshot cut between two jobs takes as its boundary
    /// ([F43](../../../../../docs/src/features/node-recovery.md)); empty after a restart, when
    /// the loop's checkpoint stands in for it.
    merged: HashMap<GroupId, WalLogId>,
    /// The phase the job in progress is in and the phases its current poll ran in, which a timed poll is
    /// counted under ([O192](../../../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
    poll_phases: Rc<PollPhases>,
    /// The row type this table contains
    row_kind: PhantomData<R>,
}

/// A compaction job each of whose polls is timed by its wall and its own cpu and counted under the phases it ran
/// in, and one past 1 ms split by what the kernel says its thread used across it
/// ([O192](../../../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
///
/// Only a measurement arms it (`faults::time_merge_polls`): each poll costs two reads of the thread's cpu clock and
/// two of its usage, four system calls. Since
/// [O214](../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)
/// each step of the job marks the clock as well, a read through the vDSO, so each poll says its longest item and the
/// two steps it ran between, and a poll one item held on its thread's own clock is told from one whose items were
/// each short.
struct TimedPolls<F> {
    /// The job
    inner: F,
    /// Its compactor's phases
    phases: Rc<PollPhases>,
    /// Whether it is a merge's
    merge: bool,
}

impl<F: std::future::Future + Unpin> std::future::Future for TimedPolls<F> {
    /// The job's output
    type Output = F::Output;

    /// Poll the job, its clocks and its thread's usage read around the poll alone
    ///
    /// # Arguments
    ///
    /// * `context` - The poll's context
    fn poll(self: std::pin::Pin<&mut Self>, context: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        // nothing in it is pinned in place: the job is boxed
        let this = self.get_mut();
        let before = crate::server::faults::thread_usage();
        let wall = Instant::now();
        let began = crate::server::step_clock::thread_cpu_ns();
        // the poll's items marked at each step, so its longest is known (O214)
        crate::server::faults::begin_poll_marks();
        let polled = std::pin::Pin::new(&mut this.inner).poll(context);
        let longest_item = crate::server::faults::end_poll_marks();
        let ended = crate::server::step_clock::thread_cpu_ns();
        let wall_ns = u64::try_from(wall.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let after = crate::server::faults::thread_usage();
        // its own cpu, never past its wall, and its wall if a read failed
        let cpu_ns = match (began, ended) {
            (Some(began), Some(ended)) => ended.saturating_sub(began).min(wall_ns),
            _ => wall_ns,
        };
        let phases = this.phases.take();
        let held = crate::server::faults::count_merge_poll(
            phases,
            crate::server::step_clock::PollTime { wall_ns, cpu_ns },
            longest_item,
            this.merge,
        );
        // a long poll's usage, each figure's difference
        if let (true, Some(before), Some(after)) = (cpu_ns > 1_000_000, before, after) {
            let mut used = [0u64; 6];
            for (at, figure) in used.iter_mut().enumerate() {
                *figure = after[at].saturating_sub(before[at]);
            }
            // and under the steps of the item that held it, where one did (O214), the poll kept whole (O215)
            let time = crate::server::step_clock::PollTime { wall_ns, cpu_ns };
            crate::server::faults::count_long_merge_poll(phases, time, used, this.merge, longest_item, held);
        }
        polled
    }
}

/// The phase a compaction job is in and the phases its current poll ran in, read as each timed poll ends
/// ([O192](../../../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
///
/// A compactor's own, never a thread's: two tables' compactors on one shard interleave their polls.
#[derive(Debug, Default)]
struct PollPhases {
    /// The phase the job is in, its bit
    current: std::cell::Cell<u16>,
    /// The bits of every phase entered since the last poll ended
    touched: std::cell::Cell<u16>,
}

impl PollPhases {
    /// Enter a phase
    ///
    /// # Arguments
    ///
    /// * `phase` - The phase
    fn enter(&self, phase: crate::server::faults::MergePhase) {
        // the job is in it now, and the poll ran in it
        self.current.set(phase.bit());
        self.touched.set(self.touched.get() | phase.bit());
    }

    /// The phases the poll ending now ran in, the one it resumed in among them, and none kept for the next
    fn take(&self) -> u16 {
        // what it entered and where it began, then only where the next one begins
        let ran = self.touched.get() | self.current.get();
        self.touched.set(0);
        ran
    }
}

/// How long a merge's following of its partitions in its table's order index holds its core before it gives it up,
/// the index's own step ([Resolved #436](../../../../../../docs/src/appendix/resolved/order-index-follows-its-merges.md))
const ORDER_FOLLOW_STEP: Duration = Duration::from_micros(20);

/// What a declared table's merge learned of its partitions' entries, kept in buffers reused from job to job so a
/// job of thousands of partitions allocates nothing once warm (Resolved #436)
#[derive(Default)]
struct MergedOrder {
    /// The generation the job in progress puts its entries at and commits through, none for a job that keeps no index
    generation: Option<u64>,
    /// The encoding each partition the job read held before it, by partition: where it lies in `old_bytes`
    old: HashMap<u64, std::ops::Range<usize>>,
    /// Those encodings, back to back
    old_bytes: Vec<u8>,
    /// The entry each record the job writes holds: its partition, and where its encoding and its cover end in
    /// `new_bytes`, each beginning where the one before it ends
    new: Vec<(u64, usize, usize)>,
    /// Those encodings and covers, back to back
    new_bytes: Vec<u8>,
    /// Where an entry is encoded before it is kept
    encoding: Vec<u8>,
    /// Where its cover is encoded
    cover: Vec<u8>,
}

impl MergedOrder {
    /// Begin a job at a generation, nothing of another job's kept but the buffers' room
    ///
    /// # Arguments
    ///
    /// * `generation` - The job's generation
    fn begin(&mut self, generation: u64) {
        // the generation, and every buffer emptied
        self.generation = Some(generation);
        self.old.clear();
        self.old_bytes.clear();
        self.new.clear();
        self.new_bytes.clear();
    }

    /// Keep the entry a partition's old record holds, if it holds a live row
    ///
    /// # Arguments
    ///
    /// * `encoder` - The table's encoder of an archived record
    /// * `record` - The record, verified
    /// * `partition` - Its partition
    fn keep_old(&mut self, encoder: super::map::OrderEncodeFn, record: &[u8], partition: u64) {
        // encoded into the scratch, then kept where its encodings lie
        self.encoding.clear();
        self.cover.clear();
        if let Ok(true) = encoder(record, partition, &mut self.encoding, &mut self.cover) {
            let start = self.old_bytes.len();
            self.old_bytes.extend_from_slice(&self.encoding);
            self.old.insert(partition, start..self.old_bytes.len());
        }
    }

    /// Keep the entry a record the job writes holds, if it holds a live row
    ///
    /// # Arguments
    ///
    /// * `encoder` - The table's encoder of an archived record
    /// * `record` - The record
    /// * `partition` - Its partition
    fn keep_new(&mut self, encoder: super::map::OrderEncodeFn, record: &[u8], partition: u64) {
        // encoded into the scratch, then kept after the entries before it
        self.encoding.clear();
        self.cover.clear();
        if let Ok(true) = encoder(record, partition, &mut self.encoding, &mut self.cover) {
            self.new_bytes.extend_from_slice(&self.encoding);
            let encoding_end = self.new_bytes.len();
            self.new_bytes.extend_from_slice(&self.cover);
            self.new.push((partition, encoding_end, self.new_bytes.len()));
        }
    }
}

/// How many times an order index's commit is tried before its job fails for good
const ORDER_COMMIT_TRIES: u32 = 8;

/// How long the first retry of a failed order index commit waits, doubling each try after
const ORDER_COMMIT_BACKOFF: Duration = Duration::from_millis(50);

#[cfg_attr(feature = "hotpath", hotpath::measure_all)]
impl<T: IntentReadSupport<R>, R: PartitionKeySupport, S: ShoalDatabase>
    FileSystemCompactor<T, R, S>
{
    /// Create a new filesystem compactor
    #[instrument(name = "FileSystemCompactor::with_capacity", skip_all, err(Debug))]
    pub async fn with_capacity(
        table_name: S::TableNames,
        conf: &FileSystemTableConf,
        jobs_rx: AsyncReceiver<CompactionJob>,
        shard_local_tx: &AsyncSender<ServerMsg<S>>,
        map: &Arc<ArchiveMap>,
        capacity: usize,
    ) -> Result<Self, ServerError> {
        // compact any existing map data
        let map_writer = map.compact_map().await?;
        // the active archive is created by the first record written to it, not here
        let writer = None;
        // build a file system compactor
        let compactor = FileSystemCompactor {
            table_name,
            map: map.clone(),
            writer,
            map_writer,
            reported_corrupt: HashSet::new(),
            missing_archives: HashSet::new(),
            reported_lost: HashSet::new(),
            lost_gathered: HashSet::new(),
            installed: HashMap::new(),
            installing_boundary: None,
            changes: HashMap::with_capacity(capacity),
            loaded: HashMap::with_capacity(capacity),
            fragments: HashMap::new(),
            chains: Vec::new(),
            olds: HashMap::new(),
            pieces: HashMap::new(),
            piece_stats: RecoveryStats::default(),
            fragment_min_bytes: conf.throughput_sensitive.fragment_min_bytes,
            fragment_max_chain: conf.throughput_sensitive.fragment_max_chain,
            max_record_bytes: conf.throughput_sensitive.record_bound(),
            entries: Vec::with_capacity(capacity),
            stretch: FieldsStretch::default(),
            fields: HashMap::new(),
            removals: Vec::with_capacity(capacity),
            merged_order: MergedOrder::default(),
            staged: Vec::new(),
            jobs_rx: KeptReceiver::new(jobs_rx),
            backlog: VecDeque::new(),
            shard_local_tx: shard_local_tx.clone(),
            archive_path: conf.get_archive_path(R::name()),
            phases: JobPhases::default(),
            last_pass: None,
            pass_continues: false,
            pass_bytes: conf.throughput_sensitive.archive_pass_bytes as u64,
            pass_interval: conf.throughput_sensitive.archive_pass_interval.duration(),
            // held to 1..=99, so a pass neither copies every archive nor none
            pass_live_percent: u64::from(
                conf.throughput_sensitive
                    .archive_pass_live_percent
                    .clamp(1, 99),
            ),
            merged: HashMap::new(),
            poll_phases: Rc::new(PollPhases::default()),
            row_kind: PhantomData,
        };
        Ok(compactor)
    }

    /// End a job's writes: its records durable, then the map intents naming them, then those
    ///
    /// Everything a job writes to the map's intent log goes through here, so an intent is never
    /// on disk before its record ([Resolved #159](../../../../../docs/src/appendix/resolved/map-ahead-of-archive.md)).
    async fn sync_job(&mut self) -> Result<(), ServerError> {
        let started = Instant::now();
        // the records, then the intents that name them: the archive is synced once here, where
        // `write_staged` would sync it a second time with nothing written between
        // ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench))
        if let Some(writer) = self.writer.as_mut() {
            writer.sync().await?;
        }
        if !self.staged.is_empty() {
            self.map_writer.write_all(&self.staged).await?;
            self.staged.clear();
        }
        // and the intents durable before the map is repointed
        self.map_writer.sync().await?;
        self.phases.sync += started.elapsed();
        Ok(())
    }

    /// Read and sort this intent log by partition
    ///
    /// Returns whether this log ended on a damaged entry instead of a clean end of log,
    /// since a log we read nothing from is deleted either way and the two reasons it
    /// can be empty are worth telling apart.
    ///
    /// # Arguments
    ///
    /// * `path` - The path to the intent log to read
    #[instrument(name = "FileSystemCompactor::sort_intent_log", skip_all, err(Debug))]
    async fn sort_intent_log(&mut self, path: &PathBuf) -> Result<bool, ServerError>
    where
        for<'a> <T::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // create a reader for this intent log
        let mut reader = IntentLogReader::new(&path).await?;
        // read all of the intent from this intent log
        while let Some(read) = reader.next_buff().await? {
            // get the partition key for this intent
            let (partition_key, intent) = T::partition_key_and_intent(&read)?;
            // add this change to our changes vec
            let entry = self.changes.entry(partition_key).or_default();
            // add our change
            entry.push(intent);
            // and a step a record, as a segment's frames take (O192)
            crate::server::steps::merge_step().await;
        }
        // remember whether this reader stopped on damage before we drop it
        let truncated = reader.truncated;
        // close our reader
        reader.close().await?;
        Ok(truncated)
    }

    /// Load all of our partitions from disk
    #[instrument(
        name = "FileSystemCompactor::load_partitions_for_intents",
        skip_all,
        err(Debug)
    )]
    async fn load_partitions_for_intents(&mut self) -> Result<(), MergeReadFailure>
    where
        <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    {
        self.poll_phases.enter(MergePhase::Load);
        let started = Instant::now();
        // what the map holds for every partition with intents, looked up at once so each index
        // page is read once; a partition the map does not name is built from its intents alone
        let keys: Vec<u64> = self.changes.keys().copied().collect();
        self.olds = self.map.chains_of(&keys).await?;
        // the partitions this job can write as fragments leave the merge first
        self.split_fragments().await;
        // the chain of every partition still merged that the map names, but one whose first
        // intent replaces it whole: its fold holds the same partition whatever was read, so
        // its record is not read, and its old chain stays in `olds`, which its write hands the
        // map to retire ([O150](../../../../../../docs/src/appendix/optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole))
        let mut entries: Vec<ChainEntry> = Vec::with_capacity(self.changes.len());
        // whether this table keeps an order index its merge follows, read once (Resolved #436)
        let keeps_order = self.map.order().is_some();
        // the partitions in pieces whose batches are placed in the pieces they land in, each its old chain and
        // its batch's places, and every other read and rewritten whole: a declared table's and one that keeps
        // fields apart never are, whose entries and fields records describe a whole partition, and no
        // partition is while a test has them rewritten whole
        // ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
        let places_writes = T::CUTS_RECORDS
            && !keeps_order
            && !T::KEEPS_FIELDS_APART
            && !crate::server::faults::pieces_rewritten_whole();
        let mut placed: Vec<(ChainEntry, Vec<T::Place>)> = Vec::new();
        for (partition, intents) in &self.changes {
            // a step a partition (O192)
            crate::server::steps::merge_step().await;
            // a partition the map does not name has nothing to read
            let Some(chain) = self.olds.get(partition) else {
                continue;
            };
            // a partition its first intent replaces whole is never read, but a declared table's that the job
            // deletes: a live row's encoding is its key's, the same before and after, and only a delete can
            // take its entry away, which the merge removes by what the row was (Resolved #436)
            let declared_delete = keeps_order && intents.iter().any(T::deletes);
            if intents.first().is_some_and(T::replaces_whole) && !declared_delete {
                self.phases.skipped += 1;
                continue;
            }
            // a partition in pieces whose every intent names where it writes is placed in its pieces
            if places_writes && !chain.pieces.is_empty() {
                if let Some(places) = intents.iter().map(T::place_of).collect::<Option<Vec<_>>>() {
                    placed.push((chain.clone(), places));
                    continue;
                }
            }
            entries.push(chain.clone());
        }
        self.phases.loaded += (entries.len() + placed.len()) as u64;
        // read a few at a time: one direct read at a random offset after another, each waiting
        // its turn on a busy shard, held a Zen1 node's merges five to twenty seconds each, and
        // its compactor hundreds of jobs behind
        // ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench))
        let map = self.map.clone();
        let mut reads = futures::stream::iter(entries)
            .map(|chain| {
                let map = map.clone();
                async move {
                    // the base, then each piece and fragment after it, in the order a fold takes
                    // them (F133), a failure carrying the partition it was of
                    let key = chain.base.key;
                    let base = map.read_record(&chain.base).await.map_err(|error| (key, error))?;
                    let mut fragments = Vec::with_capacity(chain.pieces.len() + chain.fragments.len());
                    for record in chain.pieces.iter().chain(chain.fragments.iter()) {
                        fragments.push(map.read_record(record).await.map_err(|error| (key, error))?);
                    }
                    Ok::<_, (u64, ServerError)>((key, base, fragments))
                }
            })
            .buffer_unordered(MERGE_READS_IN_FLIGHT);
        // the partitions lost with an archive, every read drained so one try reports them all, and the
        // first such failure, which fails the merge once the rest are read (item 363)
        let mut lost = Vec::new();
        let mut missing = None;
        while let Some(read) = reads.next().await {
            // every record verified against its checksum as it is read
            let (partition, base, fragments) = match read {
                Ok(read) => read,
                Err((key, error @ ServerError::Shoal(ShoalError::ArchiveMissing { .. }))) => {
                    lost.push(key);
                    missing.get_or_insert(error);
                    continue;
                }
                Err((_, error)) => return Err(error.into()),
            };
            // a merge that lost a record fails whole, so what it read is not kept
            if missing.is_some() {
                continue;
            }
            // a declared table's entry the partition held, read from its base, whose key fields are its own
            if let Some(encoder) = self.map.order_encoder().filter(|_| keeps_order) {
                self.merged_order.keep_old(encoder, &base, partition);
            }
            // a partition its first intent replaces whole is folded from its intents alone, its record read
            // above for its entry only
            if self.changes.get(&partition).and_then(|intents| intents.first()).is_some_and(T::replaces_whole) {
                continue;
            }
            // load this partitions data
            let archived = <T as RkyvSupport>::access(&base)?;
            // deserialize this partition
            let mut deserialized = <T as RkyvSupport>::deserialize(archived)?;
            // and fold its pieces and its chain over it in one pass, so it is written whole, the chain
            // ends, and a partition in many records is walked once (item 474)
            let mut later = Vec::with_capacity(fragments.len());
            for fragment in &fragments {
                let archived = <T as RkyvSupport>::access(fragment)?;
                later.push(<T as RkyvSupport>::deserialize(archived)?);
            }
            deserialized.fold_all(later);
            // add this deserialized partition to our loaded partition map
            self.loaded.insert(partition, deserialized);
            // and a step a partition read, whose decode is the poll's work when its read did not wait (O192)
            crate::server::steps::merge_step().await;
        }
        // then the partitions placed in their pieces, every one read so one try names every partition lost
        self.load_in_pieces(placed, &mut lost, &mut missing).await?;
        self.phases.load += started.elapsed();
        // a record lost with its archive fails the merge, naming every partition it lost
        if let Some(error) = missing {
            return Err(MergeReadFailure { error, lost });
        }
        Ok(())
    }

    /// Read and merge the partitions in pieces whose batches are placed in the pieces they land in: each
    /// piece a write or a fragment lands in read, its fragments' rows and its batch applied to it and cut
    /// again, every other piece kept where it lies
    /// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
    ///
    /// Read and applied here rather than in the job's apply, since a partition whose rewritten pieces would
    /// not hold as a chain is read whole instead, and a read that fails here is tried again, as a merge's
    /// read is.
    ///
    /// # Arguments
    ///
    /// * `placed` - Each partition's old chain and where its batch writes
    /// * `lost` - The partitions lost with an archive, which a loss here adds to
    /// * `missing` - The first such loss, which fails the merge once every read is done
    #[instrument(name = "FileSystemCompactor::load_in_pieces", skip_all, err(Debug))]
    async fn load_in_pieces(
        &mut self,
        placed: Vec<(ChainEntry, Vec<T::Place>)>,
        lost: &mut Vec<u64>,
        missing: &mut Option<ServerError>,
    ) -> Result<(), MergeReadFailure> {
        // a few partitions at a time, as the merge reads its others
        let map = self.map.clone();
        let mut reads = futures::stream::iter(placed)
            .map(|(chain, places)| {
                let map = map.clone();
                async move {
                    let key = chain.base.key;
                    read_placed::<T, R>(&map, chain, places)
                        .await
                        .map_err(|error| (key, error))
                }
            })
            .buffer_unordered(MERGE_READS_IN_FLIGHT);
        while let Some(read) = reads.next().await {
            // a partition merged in pieces, or one its pieces cannot place a batch in, read whole
            let merged = match read {
                Ok(Placed::Whole { key, partition }) => {
                    // its batch is applied with the job's, to the whole partition
                    if missing.is_none() {
                        self.loaded.insert(key, partition);
                    }
                    continue;
                }
                Ok(Placed::Pieces(pieces)) if missing.is_none() => {
                    let key = pieces.key;
                    self.merge_placed(pieces).await.map_err(|error| (key, error))
                }
                // a merge that lost a record fails whole, so what it read is not kept
                Ok(Placed::Pieces(_)) => continue,
                Err(failure) => Err(failure),
            };
            match merged {
                Ok(()) => (),
                // a record lost with its archive, named with every other the merge reads
                Err((key, error @ ServerError::Shoal(ShoalError::ArchiveMissing { .. }))) => {
                    lost.push(key);
                    missing.get_or_insert(error);
                }
                Err((_, error)) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// Merge a partition in pieces its batch was placed in: every piece a write or a fragment lands in
    /// has its fragments' rows folded and its batch applied, and is cut again or dropped once empty, and
    /// the rest are kept where they lie
    /// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
    ///
    /// A piece holds the rows from its first sort key up to the next piece's, and every intent writes one
    /// row, a condition judging that row alone, so the batch applied piece by piece leaves the rows it
    /// leaves applied whole. A chain [`pieces_hold`] refuses is read whole instead, its pieces joined in
    /// order, and written whole as before.
    ///
    /// # Arguments
    ///
    /// * `placed` - The pieces its batch and its fragments land in, read
    #[instrument(name = "FileSystemCompactor::merge_placed", skip_all, err(Debug))]
    async fn merge_placed(&mut self, placed: PlacedPieces<T, T::Place>) -> Result<(), ServerError> {
        let PlacedPieces {
            key,
            chain,
            probed,
            touched,
            fragments,
        } = placed;
        // each piece a write or a fragment lands in, decoded
        let mut pieces: BTreeMap<usize, T> = BTreeMap::new();
        for (at, bytes) in touched {
            pieces.insert(at, T::decode(&bytes)?);
        }
        // the partition's live rows less those of the pieces it rewrites, as they lie before anything
        // lands in them, where its map keeps them and the chain had them; the rows they hold once
        // rewritten are added back below, so the kept pieces need never be read (O203)
        let mut rows = chain.rows.filter(|_| self.map.counts_rows());
        for piece in pieces.values() {
            rows = rows.zip(piece.live_rows()).and_then(|(rows, before)| rows.checked_sub(before));
        }
        // each fragment cut where the pieces it was read past begin, each part folded into the piece it
        // lands in, oldest first; a part landing in a piece nothing touched holds no row, by the search
        let cuts = probed.cuts();
        let mut later: BTreeMap<usize, Vec<T>> = BTreeMap::new();
        for fragment in fragments {
            for (part, rows) in fragment.split_at_places(&cuts).into_iter().enumerate() {
                let piece = probed.part_piece(part);
                if pieces.contains_key(&piece) {
                    later.entry(piece).or_default().push(rows);
                } else {
                    debug_assert!(rows.places().is_empty(), "a fragment's rows landed in piece {piece}, which nothing touched");
                }
            }
        }
        // the batch split by the pieces its writes land in, each piece's in the order they were committed
        let mut batches: BTreeMap<usize, Vec<T::Intent>> = BTreeMap::new();
        for intent in self.changes.remove(&key).unwrap_or_default() {
            let piece = T::place_of(&intent).map_or(0, |place| probed.piece_of(&place));
            batches.entry(piece).or_default().push(intent);
        }
        // each piece folded, its batch applied and cut again at the bound, or nothing once it holds no row
        let cap = self.map.base_records();
        let mut cut: BTreeMap<usize, Vec<rkyv::util::AlignedVec>> = BTreeMap::new();
        for (at, mut piece) in pieces {
            if let Some(later) = later.remove(&at) {
                piece.fold_all(later);
            }
            let batch = batches.remove(&at).unwrap_or_default();
            let records = match piece.apply_alone(key, batch, &mut self.piece_stats) {
                Some(piece) => {
                    // its rows once rewritten, added back
                    rows = rows.zip(piece.live_rows()).and_then(|(rows, after)| rows.checked_add(after));
                    piece.into_records(self.max_record_bytes, cap)?
                }
                None => Vec::new(),
            };
            cut.insert(at, records);
        }
        debug_assert!(batches.is_empty(), "every write landed in a piece that was read");
        // every record in its pieces' order: a piece kept where it lies, or what its rows were cut into
        let olds: Vec<ArchiveEntry> = chain.base_records().copied().collect();
        let mut slots: Vec<Slot<rkyv::util::AlignedVec>> = Vec::with_capacity(olds.len());
        for (at, entry) in olds.iter().enumerate() {
            match cut.remove(&at) {
                Some(records) => slots.extend(records.into_iter().map(Slot::New)),
                None => slots.push(Slot::Kept(*entry)),
            }
        }
        // a partition every piece of which was emptied is pruned
        if slots.is_empty() {
            self.removals.push(key);
            return Ok(());
        }
        // kept as these records if they hold as a chain
        if pieces_hold(&slots, self.max_record_bytes, cap) {
            self.pieces.insert(key, (slots, rows));
            return Ok(());
        }
        // or every piece joined in order and written whole, cut again evenly
        let mut joined = Vec::with_capacity(slots.len());
        for slot in &slots {
            joined.push(match slot {
                Slot::Kept(entry) => T::decode(&self.map.read_record(entry).await?)?,
                Slot::New(bytes) => T::decode(bytes)?,
            });
        }
        let mut partition = joined.remove(0);
        partition.fold_all(joined);
        self.loaded.insert(key, partition);
        Ok(())
    }

    /// Take the partitions this job can write as fragments out of its merge
    ///
    /// A partition is written as a fragment when its base record is at least
    /// `fragment_min_bytes`, its chain is shorter than `fragment_max_chain`, its fragments so far
    /// are under half its base, and its intents are ones a fragment carries. Everything else is
    /// read, folded and written whole, which ends its chain
    /// ([F61](../../../../../../docs/src/features/fragmented-partitions.md)).
    ///
    /// A base in pieces counts every piece as its base, a fragment is never larger than a record's
    /// bound, and a chain an index page could no longer hold with one more fragment is written
    /// whole instead ([F133](../../../../../../docs/src/features/bounded-records.md)).
    async fn split_fragments(&mut self) {
        // no chain is ever started when chains are turned off
        if self.fragment_max_chain == 0 {
            return;
        }
        // the partitions whose chain has room for one more fragment, judged a step a partition (O192)
        let mut eligible: Vec<u64> = Vec::new();
        for key in self.changes.keys() {
            crate::server::steps::merge_step().await;
            let fits = self.olds.get(key).is_some_and(|chain| {
                let fragment_bytes: usize = chain.fragments.iter().map(|fragment| fragment.size).sum();
                let base_bytes = chain.base_bytes();
                base_bytes >= self.fragment_min_bytes
                    && chain.fragments.len() < self.fragment_max_chain
                    && fragment_bytes.saturating_mul(2) < base_bytes
                    && super::index::chain_fits(&chain.pieces, chain.fragments.len() + 1, false)
            });
            if fits {
                eligible.push(*key);
            }
        }
        for key in eligible {
            // a step a fragment made
            crate::server::steps::merge_step().await;
            // a batch a fragment cannot carry goes back to the merge
            if let Some(intents) = self.changes.remove(&key) {
                match T::fragment(key, intents, self.max_record_bytes) {
                    Ok(fragment) => {
                        self.fragments.insert(key, fragment);
                    }
                    Err(intents) => {
                        self.changes.insert(key, intents);
                    }
                }
            }
        }
    }

    /// Apply our intents to our loaded partitions
    ///
    /// A compaction runs for the life of a shard rather than only at startup, so what
    /// it discards is reported here instead of in the summary a shard emits once it
    /// has finished starting.
    ///
    /// # Arguments
    ///
    /// * `loss` - What reading the log these intents came from already cost us
    #[instrument(name = "FileSystemCompactor::apply_intents", skip_all, err(Debug))]
    async fn apply_intents(&mut self, loss: TailLoss) -> Result<(), ServerError> {
        self.poll_phases.enter(MergePhase::Apply);
        // start this job with whatever reading its log already discarded, so the
        // summary below counts the records we never saw alongside the ones we could
        // not apply rather than reporting only half of what went missing
        let mut stats = RecoveryStats {
            truncated_logs: u64::from(loss != TailLoss::None),
            ..RecoveryStats::default()
        };
        // and with what the batches applied to partitions' pieces already discarded (O167)
        stats.merge(std::mem::take(&mut self.piece_stats));
        let started = Instant::now();
        // replay all intents over our partitions
        for (partition, intents) in self.changes.drain() {
            // a step a partition (O192)
            crate::server::steps::merge_step().await;
            // apply these intents to the correct partition
            if let ShouldPrune::Yes =
                T::apply_intents(&mut self.loaded, partition, intents, &mut stats)
            {
                // this partition should be pruned as it is empty
                self.loaded.remove(&partition);
                // this partition is not going to be rewritten, so its old archive entry
                // has to go too or the map keeps pointing at its pre-delete copy
                self.removals.push(partition);
            }
        }
        // say so loudly if this job could not apply everything it was given
        if !stats.is_clean() {
            event!(
                Level::WARN,
                msg = "Compaction discarded intents",
                orphaned_updates = stats.orphaned_updates,
                unreplayable_entries = stats.unreplayable_entries,
                truncated_logs = stats.truncated_logs,
                updates_after_delete = stats.updates_after_delete,
            );
        }
        self.phases.apply += started.elapsed();
        Ok(())
    }

    /// Write parititons to disk
    #[instrument(name = "FileSystemCompactor::write_partition", skip_all, err(Debug))]
    async fn write_partition(&mut self) -> Result<Vec<u64>, ServerError> {
        self.poll_phases.enter(MergePhase::Sort);
        // preallocate a vec to store the partition ids to mark as evictable
        let mut to_mark = Vec::with_capacity(1000);
        // get a copy of our active archive id
        let active_id = *self.map.active.borrow();
        // where the map stood when this pass began, for the fixture's crash point
        let (map_written_at_start, map_flushed_at_start) = (
            self.map_writer.current_pos(),
            self.map_writer.current_flushed_pos(),
        );
        let started = Instant::now();
        // every partition this job writes, whole or as a fragment, in one key order, so each
        // tablet's records of the job lie together in its archive and a page reads them in runs
        // ([F121](../../../../../../docs/src/features/merges-in-key-order.md)); a hash map's
        // order, which std seeds at random, spread them through the whole block. Each is taken
        // out of the job, so a large one is cut into its records without a copy of its rows
        // ([F133](../../../../../../docs/src/features/bounded-records.md))
        // A partition in pieces its batch was placed in is written as its records, those it kept named
        // where they lie (O167)
        // The keys are sorted in runs a step each, and each partition taken out only as it is written, since a sort of
        // every partition by value held the shard for milliseconds (O192)
        let mut order = KeyOrder::of(&self.loaded, &self.fragments, &self.pieces).await;
        // what this pass writes and keeps of partitions in pieces, counted for the job and the process
        let (mut kept, mut rewritten, mut bytes) = (0u64, 0u64, 0u64);
        // whether this job makes fields records beside the whole records it writes, read once (F155)
        let keeps_fields = T::KEEPS_FIELDS_APART && self.map.writes_fields();
        // and the encoder of the entries it follows its table's order index by, if the index is open (Resolved #436)
        let order_encoder = self.map.order_encoder().filter(|_| self.map.order().is_some());
        // write all of our compacted partitions to disk, each a whole partition or a fragment
        self.poll_phases.enter(MergePhase::Write);
        while let Some((key, kind)) = order.next() {
            // a step a partition written, whose serializing and buffered writes are the poll's work while the
            // writer's buffers have room (O192)
            crate::server::steps::merge_step().await;
            // taken out of the job as it is written
            let taken = match kind {
                WritingKind::Whole => self.loaded.remove(&key).map(Writing::Whole),
                WritingKind::Fragment => self.fragments.remove(&key).map(Writing::Fragment),
                WritingKind::Pieces => self.pieces.remove(&key).map(|(slots, rows)| Writing::Pieces(slots, rows)),
            };
            // every key was gathered from its map once, and only this loop takes it out
            let Some(writing) = taken else {
                debug_assert!(false, "partition {key} was gathered from a map that no longer holds it");
                continue;
            };
            let partition = match writing {
                Writing::Whole(partition) => partition,
                Writing::Fragment(partition) => {
                self.phases.fragments += 1;
                // the chain as the map had it when the job began, its pieces kept and its fields record
                // dropped, since a fields record describes a base with nothing over it (F155); the
                // compactor is the only writer of this map
                let Some(mut chain) = self.olds.get(&key).cloned().map(|chain| chain.with_fields(None)) else {
                    // a partition the map lost since the split cannot take a fragment over nothing
                    return Err(ServerError::GlommioGeneric(format!(
                        "partition {key} lost its archive entry between a merge's split and its write"
                    )));
                };
                let archived = rkyv::to_bytes::<_>(&partition)?;
                let offset = write_record(
                    active_writer(&mut self.writer, &self.map).await?,
                    archived.as_slice(),
                )
                .await?;
                chain.fragments.push(ArchiveEntry {
                    key,
                    archive: active_id,
                    offset,
                    size: archived.len(),
                });
                bytes += archived.len() as u64;
                // the whole chain is the intent, so a replay of it lands on the same chain
                stage_intent(&mut self.staged, &MapIntent::of_chain(&chain))?;
                bound_staged(&mut self.writer, &mut self.map_writer, &mut self.staged).await?;
                self.chains.push(chain);
                to_mark.push(key);
                continue;
                }
                Writing::Pieces(slots, rows) => {
                    self.phases.written += 1;
                    // the pieces it kept named where they lie and the rest written back to back, each new
                    // record of its size, its checksum and its bytes
                    let held = slots.iter().filter(|slot| matches!(slot, Slot::Kept(_))).count() as u64;
                    let old = self.olds.get(&key).map_or(0, |chain| 1 + chain.pieces.len() as u64);
                    kept += held;
                    rewritten += old.saturating_sub(held);
                    bytes += slots
                        .iter()
                        .filter(|slot| matches!(slot, Slot::New(_)))
                        .map(|slot| slot.size() as u64)
                        .sum::<u64>();
                    let chain = write_slots(
                        &mut self.writer,
                        &self.map,
                        &mut self.map_writer,
                        &mut self.staged,
                        active_id,
                        key,
                        &slots,
                        rows,
                    )
                    .await?;
                    // one record left is an entry, more a chain of pieces, as a whole partition's are
                    if chain.pieces.is_empty() {
                        self.entries.push((key, chain.base, chain.rows));
                    } else {
                        self.phases.pieces += chain.pieces.len() as u64;
                        self.chains.push(chain);
                    }
                    to_mark.push(key);
                    continue;
                }
            };
            self.phases.written += 1;
            // a partition in pieces rewritten whole rewrote every piece (O167)
            if let Some(old) = self.olds.get(&key).filter(|chain| !chain.pieces.is_empty()) {
                rewritten += 1 + old.pieces.len() as u64;
            }
            // a row that keeps bytes apart has its fields record made before its whole record takes
            // the partition (F155)
            let fields = if keeps_fields {
                partition.fields_record()?
            } else {
                None
            };
            // its live rows, counted where its map keeps them, before it is cut into its records (O203)
            let rows = if self.map.counts_rows() { partition.live_rows() } else { None };
            // serialize this partition as the records it is written in: one, or a base and the
            // pieces a large sorted one's rows continue in, each at most a record's bound
            let records = partition.into_records(self.max_record_bytes, self.map.base_records())?;
            bytes += records.iter().map(|record| record.len() as u64).sum::<u64>();
            // a declared table's entry the record holds, live or none (Resolved #436)
            if let (Some(encoder), Some(record)) = (order_encoder, records.first()) {
                self.merged_order.keep_new(encoder, record, key);
            }
            // written back to back, each a record of its size, its checksum and its bytes, and
            // the intent naming them staged for the intent log once they are durable
            let chain = write_records(
                &mut self.writer,
                &self.map,
                &mut self.map_writer,
                &mut self.staged,
                active_id,
                key,
                &records,
                rows,
            )
            .await?;
            // a whole record is set as an entry, a partition in pieces as its chain
            if chain.pieces.is_empty() {
                // its fields record, kept when it is at most half the whole one, waits for the
                // stretch after the job's whole records, written early once the job holds enough
                if let Some(fields) = fields_worth_keeping(fields, chain.base.size) {
                    self.stretch.push(chain.base, fields);
                    if self.stretch.is_full() {
                        self.flush_fields(active_id).await?;
                    }
                }
                self.entries.push((key, chain.base, chain.rows));
            } else {
                self.phases.pieces += chain.pieces.len() as u64;
                self.chains.push(chain);
            }
            // add this partition to the list of partitions we want to mark
            // as potentially evictable
            to_mark.push(key);
            // the fixture dies here once a whole buffer of this pass's map is on disk
            if crate::server::replication::install::crash_point::armed()
                == crate::server::replication::install::CrashPoint::MidCompaction
                && self.map_writer.current_pos() - map_written_at_start >= 128 << 10
            {
                // the buffer was handed to a write in the background; let it land first
                while self.map_writer.current_flushed_pos() <= map_flushed_at_start {
                    glommio::timer::sleep(Duration::from_millis(1)).await;
                }
                crate::server::replication::install::crash_point::hit(
                    crate::server::replication::install::CrashPoint::MidCompaction,
                );
            }
        }
        // the job's fields records after its whole records, so a listing reads them together (F155)
        self.flush_fields(active_id).await?;
        // or here, every record written and nothing synced, if it never did
        crate::server::replication::install::crash_point::hit(
            crate::server::replication::install::CrashPoint::MidCompaction,
        );
        // log the removal of every partition we pruned
        for key in &self.removals {
            // write this removal to our map intent log
            stage_map_intent!(self.staged, MapIntent::Remove(*key), Remove);
            // a pruned partitions tombstone can be evicted once this removal lands
            to_mark.push(*key);
        }
        // the partitions we just wrote were taken out of the job above, so the next job starts
        // from their archive copies instead of rewriting every partition this compactor has
        // ever loaded
        self.phases.write += started.elapsed();
        // a declared table's index made to follow what this job merged, and committed before any of its
        // archives can be seen: an index ahead of its archives is one a replay leaves as it is, and one
        // behind them is one a replay cannot mend (Resolved #436)
        self.poll_phases.enter(MergePhase::Order);
        self.commit_merged_order().await?;
        // flush our current writers
        self.poll_phases.enter(MergePhase::Sync);
        self.sync_job().await?;
        // add the archive entries for the data we just synced, each over what the map held and each
        // with the fields record the job wrote beside it (F155)
        self.poll_phases.enter(MergePhase::Repoint);
        repoint_whole(&self.map, &mut self.entries, &mut self.fields, &self.olds, true).await;
        // the fixture dies here, its archives synced and its map repointed, its job not yet done (Resolved #436)
        crate::server::replication::install::crash_point::hit(
            crate::server::replication::install::CrashPoint::MergeSynced,
        );
        // and the chains a fragment was appended to, and the partitions written in pieces, a step each
        for chain in self.chains.drain(..) {
            crate::server::steps::merge_step().await;
            let old = self.olds.get(&chain.base.key);
            self.map.set_chain(chain, old);
        }
        // drop the archive entries for the partitions we pruned
        for id in self.removals.drain(..) {
            crate::server::steps::merge_step().await;
            // this partition no longer has data in any archive
            self.map.remove_partition(id, self.olds.get(&id));
        }
        // the job's olds are what the map held before it, and it holds what the job wrote now
        self.olds.clear();
        // flush the map's delta into a run if it is due, and begin its log again if that is
        self.poll_phases.enter(MergePhase::Settle);
        self.settle_map().await?;
        // what it kept, rewrote and wrote, for the job's report and the process's figures (O167)
        self.phases.kept += kept;
        self.phases.rewritten += rewritten;
        self.phases.bytes += bytes;
        crate::server::faults::count_merge(kept, rewritten, bytes);
        Ok(to_mark)
    }

    /// Write the fields records a job holds, in the order their bases were written, and stage each
    /// partition's chain with its fields record behind them
    /// ([F155](../../../../../../docs/src/features/listing-fields-apart.md))
    ///
    /// A chain's `Fields` intent is staged after its base's own `Entry`, so a crash between the two
    /// leaves the base alone, which a listing reads whole.
    ///
    /// # Arguments
    ///
    /// * `active` - The active archive the records are written to
    async fn flush_fields(&mut self, active: Uuid) -> Result<(), ServerError> {
        for (base, record) in self.stretch.take() {
            // a step a fields record (O192)
            crate::server::steps::merge_step().await;
            // the fields record, a record of its own in the active archive
            let offset = write_record(active_writer(&mut self.writer, &self.map).await?, &record).await?;
            let fields = ArchiveEntry {
                key: base.key,
                archive: active,
                offset,
                size: record.len(),
            };
            // its chain staged for the log once the records are durable, and kept for the repoint
            let chain = ChainEntry::single(base).with_fields(Some(fields));
            stage_intent(&mut self.staged, &MapIntent::of_chain(&chain))?;
            bound_staged(&mut self.writer, &mut self.map_writer, &mut self.staged).await?;
            self.fields.insert(base.key, fields);
            self.phases.fields += 1;
        }
        Ok(())
    }

    /// Flush the map's delta into a run once it is due, and begin its intent log again once that is
    ///
    /// A flush commits the delta into the map's runs and writes nothing but the map's own
    /// directory. The intent log is kept until it passes its own bound, since replaying it over
    /// the runs it was flushed into changes nothing; deleting and recreating it on every flush
    /// would make every flush depend on the archive directory the log lives in, and a failure
    /// there ends the compactor ([F76](../../../../../../docs/src/features/paged-archive-map.md)).
    async fn settle_map(&mut self) -> Result<(), ServerError> {
        let started = Instant::now();
        if self.map.rotate_due(self.map_writer.current_flushed_pos()) {
            // the log has grown past its bound: commit, and begin it again
            self.map_writer.close().await?;
            // the log closed, a mark for a measurement's timed poll (O214)
            crate::server::steps::mark_step();
            self.map_writer = self.map.compact_map().await?;
            self.phases.fold += started.elapsed();
        } else if self.map.flush_due() {
            // the delta is at its cap: commit it into a run, the log kept as it is
            self.map.commit().await?;
            self.phases.fold += started.elapsed();
        }
        Ok(())
    }

    /// Tell our shard to mark these partitions as evictable
    async fn send_mark_evictables(
        &mut self,
        generation: u64,
        partitions: Vec<u64>,
    ) -> Result<(), ServerError> {
        self.poll_phases.enter(MergePhase::Report);
        // build our message to mark these these nodes as evictable
        let msg = ServerMsg::MarkEvictable {
            generation,
            table: self.table_name,
            partitions,
            // no query waits on a compaction's marking, which waits where it always did (Resolved #546)
            behind: crate::shared::levels::LatencyLevel::Standard,
        };
        // send our mark evictable shard message
        self.shard_local_tx.send(msg).await?;
        Ok(())
    }

    /// Fold intent logs into the archives and stop, for a rehome
    ///
    /// Each log is compacted exactly as a job would compact it - read, applied over the
    /// archived partitions, written as records, its map entries synced, the log deleted - and
    /// then the compactor shuts down, leaving the shard's data all archives and map. The
    /// evictable marks it sends go to a channel nothing reads, since no table is resident
    /// ([F47](../../../../../docs/src/features/local-rehome.md)). Returns how many partitions
    /// were written.
    ///
    /// # Arguments
    ///
    /// * `logs` - The intent logs, oldest generation first, the active log last
    #[instrument(name = "FileSystemCompactor::fold", skip_all, err(Debug))]
    pub(crate) async fn fold(mut self, logs: Vec<PathBuf>) -> Result<u64, ServerError>
    where
        <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
        for<'a> <T::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // every log in the order it was written, each folded whole before the next
        let mut folded = 0u64;
        for (generation, path) in logs.into_iter().enumerate() {
            // the generation is only what the evictable mark carries, and nothing reads it here
            folded += self
                .compact_intent(path, generation as u64 + 1)
                .await
                .map_err(JobFailure::into_error)?;
        }
        // leave the map and the archives consistent on disk
        self.shutdown().await?;
        Ok(folded)
    }

    /// Compact an intent log down
    ///
    /// Returns how many partitions were written.
    ///
    /// # Arguments
    ///
    /// * `path` - The path to the intent log to compact
    #[instrument(name = "FileSystemCompactor::compact_intent", skip_all, err(Debug))]
    async fn compact_intent(&mut self, path: PathBuf, generation: u64) -> Result<u64, JobFailure>
    where
        <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
        for<'a> <T::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // the generation a declared table's merged entries are put and committed at, and nothing left of
        // another job's (Resolved #436)
        self.merged_order.begin(generation);
        // read and sort this intent log, which writes nothing and so can be tried again
        let truncated = self
            .sort_intent_log(&path)
            .await
            .map_err(JobFailure::Retry)?;
        // work out what deleting this log is about to cost us before we touch it
        let loss = classify_tail(truncated, !self.changes.is_empty());
        // check if we have any compacted partitions to write
        let partitions = if self.changes.is_empty() {
            // this log had nothing to compact so there is nothing to write
            Vec::default()
        } else {
            // load any existing partitions from disk, still writing nothing
            self.load_partitions_for_intents()
                .await
                .map_err(|failure| JobFailure::Retry(failure.error))?;
            // the active archive is created here if nothing has been written to it yet, so an
            // archive that cannot be created fails the job before it wrote anything
            active_writer(&mut self.writer, &self.map)
                .await
                .map_err(JobFailure::Retry)?;
            // apply the new intents to our loaded partitions
            self.apply_intents(loss).await.map_err(JobFailure::Fatal)?;
            // write our compacted partitions to disk, past which nothing can be tried again
            self.write_partition().await.map_err(JobFailure::Fatal)?
        };
        // say what this log cost us, on both paths - an empty log is the ordinary
        // result of rotating a table nobody wrote to, and a damaged one is not
        match loss {
            // this log was read to its end, so there is nothing to report
            TailLoss::None => (),
            // we could not read a single record out of this log before deleting it
            TailLoss::Whole => event!(
                Level::WARN,
                msg = "Discarding an intent log we could read no entries from",
                path = path.to_str(),
            ),
            // we compacted what we could read and the rest goes with the file
            TailLoss::Tail => event!(
                Level::WARN,
                msg = "Discarding the unreadable tail of an intent log we compacted",
                path = path.to_str(),
            ),
        }
        // the order index's entries of this log and every one before it, before the log that
        // holds their writes is removed (F164); a fold of logs numbers them by position, and its
        // map has no index
        self.commit_order(super::order_index::Through::Generation(generation))
            .await?;
        // delete our no longer needed inactive intent log, which is safe for both arms
        // above: write_partition syncs everything it wrote before returning, and a log
        // we compacted nothing from has nothing left to make durable
        glommio::io::remove(path)
            .await
            .map_err(|error| JobFailure::Fatal(error.into()))?;
        // how many partitions this log wrote, for a fold's count
        let written = u64::try_from(partitions.len()).unwrap_or(u64::MAX);
        // tell our shard this generation is now durable even if it was empty, since
        // that is what tells our table how far its data has been compacted
        self.send_mark_evictables(generation, partitions)
            .await
            .map_err(JobFailure::Fatal)?;
        Ok(written)
    }

    /// Merge this table's frames of a sealed WAL segment into its archives
    ///
    /// The cluster node's compaction ([F40](../../../../../docs/src/features/replication.md)):
    /// the shard names exactly the frames that are this table's and still live, in log order per
    /// group, and they are read at those offsets and nowhere else. The merge is the intent log's
    /// unchanged. The file is left where it is - the shard deletes a segment once every group in
    /// it has purged past it - and the shard is told the segment is compacted for this table, so
    /// its groups' checkpoints can move.
    ///
    /// # Arguments
    ///
    /// * `path` - The segment
    /// * `generation` - Its generation
    /// * `frames` - This table's frames in it, as (offset, length), shared with the job's original,
    ///   which a retry runs again, and let go here on the shard's thread (O222)
    /// * `positions` - The last entry of each group with frames in the job
    #[instrument(name = "FileSystemCompactor::compact_segment", skip_all, err(Debug))]
    async fn compact_segment(
        &mut self,
        path: PathBuf,
        generation: u64,
        frames: crate::server::wal::kept::HandedFrames,
        positions: Vec<(GroupId, WalLogId)>,
    ) -> Result<(), JobFailure>
    where
        <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
        for<'a> <T::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // the generation a declared table's merged entries are put and committed at, and nothing left of
        // another job's (Resolved #436)
        self.merged_order.begin(generation);
        let started = Instant::now();
        self.phases.frames = frames.len() as u64;
        // a merge a test failed fails as an unreadable segment's does, before reading anything
        if crate::server::faults::fail_this_merge() {
            return Err(JobFailure::Retry(ServerError::GlommioGeneric(format!(
                "a test failed the merge of segment {generation}"
            ))));
        }
        // read every frame named, and sort its command's intent under its partition
        if !frames.is_empty() {
            // reading the segment writes nothing, so a failure here is tried again
            let file = BufferedFile::open(&path)
                .await
                .map_err(|error| JobFailure::Retry(error.into()))?;
            // every frame this table has in the segment, read in spans of consecutive frames: a read
            // per frame, eighteen thousand of them from a segment out of the page cache, held a Zen1
            // node's merge for up to twenty-three seconds
            // ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)),
            // and one read of the whole segment had its kernel copy 40 MiB inside one poll, since a buffered
            // read is submitted as it is asked: a span of at most SEGMENT_SPAN is a step's copy (O192)
            let mut first = 0;
            while first < frames.len() {
                let (start, end, past) = frame_span(&frames, first);
                let span = file
                    .read_at(start, (end - start) as usize)
                    .await
                    .map_err(|error| JobFailure::Retry(error.into()))?;
                // a span shorter than the frames it covers is a segment shorter than its index says
                if (span.len() as u64) < end - start {
                    return Err(JobFailure::Retry(ServerError::GlommioGeneric(format!(
                        "{} held {} bytes from {start} where its frames need {}",
                        path.display(),
                        span.len(),
                        end - start
                    ))));
                }
                let spanned = &frames[first..past];
                first = past;
                for frame in spanned {
                    // a step a frame, so a segment's tens of thousands of frames are decoded a goal at a time (O192)
                    crate::server::steps::merge_step().await;
                    // a frame a repair install has replaced since this job was built is not merged
                    // over it: the install's rows are newer ([Resolved #166](../../../../../../docs/src/appendix/resolved/segment-compaction-corrupt-loop.md))
                    if self
                        .installed
                        .get(&frame.group)
                        .is_some_and(|boundary| frame.index <= *boundary)
                    {
                        continue;
                    }
                    let (offset, len) = (&frame.offset, &frame.len);
                    // this frame's bytes within the span
                    let at = (offset - start) as usize;
                    let read = &span[at..at + *len as usize];
                    // a frame that is not a whole command is a shard bug, not a torn log: the shard
                    // named it from an index it built from whole frames
                    let Some(command) = crate::server::wal::frame::command_of(read) else {
                        return Err(JobFailure::Fatal(ServerError::GlommioGeneric(format!(
                            "the frame at {}:{offset} named for compaction is not a command",
                            path.display()
                        ))));
                    };
                    // a scrub or a placement command carries no intent; the WAL's index never names
                    // one for compaction, and one that reached here is skipped rather than decoded
                    if command.is_group_command() {
                        continue;
                    }
                    let (partition_key, intent) = T::partition_key_and_intent_checked(&command.payload)
                        .map_err(JobFailure::Fatal)?;
                    self.changes.entry(partition_key).or_default().push(intent);
                }
            }
            file.close()
                .await
                .map_err(|error| JobFailure::Retry(error.into()))?;
        }
        self.phases.read += started.elapsed();
        // merge what was read the way an intent log is merged; a resolved segment is whole by
        // construction, so nothing was lost reading it
        let partitions = if self.changes.is_empty() {
            Vec::default()
        } else {
            // still writing nothing, so this too can be tried again; a partition whose record
            // failed its checksum cannot be merged onto until its copy is repaired, which it is
            // asked for once, and the job waits for the repair's install
            // ([Resolved #166](../../../../../../docs/src/appendix/resolved/segment-compaction-corrupt-loop.md))
            if let Err(failure) = self.load_partitions_for_intents().await {
                match &failure.error {
                    ServerError::Shoal(ShoalError::CorruptArchive { partition_id, .. }) => {
                        self.report_corrupt(*partition_id, true).await;
                    }
                    // a partition whose record is lost with its archive cannot be merged onto
                    // either: its copy is quarantined as unreadable and repaired from a peer, and
                    // the job waits for the install as a corrupt record's does
                    // ([Resolved #363](../../../../../../docs/src/appendix/resolved/lost-archive-repaired.md))
                    ServerError::Shoal(ShoalError::ArchiveMissing { archive, path }) => {
                        self.note_missing(*archive, path);
                        self.report_lost(failure.lost.iter().copied()).await;
                    }
                    _ => {}
                }
                return Err(JobFailure::Retry(failure.error));
            }
            // the active archive is created here if nothing has been written to it yet, so an
            // archive that cannot be created fails the job before it wrote anything
            active_writer(&mut self.writer, &self.map)
                .await
                .map_err(JobFailure::Retry)?;
            // past here something is written, and a failure ends the compactor
            self.apply_intents(TailLoss::None)
                .await
                .map_err(JobFailure::Fatal)?;
            self.write_partition().await.map_err(JobFailure::Fatal)?
        };
        // the archives now hold the effect of every frame through these positions
        for (group, last) in positions {
            let entry = self.merged.entry(group).or_insert_with(|| last.clone());
            if last.index >= entry.index {
                *entry = last;
            }
        }
        // the order index's entries of this generation and every one before it, now that its
        // archives hold their rows, and before anything is marked evictable (F164)
        self.commit_order(super::order_index::Through::Generation(generation))
            .await?;
        // the table hears the generation is compacted, then the shard hears this table is done
        self.send_mark_evictables(generation, partitions)
            .await
            .map_err(JobFailure::Fatal)?;
        self.shard_local_tx
            .send(ServerMsg::SegmentCompacted {
                table: self.table_name,
                generation,
            })
            .await
            .map_err(|error| JobFailure::Fatal(error.into()))?;
        Ok(())
    }

    /// Cut a snapshot of one group's tablets from the archives as they stand now
    ///
    /// Between two jobs the archive map is a consistent state: every frame through the merged
    /// positions and nothing after, since this task is the only writer of archives. The
    /// boundary is the highest position merged for the group, or the loop's checkpoint when
    /// that is higher: a compactor that merged nothing of the group since the process started,
    /// or a group whose later segments held nothing to merge. The loop moves a table's
    /// checkpoints only once every earlier segment of it is merged, so the archives hold
    /// everything through the checkpoint whichever it is
    /// ([Resolved #260](../../../../../docs/src/appendix/resolved/checkpoint-in-segment-order.md)).
    /// Every partition of the group's tablets the map names is read at its
    /// archive offset and written as a record; the trailer is the group's remembered requests
    /// applied at or below the boundary ([F43](../../../../../docs/src/features/node-recovery.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `table_fingerprint` - The table's own fingerprint, for the manifest
    /// * `tablets` - The tablets the group serves
    /// * `at_least` - The loop's checkpoint for the group
    /// * `memberships` - Every membership the cut could be as of, oldest first
    /// * `retries` - Every remembered request of the group
    /// * `placement` - The placement state as of the checkpoint and every change since
    /// * `expired_before` - The newest time-ordered identity the group has forgotten
    /// * `provenance` - Where the cut is made and which file format it is written in
    /// * `dir` - The directory the file goes in
    #[allow(clippy::too_many_arguments)]
    #[instrument(name = "FileSystemCompactor::cut_snapshot", skip_all, err(Debug))]
    async fn cut_snapshot(
        &mut self,
        group: GroupId,
        table_fingerprint: u64,
        tablets: Vec<u16>,
        at_least: Option<WalLogId>,
        memberships: Vec<
            openraft::type_config::alias::StoredMembershipOf<
                crate::server::replication::DataConfig,
            >,
        >,
        retries: Vec<(
            crate::shared::protocol::peer::RequestId,
            crate::server::replication::Remembered,
        )>,
        placement: crate::shared::placement_state::PlacementHistory,
        expired_before: u64,
        provenance: SnapshotProvenance,
        dir: PathBuf,
    ) -> Result<(), ServerError> {
        let outcome = self
            .cut_snapshot_file(
                group,
                table_fingerprint,
                tablets,
                at_least,
                memberships,
                retries,
                placement,
                expired_before,
                provenance,
                dir,
            )
            .await
            .map_err(|error| format!("{error:?}"));
        // the shard hears what was built, or why nothing was
        self.shard_local_tx
            .send(ServerMsg::SnapshotBuilt { group, outcome })
            .await?;
        Ok(())
    }

    /// Write a cut's records to its file, read a run at a time with several runs in flight, each in
    /// the order the records are given
    ///
    /// One read per record at a random offset took minutes for a group of 146,000 partitions on a
    /// loaded lab node (O70), and a read per record in any order took a Zen1 host 5 to 8 s a set on a
    /// device busy flushing (O78). A partition in pieces is given as its records in sort order, which
    /// a run keeps, since it never reaches back to an earlier offset (O166).
    ///
    /// # Arguments
    ///
    /// * `writer` - The file being cut
    /// * `entries` - The records, each under the key the file names it by
    async fn write_cut_records(
        &mut self,
        writer: &mut SnapshotWriter,
        entries: &[ArchiveEntry],
    ) -> Result<(), ServerError> {
        let map = self.map.clone();
        let runs = cut_runs(entries);
        let mut reads = futures::stream::iter(runs)
            .map(|run| {
                let map = map.clone();
                async move {
                    // the run's archive, released whether or not the read worked, the
                    // read's own failure the one reported; an archive that is gone fails with the
                    // run's keys, which `ArchiveMissing` does not name (item 363)
                    let archive = match map.get_archive(&run[0].archive).await {
                        Ok(archive) => archive,
                        Err(error) => {
                            return Err((run.iter().map(|entry| entry.key).collect(), error))
                        }
                    };
                    let read = map.read_run_from(&archive, run).await;
                    let released = archive.release().await;
                    let read = read.map_err(|error| (Vec::new(), error))?;
                    released.map_err(|error| (Vec::new(), error))?;
                    Ok::<_, (Vec<u64>, ServerError)>(read)
                }
            })
            .buffered(CUT_READS_IN_FLIGHT);
        while let Some(read) = reads.next().await {
            // every record verified against its checksum as it is read; a corrupt one fails the
            // cut, since a copy's corruption is never a source, and quarantines the copy as a
            // read that met it would. A backup's cut on the lab found four such records nothing
            // had read, and nothing said so
            // ([Resolved #165](../../../../../../docs/src/appendix/resolved/corrupt-record-compaction-loop.md)).
            // A run whose archive is gone fails it too, and its copy, short of those records, is
            // quarantined as unreadable and hands its lead on to be repaired
            // ([Resolved #363](../../../../../../docs/src/appendix/resolved/lost-archive-repaired.md))
            let records = match read {
                Ok(records) => records,
                Err((keys, error)) => {
                    match &error {
                        ServerError::Shoal(ShoalError::CorruptArchive { partition_id, .. }) => {
                            self.report_corrupt(*partition_id, false).await;
                        }
                        ServerError::Shoal(ShoalError::ArchiveMissing { archive, path }) => {
                            self.note_missing(*archive, path);
                            self.report_lost(keys).await;
                        }
                        _ => {}
                    }
                    return Err(error);
                }
            };
            for (key, read) in records {
                writer.record(key, &read).await?;
            }
        }
        Ok(())
    }

    /// The cut itself, apart from telling the shard about it
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `table_fingerprint` - The table's own fingerprint
    /// * `tablets` - The tablets the group serves
    /// * `at_least` - The loop's checkpoint for the group
    /// * `memberships` - Every membership the cut could be as of, oldest first
    /// * `retries` - Every remembered request of the group
    /// * `placement` - The placement state as of the checkpoint and every change since
    /// * `expired_before` - The newest time-ordered identity the group has forgotten
    /// * `provenance` - Where the cut is made and which file format it is written in
    /// * `dir` - The directory the file goes in
    #[allow(clippy::too_many_arguments)]
    async fn cut_snapshot_file(
        &mut self,
        group: GroupId,
        table_fingerprint: u64,
        tablets: Vec<u16>,
        at_least: Option<WalLogId>,
        memberships: Vec<
            openraft::type_config::alias::StoredMembershipOf<
                crate::server::replication::DataConfig,
            >,
        >,
        retries: Vec<(
            crate::shared::protocol::peer::RequestId,
            crate::server::replication::Remembered,
        )>,
        placement: crate::shared::placement_state::PlacementHistory,
        expired_before: u64,
        provenance: SnapshotProvenance,
        dir: PathBuf,
    ) -> Result<(PathBuf, SnapshotManifest), ServerError> {
        // the boundary: what was merged here, or the loop's checkpoint if that is further
        let boundary = match (self.merged.get(&group).cloned(), at_least) {
            (Some(merged), Some(point)) if point.index > merged.index => point,
            (Some(merged), _) => merged,
            (None, Some(point)) => point,
            (None, None) => {
                return Err(ServerError::GlommioGeneric(format!(
                    "group {group} has no boundary to cut a snapshot at: nothing merged and no checkpoint"
                )));
            }
        };
        // every partition of the group's tablets the map names, scanned from the index as it
        // stands between two jobs; a chained partition is folded and sent whole, so the file and its
        // install know no chains, and the rest are read a run at a time
        // ([F61](../../../../../../docs/src/features/fragmented-partitions.md)). A partition in pieces
        // with nothing over it goes as its records, its base and each piece in sort order, once the
        // file format carries them (O166); before it, it is folded too
        // ([F133](../../../../../../docs/src/features/bounded-records.md))
        let carries_pieces = provenance.file_version >= snapshot::SNAPSHOT_VERSION_4;
        let mut entries: Vec<ArchiveEntry> = Vec::new();
        let mut pieced: Vec<ArchiveEntry> = Vec::new();
        let mut chained: Vec<ChainEntry> = Vec::new();
        let mut scan = self.map.scan_tablets(&tablets);
        while let Some((_, chain)) = scan.next().await? {
            if chain.is_single() {
                entries.push(chain.base);
            } else if carries_pieces && chain.fragments.is_empty() {
                // each record under the partition's own key, as the file names them
                let key = chain.base.key;
                pieced.extend(chain.base_records().map(|entry| ArchiveEntry { key, ..*entry }));
            } else {
                chained.push(chain);
            }
        }
        drop(scan);
        // in the order they sit on disk so neighbouring records are read together; two cuts of
        // one state are one file while the archives do not move between them (O78)
        let records = entries.len() + pieced.len() + chained.len();
        entries.sort_by_key(|entry| (entry.archive, entry.offset));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join(snapshot::snapshot_name(group, boundary.index));
        let table = self.table_name.table_id();
        // the header at the file format the cluster has activated
        // ([F48](../../../../../docs/src/features/rolling-compatibility.md))
        let header = provenance.header(table, group, boundary.index, records as u64, table_fingerprint);
        let mut writer = SnapshotWriter::create(&path, header).await?;
        event!(Level::INFO, msg = "cutting a snapshot", group = %group, boundary = boundary.index, records, pieced = pieced.len(), chained = chained.len());
        // the whole records a run at a time, in disk order, then each partition in pieces's records
        // in its own order, which its records were written in and a run never reorders
        self.write_cut_records(&mut writer, &entries).await?;
        self.write_cut_records(&mut writer, &pieced).await?;
        // then every chained partition, folded into one
        for chain in &chained {
            let read = match self.map.read_chain(chain).await {
                Ok(read) => read,
                Err(error) => {
                    match &error {
                        ServerError::Shoal(ShoalError::CorruptArchive { partition_id, .. }) => {
                            self.report_corrupt(*partition_id, false).await;
                        }
                        // a chain with a record in a lost archive, as a run's (item 363)
                        ServerError::Shoal(ShoalError::ArchiveMissing { archive, path }) => {
                            self.note_missing(*archive, path);
                            self.report_lost([chain.base.key]).await;
                        }
                        _ => {}
                    }
                    return Err(error);
                }
            };
            writer.record(chain.base.key, &read).await?;
        }
        // the trailer: what was remembered at or below the boundary, oldest first, and the
        // placement state as of the boundary (F88)
        let remembered: Vec<_> = retries
            .into_iter()
            .filter(|(_, remembered)| remembered.applied <= boundary.index)
            .collect();
        let remembered_count = remembered.len();
        let trailer = SnapshotTrailer::new(remembered, placement.at(boundary.index));
        let (total, checksum) = writer.finish(&trailer).await?;
        snapshot::sync_dir(&dir).await?;
        // the membership as of the boundary, never one applied since it
        let membership = crate::server::shard::membership_as_of(&memberships, boundary.index);
        let manifest = SnapshotManifest {
            group,
            table,
            table_fingerprint,
            boundary,
            membership,
            tablets,
            records: records as u64,
            total,
            checksum,
            retries: u32::try_from(remembered_count).unwrap_or(u32::MAX),
            expired_before,
            cluster: ClusterId::default(),
            origin: NodeId::default(),
            created_ms: 0,
        };
        // stamped with where and when it was cut
        let manifest = provenance.stamp(manifest, &header);
        event!(Level::INFO, msg = "cut a snapshot", group = %group, boundary = manifest.boundary.index, records = manifest.records, bytes = total);
        Ok((path, manifest))
    }

    /// Install a received snapshot's records into the archives, and remove what it does not name
    ///
    /// The records are the sender's archived partitions as they were, validated here as the
    /// row type this table holds - a foreign file is refused before a byte of it reaches an
    /// archive - and written into the active archive with the same size prefix and map intent
    /// a compaction writes. Every partition of the file's tablets the map names and the file
    /// does not is removed, since a snapshot's absence is total. The data and the map intent
    /// log are synced before the map is repointed, so a crash before the sync leaves the old
    /// generation whole and one after it leaves the new; the loop hears the trailer once the
    /// map is durable ([F43](../../../../../docs/src/features/node-recovery.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `tablets` - The tablets the file covers
    /// * `path` - The verified file
    #[instrument(name = "FileSystemCompactor::install_snapshot", skip_all, err(Debug))]
    async fn install_snapshot(
        &mut self,
        group: GroupId,
        tablets: Vec<u16>,
        path: PathBuf,
    ) -> Result<(), ServerError>
    where
        for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    {
        let outcome = self
            .install_snapshot_records(&tablets, &path)
            .await
            .map_err(|error| format!("{error:?}"));
        // an install that failed part way leaves nothing for the next job to publish: its
        // entries, removals and staged intents name a file the loop is about to refuse; one that
        // landed is a boundary every job built before it skips the group's frames up to
        let boundary = self.installing_boundary.take();
        match (&outcome, boundary) {
            (Ok(_), Some(boundary)) => {
                self.installed.insert(group, boundary);
            }
            (Ok(_), None) => {}
            (Err(_), _) => self.reset_job(),
        }
        // an install that landed replaced every record its tablets had, so one of them found lost
        // again is lost again, and reported (item 363)
        if outcome.is_ok() {
            for tablet in &tablets {
                self.reported_lost.remove(tablet);
            }
        }
        // the loop hears the trailer, or why the archives were not touched
        self.shard_local_tx
            .send(ServerMsg::SnapshotInstalled {
                table: self.table_name,
                group,
                outcome,
            })
            .await?;
        Ok(())
    }

    /// The install itself, apart from telling the shard about it
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets the file covers
    /// * `path` - The verified file
    async fn install_snapshot_records(
        &mut self,
        tablets: &[u16],
        path: &std::path::Path,
    ) -> Result<SnapshotTrailer, ServerError>
    where
        for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    {
        use crate::server::replication::install::{crash_point, CrashPoint};
        let mut reader = SnapshotReader::open(path).await?;
        // the boundary it is at, which a job built before it has to skip up to
        self.installing_boundary = Some(reader.header().boundary);
        // the file has to be this table's
        if reader.header().table != self.table_name.table_id() {
            return Err(ServerError::GlommioGeneric(format!(
                "the snapshot is of table {} and this compactor is {}'s",
                reader.header().table,
                self.table_name
            )));
        }
        let active_id = *self.map.active.borrow();
        let mut written: std::collections::HashSet<u64> = std::collections::HashSet::new();
        let mut first = true;
        // whether this install makes fields records beside what it writes, as a merge would (F155)
        let keeps_fields = T::KEEPS_FIELDS_APART && self.map.writes_fields();
        // a declared table's tablets marked before their archives change, and their entries made
        // again from the records installed once they have (F165)
        let order = self.map.order();
        let encoder = self.map.order_encoder();
        let mut expected: Vec<(Vec<u8>, u64, Vec<u8>)> = Vec::new();
        if let Some(order) = &order {
            order.mark_pending(tablets).await?;
        }
        while let Some((key, mut records)) = reader.next_partition().await? {
            // a partition is named once: a file that names one twice is not a cut of one state
            if !written.insert(key) {
                return Err(ServerError::GlommioGeneric(format!(
                    "the snapshot names partition {key:016x} twice"
                )));
            }
            // and its key has to be one of the tablets the file claims
            // truncation cannot happen: a tablet id is twelve bits
            #[allow(clippy::cast_possible_truncation)]
            let tablet = Ring::tablet_of(key) as u16;
            if !tablets.contains(&tablet) {
                return Err(ServerError::GlommioGeneric(format!(
                    "the snapshot holds partition {key:016x} of tablet {tablet}, which it does not claim to cover"
                )));
            }
            // a partition in pieces, which a version 4 file carries as its records (O166), is
            // judged and written as it came, never decoded
            if records.len() > 1 {
                let chain = self.install_pieces(active_id, key, &records).await?;
                // a join cut again into one record is an entry, as any whole record is
                if chain.pieces.is_empty() {
                    self.entries.push((key, chain.base, chain.rows));
                } else {
                    self.chains.push(chain);
                }
                if first {
                    first = false;
                    crash_point::hit(CrashPoint::MidInstall);
                    crash_point::held().await;
                }
                continue;
            }
            let bytes = records.pop().expect("a partition has a record");
            // a record has to be a whole partition of this table's row type: validated as the
            // archive it will be read back as, at its alignment
            let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
            aligned.extend_from_slice(&bytes);
            let archived = <T as RkyvSupport>::access(&aligned)?;
            // its live rows, counted from the record it validated where its map keeps them (O203)
            let rows = if self.map.counts_rows() { T::archived_rows(archived) } else { None };
            // the entry a declared table's installed record makes, if it holds a live row (F165)
            if let (Some(_), Some(encode)) = (&order, encoder) {
                let (mut encoding, mut cover) = (Vec::new(), Vec::new());
                if let Ok(true) = encode(&aligned, key, &mut encoding, &mut cover) {
                    expected.push((encoding, key, cover));
                }
            }
            // written as a compaction writes a partition: its records, then the map intent staged
            // behind them, so an installed record carries a checksum whatever the sender's archive
            // did and its intent never reaches the log before it; a partition past a record's
            // bound is written in pieces as a merge writes it, so an installed copy holds no
            // record a reader verifies or folds whole (F133), and gains the fields record a merge
            // would write beside it, since a snapshot carries whole partitions alone (F155)
            let fields = if keeps_fields {
                T::decode(&aligned)?.fields_record()?
            } else {
                None
            };
            let records = if T::CUTS_RECORDS && bytes.len() > self.max_record_bytes {
                T::decode(&aligned)?.into_records(self.max_record_bytes, self.map.base_records())?
            } else {
                vec![aligned]
            };
            let chain = write_records(
                &mut self.writer,
                &self.map,
                &mut self.map_writer,
                &mut self.staged,
                active_id,
                key,
                &records,
                rows,
            )
            .await?;
            if chain.pieces.is_empty() {
                // its fields record after the install's whole records, as a merge's
                if let Some(fields) = fields_worth_keeping(fields, chain.base.size) {
                    self.stretch.push(chain.base, fields);
                    if self.stretch.is_full() {
                        self.flush_fields(active_id).await?;
                    }
                }
                self.entries.push((key, chain.base, chain.rows));
            } else {
                self.chains.push(chain);
            }
            if first {
                first = false;
                crash_point::hit(CrashPoint::MidInstall);
                crash_point::held().await;
            }
        }
        // the install's fields records after its whole records (F155)
        self.flush_fields(active_id).await?;
        let trailer = reader.trailer().await?;
        reader.close().await?;
        // what the map holds for the covered tablets, which every record installed replaces
        let mut olds: HashMap<u64, ChainEntry> = HashMap::new();
        let mut scan = self.map.scan_tablets(tablets);
        while let Some((key, chain)) = scan.next().await? {
            olds.insert(key, chain);
        }
        // and every partition of them the map names and the file does not is gone
        let absent: Vec<u64> = olds
            .keys()
            .filter(|key| !written.contains(key))
            .copied()
            .collect();
        for key in &absent {
            stage_map_intent!(self.staged, MapIntent::Remove(*key), Remove);
            self.removals.push(*key);
        }
        // the data, then the map intent log, durable before the map is repointed
        self.sync_job().await?;
        repoint_whole(&self.map, &mut self.entries, &mut self.fields, &olds, false).await;
        // and every partition installed in pieces
        for chain in self.chains.drain(..) {
            let old = olds.get(&chain.base.key);
            self.map.set_chain(chain, old);
        }
        for id in self.removals.drain(..) {
            self.map.remove_partition(id, olds.get(&id));
        }
        crash_point::hit(CrashPoint::MapSaved);
        event!(
            Level::INFO,
            msg = "installed a snapshot into the archives",
            records = written.len(),
            removed = absent.len(),
        );
        // the map's delta flushed and its log begun again if due, as after any job
        self.settle_map().await?;
        // the tablets' entries made to agree with what was installed, and their marks cleared (F165)
        if let Some(order) = &order {
            let (put, removed) = order.reconcile(tablets, expected).await?;
            order.clear_pending(tablets).await?;
            event!(Level::INFO, msg = "made an install's order index entries again", put, removed);
        }
        Ok(trailer)
    }

    /// Install a partition a snapshot carries in pieces, its base and each piece in sort order
    ///
    /// Each record is validated as this table's partition type and the whole held to what a merge's
    /// cut makes (`IntentReadSupport::check_pieces`), then written as it came, so the partition is
    /// never deserialized; the sender's cut is kept, whatever this node's bound, since every reader
    /// reads a record of any size
    /// ([O166](../../../../../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)).
    /// One in more records than this map names is joined and cut again at this node's bound and count.
    /// No partition in pieces is a declared table's or keeps fields apart, since both are unsorted
    /// and an unsorted partition is refused in more than one record.
    ///
    /// # Arguments
    ///
    /// * `active` - The active archive
    /// * `key` - The partition's key
    /// * `records` - Its records as the file carries them
    async fn install_pieces(
        &mut self,
        active: Uuid,
        key: u64,
        records: &[Vec<u8>],
    ) -> Result<ChainEntry, ServerError>
    where
        for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    {
        // every record at an archive's alignment, validated as the archive it will be read back as
        let mut aligned = Vec::with_capacity(records.len());
        for bytes in records {
            let mut record = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
            record.extend_from_slice(bytes);
            aligned.push(record);
        }
        let archived = aligned
            .iter()
            .map(|record| <T as RkyvSupport>::access(record))
            .collect::<Result<Vec<_>, _>>()?;
        // and held, together, to what a merge's cut makes them
        T::check_pieces(key, &archived)?;
        // their live rows, each record's counted as it was validated, where the map keeps them (O203)
        let rows = if self.map.counts_rows() {
            archived
                .iter()
                .try_fold(0u32, |sum, record| T::archived_rows(record).and_then(|rows| sum.checked_add(rows)))
        } else {
            None
        };
        drop(archived);
        // a partition in more records than this map names is joined and cut again, as a merge would
        let aligned = if aligned.len() > self.map.base_records() {
            let mut parts = aligned.iter().map(|record| T::decode(record));
            let mut base = parts.next().expect("a partition has a record")?;
            base.fold_all(parts.collect::<Result<Vec<_>, _>>()?);
            base.into_records(self.max_record_bytes, self.map.base_records())?
        } else {
            aligned
        };
        // written back to back as a merge writes its records, its intent staged behind them
        write_records(
            &mut self.writer,
            &self.map,
            &mut self.map_writer,
            &mut self.staged,
            active,
            key,
            &aligned,
            rows,
        )
        .await
    }

    /// Remove every archived partition of some tablets, and tell the shard
    ///
    /// # Arguments
    ///
    /// * `group` - The group whose copy retired
    /// * `tablets` - The tablets
    async fn drop_tablets(&mut self, group: GroupId, tablets: Vec<u16>) -> Result<(), ServerError> {
        let outcome = self
            .drop_tablet_records(&tablets)
            .await
            .map_err(|error| format!("{error:?}"));
        self.shard_local_tx
            .send(ServerMsg::TabletsDropped {
                table: self.table_name,
                group,
                outcome,
            })
            .await?;
        Ok(())
    }

    /// The removal itself: every partition of the tablets the map names, through the intent log
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    async fn drop_tablet_records(&mut self, tablets: &[u16]) -> Result<u64, ServerError> {
        // a declared table's tablets marked before their archives change (F165)
        let order = self.map.order();
        if let Some(order) = &order {
            order.mark_pending(tablets).await?;
        }
        // every partition of the tablets the map names is gone, scanned with what it held
        let mut absent: Vec<(u64, ChainEntry)> = Vec::new();
        let mut scan = self.map.scan_tablets(tablets);
        while let Some(held) = scan.next().await? {
            absent.push(held);
        }
        for (key, _) in &absent {
            stage_map_intent!(self.staged, MapIntent::Remove(*key), Remove);
        }
        // the map intent log durable before the map is repointed
        self.sync_job().await?;
        for (key, old) in &absent {
            self.map.remove_partition(*key, Some(old));
        }
        event!(
            Level::INFO,
            msg = "dropped a retired copy's partitions from the archives",
            removed = absent.len()
        );
        // the map's delta flushed and its log begun again if due, as after any job
        self.settle_map().await?;
        // and the tablets' entries gone with their records, their marks cleared (F165)
        if let Some(order) = &order {
            order.reconcile(tablets, Vec::new()).await?;
            order.clear_pending(tablets).await?;
        }
        Ok(absent.len() as u64)
    }

    /// Inject a fault into one partition's archived copy, for the fixture
    ///
    /// The compactor owns the archives, so the fault is done here, between two jobs, where
    /// the map is consistent ([F44](../../../../../docs/src/features/repair.md)). A corruption
    /// is written through a buffered handle and synced; Linux flushes the range before the next
    /// direct read, so the loader meets the flipped byte. A forget logs the removal the way a
    /// prune would; an erase writes a record with no live row under a valid checksum; a lose takes
    /// the record's whole archive out of the map's set and unlinks it, every record in it still
    /// named ([Resolved #363](../../../../../../docs/src/appendix/resolved/lost-archive-repaired.md)).
    ///
    /// # Arguments
    ///
    /// * `fault` - The fault
    /// * `key` - The partition
    async fn inject_fault(
        &mut self,
        fault: ArchiveFault,
        key: u64,
    ) -> Result<serde_json::Value, String> {
        let outcome = self
            .inject_fault_inner(fault, key)
            .await
            .map_err(|error| format!("{error:?}"));
        // a fault that failed part way leaves nothing staged for the next job to write
        if outcome.is_err() {
            self.reset_job();
        }
        outcome
    }

    /// The fault itself, with the engine's own errors
    ///
    /// # Arguments
    ///
    /// * `fault` - The fault
    /// * `key` - The partition
    async fn inject_fault_inner(
        &mut self,
        fault: ArchiveFault,
        key: u64,
    ) -> Result<serde_json::Value, ServerError> {
        // only a compacted partition has an archived copy to fault
        let Some(chain) = self.map.chain_of(key).await? else {
            return Err(ServerError::GlommioGeneric(format!(
                "no archive of {} holds partition {key:016x}",
                self.table_name
            )));
        };
        // the fault is done to its base record
        let entry = chain.base;
        match fault {
            ArchiveFault::Corrupt => {
                // flip one byte in the middle of the record's payload, in place
                let path = self.archive_path.join(entry.archive.to_string());
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .buffered_open(&path)
                    .await?;
                let at = entry.offset + (entry.size as u64) / 2;
                let read = file.read_at(at, 1).await?;
                let Some(byte) = read.first().copied() else {
                    return Err(ServerError::GlommioGeneric(format!(
                        "archive {} is shorter than the record it should hold",
                        entry.archive
                    )));
                };
                file.write_at(vec![byte ^ 0x40], at).await?;
                file.fdatasync().await?;
                file.close().await?;
                event!(Level::WARN, msg = "corrupted a record, as the fixture asked", table = %self.table_name, partition = format!("{key:016x}"), archive = %entry.archive, at);
                Ok(
                    serde_json::json!({ "fault": "corrupt", "archive": entry.archive.to_string(), "offset": at, "was": byte }),
                )
            }
            ArchiveFault::Forget => {
                // log the removal the way a prune does, then drop the entry
                stage_map_intent!(self.staged, MapIntent::Remove(key), Remove);
                self.sync_job().await?;
                self.map.remove_partition(key, Some(&chain));
                event!(Level::WARN, msg = "forgot a partition, as the fixture asked", table = %self.table_name, partition = format!("{key:016x}"));
                Ok(serde_json::json!({ "fault": "forget", "archive": entry.archive.to_string() }))
            }
            ArchiveFault::Erase => {
                // a record with no live row, written and pointed at like any compaction's
                let erased = T::erased(key);
                let archived = rkyv::to_bytes::<Error>(&erased)?;
                let active_id = *self.map.active.borrow();
                let offset = write_record(
                    active_writer(&mut self.writer, &self.map).await?,
                    archived.as_slice(),
                )
                .await?;
                let intent = MapIntent::entry(key, active_id, offset, archived.len());
                let entry = stage_map_intent!(self.staged, intent, Entry);
                self.sync_job().await?;
                self.map.set_partition(key, entry, Some(&chain));
                event!(Level::WARN, msg = "erased a partition, as the fixture asked", table = %self.table_name, partition = format!("{key:016x}"));
                Ok(
                    serde_json::json!({ "fault": "erase", "archive": active_id.to_string(), "offset": offset }),
                )
            }
            ArchiveFault::Lose => {
                // the archive the record is in, every other record in it lost with it
                let lost = entry.archive;
                let path = self.archive_path.join(lost.to_string());
                // an active archive gone takes no more records, as a pass that finds it gone does
                if lost == *self.map.active.borrow() {
                    *self.map.active.borrow_mut() = Uuid::new_v4();
                    if let Some(mut old_writer) = self.writer.take() {
                        old_writer.close().await?;
                    }
                }
                // out of the map's set and its cache, as a start that found the file gone leaves it,
                // while the map's index and counters still name every record in it
                self.map.remove_archive(&lost).await;
                // and the file gone
                glommio::io::remove(&path).await?;
                event!(Level::WARN, msg = "lost an archive, as the fixture asked", table = %self.table_name, partition = format!("{key:016x}"), archive = %lost, path = %path.display());
                Ok(
                    serde_json::json!({ "fault": "lose", "archive": lost.to_string(), "path": path.display().to_string() }),
                )
            }
        }
    }

    /// Compact archives with the least amount of active data
    ///
    /// Returns whether the pass stopped at its budget of copied bytes with archives left to
    /// copy, in which case it is queued again: the index is repointed only when a pass ends,
    /// so a queued cut waits for the whole of it
    /// ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)).
    ///
    /// The pass chooses its archives first, least used first, until their live bytes cover its
    /// budget; then gathers every chosen archive's live records in one pass over the index, which
    /// is on disk; then copies them ([F76](../../../../../../docs/src/features/paged-archive-map.md)).
    #[instrument(name = "FileSystemCompactor::compact_archives", skip_all, err(Debug))]
    async fn compact_archives(&mut self) -> Result<bool, ServerError> {
        // find the archives with the least amount of active data
        let sorted = self.map.sort_by_load();
        // keep a list of old archive paths to delete
        let mut old_paths: Vec<(Uuid, PathBuf)> =
            Vec::with_capacity(self.map.all_archives.borrow().len());
        // track the stats for this compaction attempt
        let start_pos = written_to(self.writer.as_ref());
        let mut precompaction = 0;
        // the bytes this pass copied, and whether it stopped with archives left to copy
        let mut copied = 0u64;
        let mut more = false;
        // the archives this pass copies, least used first and each open, until their live bytes
        // cover the pass's budget; an archive nothing lives in is deleted as it is met
        let mut chosen: Vec<(Uuid, usize, PathBuf, DmaFile)> = Vec::new();
        let mut planned = 0u64;
        // the chosen archives from before checksums, whose records are held to their type before
        // they are written under one (O225)
        let mut before_checksums: HashSet<Uuid> = HashSet::new();
        // the archives found lost whose live records no pass has gathered yet, gathered with the
        // chosen archives' and reported, so every copy they held records of is repaired (item 363)
        let mut lost: Vec<Uuid> = Vec::new();
        'plan: for (used, archive_ids) in &sorted.sorted {
            for old_id in archive_ids {
                // a pass whose archives already cover its budget looks no further, and is queued
                // again for the rest
                if planned >= self.pass_bytes {
                    more = true;
                    break 'plan;
                }
                // build the path to this archive file
                let path = self.archive_path.join(old_id.to_string());
                // an archive no live record is in is deleted, unless it is the active one, which
                // may simply not have been written to yet
                if *used == 0 {
                    if *old_id != *self.map.active.borrow() {
                        // stage an intent that we are deleting this archive, written after the
                        // records copied out of others are durable
                        stage_intent(&mut self.staged, &MapIntent::DeleteArchive(*old_id))?;
                        old_paths.push((*old_id, path));
                    }
                    continue;
                }
                // get a handle to this archive
                let archive = match DmaFile::open(&path).await {
                    Ok(archive) => archive,
                    // an archive whose file is gone while the map names live records in it is
                    // skipped, never deleted: its records stay named, so a read of them says the
                    // archive is missing by name, and every other archive the pass chose is still
                    // copied and deleted. Failing the pass failed every pass after it too, since each
                    // chose the same archive first (item 361)
                    Err(error) if is_not_found(&error) => {
                        self.note_missing(*old_id, &path);
                        if !self.lost_gathered.contains(old_id) {
                            lost.push(*old_id);
                        }
                        // an active archive gone under its writer takes no more records
                        if *old_id == *self.map.active.borrow() {
                            *self.map.active.borrow_mut() = Uuid::new_v4();
                            if let Some(mut old_writer) = self.writer.take() {
                                old_writer.close().await?;
                            }
                        }
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
                // get the size of this file
                let size = archive.file_size().await?;
                // an archive from before checksums is rewritten whatever its utilization,
                // since that is how its records come to carry one
                // (F44); the active archive is this build's and never needs it
                let head = archive.read_at(0, ARCHIVE_HEADER_LEN).await?;
                let unverified = ArchiveFormat::detect(&head) == ArchiveFormat::Unverified
                    && *old_id != *self.map.active.borrow();
                // skip this file if more of it is live than the pass is told to leave alone
                // (`archive_pass_live_percent`, half by default)
                if !unverified
                    && (*used as u64).saturating_mul(100)
                        > size.saturating_mul(self.pass_live_percent)
                {
                    // this file is largely valid so don't compact it
                    event!(Level::DEBUG, archive = old_id.to_string(), skip = true);
                    // close this archive
                    archive.close().await?;
                    continue;
                }
                // TODO make size configurable
                // if this is our active file and its under MIN_ARCHIVE_COMPACTABLE (10 MiB) then skip it
                if *old_id == *self.map.active.borrow() {
                    // close this archive, which this pass never copies
                    archive.close().await?;
                    // if this file is under 10 MiB then skip it
                    if size < MIN_ARCHIVE_COMPACTABLE {
                        continue;
                    }
                    // set a new active archive id
                    *self.map.active.borrow_mut() = Uuid::new_v4();
                    // the new active archive is created by the first record written to it,
                    // and the old one's writer is closed
                    if let Some(mut old_writer) = self.writer.take() {
                        old_writer.close().await?;
                    }
                    // don't compact/delete our old active archive this loop as that can lead to
                    // dangling partitions if we have already compacted data to
                    // the prior active archive in this compaction
                    continue;
                }
                planned += *used as u64;
                if unverified {
                    before_checksums.insert(*old_id);
                }
                chosen.push((*old_id, *used, path, archive));
            }
        }
        // every chosen archive's live records, gathered in one pass over the index; the index is
        // not changed until this pass ends
        // ([O68](../../../../../../docs/src/appendix/optimizations.md#o68-every-archive-compaction-copies-the-shards-whole-partition-index))
        let passing: HashSet<Uuid> = chosen.iter().map(|(id, ..)| *id).collect();
        let mut wanted = passing.clone();
        wanted.extend(lost.iter().copied());
        let mut gathered = self.map.gather(&wanted).await?;
        // every partition a lost archive holds a live record of is lost to this copy: its tablets
        // reported, so each copy is quarantined as unreadable and repaired from a peer, though no
        // read has met them yet and every one may still be resident
        // ([Resolved #363](../../../../../../docs/src/appendix/resolved/lost-archive-repaired.md))
        for id in lost {
            let contents = gathered.remove(&id).unwrap_or_default();
            let keys: Vec<u64> = contents
                .chains
                .iter()
                .map(|chain| chain.base.key)
                .chain(contents.records.iter().map(|entry| entry.key))
                .collect();
            self.lost_gathered.insert(id);
            self.report_lost(keys).await;
        }
        // whether this pass makes a fields record beside each whole record it moves, as a merge
        // would: a moved partition's is made again from its base, and an old one gains one (F155)
        let keeps_fields = T::KEEPS_FIELDS_APART && self.map.writes_fields();
        // what the map held for every partition this pass moves, which its repoint replaces
        let mut olds: HashMap<u64, ChainEntry> = HashMap::new();
        let mut chosen = chosen.into_iter();
        'archives: while let Some((old_id, used, path, archive)) = chosen.next() {
            // a pass that copied its budget ends here and is queued again behind what is
            // waiting, so a cut is never held behind the whole of a large pass: one held a
            // cut three minutes on a Zen1 node, since the index is repointed only at a
            // pass's end ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench))
            if copied >= self.pass_bytes {
                archive.close().await?;
                more = true;
                break 'archives;
            }
            // this archive's live records, as the index named them when the pass began
            let contents = gathered.remove(&old_id).unwrap_or_default();
            // whether its records carry no checksum, so none of them has had a check a walk trusts
            let unchecked = before_checksums.contains(&old_id);
            // get a copy of our active archive id
            let active_id = *self.map.active.borrow();
            // whether a record here could not be moved - it failed its checksum, or its chain
            // reaches an archive whose file is gone - which keeps the archive
            let mut kept = false;
            // every chain with a record here moves once a pass however many of the chosen archives
            // it has records in ([F61](../../../../../../docs/src/features/fragmented-partitions.md)):
            // a partition in pieces alone is copied record for record, and one with fragments ends
            // its chain, folded and written whole in the records a merge writes it in
            // ([F133](../../../../../../docs/src/features/bounded-records.md)), but for one with records
            // in archives this pass is not emptying, which moves only its records in those it is and keeps
            // the rest where they lie, since a merge that rewrites some pieces spreads a partition over
            // archives ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
            for chain in contents.chains {
                let key = chain.base.key;
                if olds.contains_key(&key) {
                    continue;
                }
                let partly = chain.fragments.is_empty()
                    && !chain.pieces.is_empty()
                    && chain.fields.is_none()
                    && !crate::server::faults::pieces_rewritten_whole()
                    && chain.base_records().any(|record| !passing.contains(&record.archive));
                let read = if partly {
                    read_moving(&self.map, &chain, &passing).await.map(Moved::Part)
                } else if chain.fragments.is_empty() {
                    self.map.read_records(&chain).await.map(|read| Moved::Records(read.base))
                } else {
                    self.map.read_chain(&chain).await.map(Moved::Folded)
                };
                let read = match read {
                    Ok(read) => read,
                    Err(ServerError::Shoal(ShoalError::CorruptArchive { .. })) => {
                        kept = true;
                        self.report_corrupt(key, false).await;
                        continue;
                    }
                    // a chain with a record in a lost archive stays where it is, named (item 361),
                    // and its copy is repaired from a peer (item 363)
                    Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, path })) => {
                        kept = true;
                        self.note_missing(archive, &path);
                        self.report_lost([key]).await;
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                self.phases.loaded += 1;
                // a partition in pieces keeps its records as they are, and a folded one is cut
                // into the records a merge writes it in
                let (writer, map, map_writer, staged) =
                    (&mut self.writer, &self.map, &mut self.map_writer, &mut self.staged);
                let mut fields = None;
                let moved = match read {
                    Moved::Part(slots) => {
                        // the records in archives it empties written back to back, the rest named where they lie,
                        // its live rows as its chain held them, which a move never changes (O203)
                        let held = slots.iter().filter(|slot| matches!(slot, Slot::Kept(_))).count();
                        self.phases.kept += held as u64;
                        copied += slots
                            .iter()
                            .filter(|slot| matches!(slot, Slot::New(_)))
                            .map(|slot| slot.size() as u64)
                            .sum::<u64>();
                        write_slots(writer, map, map_writer, staged, active_id, key, &slots, chain.rows).await?
                    }
                    Moved::Records(records) => {
                        copied += records.iter().map(|record| record.len() as u64).sum::<u64>();
                        // a partition of one record has its fields record made from it again, never
                        // copied, so it is always made from the base beside it (F155)
                        if keeps_fields && records.len() == 1 {
                            fields = fields_of_record::<T, R>(&records[0])?;
                        }
                        // its records as they lie, and its live rows as its chain held them (O203)
                        write_records(writer, map, map_writer, staged, active_id, key, &records, chain.rows).await?
                    }
                    Moved::Folded(folded) if T::CUTS_RECORDS && folded.len() > self.max_record_bytes => {
                        // its fragments folded in, so its live rows are what the fold left, counted where the
                        // map keeps them (O203)
                        let partition = T::decode(&folded)?;
                        let rows = if map.counts_rows() { partition.live_rows() } else { None };
                        let records = partition.into_records(self.max_record_bytes, map.base_records())?;
                        copied += records.iter().map(|record| record.len() as u64).sum::<u64>();
                        write_records(writer, map, map_writer, staged, active_id, key, &records, rows).await?
                    }
                    Moved::Folded(folded) => {
                        // counted from the folded record where the map keeps them, validated once more (O203)
                        let rows = if map.counts_rows() { T::record_rows(&folded)? } else { None };
                        copied += folded.len() as u64;
                        write_records(writer, map, map_writer, staged, active_id, key, &[folded], rows).await?
                    }
                };
                if moved.pieces.is_empty() {
                    // its fields record after the pass's whole records, as a merge's
                    if let Some(fields) = fields_worth_keeping(fields, moved.base.size) {
                        self.stretch.push(moved.base, fields);
                        if self.stretch.is_full() {
                            self.flush_fields(active_id).await?;
                        }
                    }
                    self.entries.push((key, moved.base, moved.rows));
                } else {
                    self.chains.push(moved);
                }
                olds.insert(key, chain);
            }
            // read all of the still valid data from this archive, a few records at a
            // time, as a snapshot cut does
            // ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench))
            let map = self.map.clone();
            // each record's live rows as its entry held them, which a move never changes (O203)
            let counted = contents.rows;
            let mut reads = futures::stream::iter(contents.records)
                .map(|entry| {
                    let map = map.clone();
                    async move {
                        let read = map.read_record(&entry).await;
                        (entry, read)
                    }
                })
                .buffered(PASS_READS_IN_FLIGHT);
            let mut read_started = Instant::now();
            while let Some((mut entry, read)) = reads.next().await {
                // read this entry from our archive file, verified against its
                // checksum: a corrupt record is never rewritten under a fresh one. It
                // is left where it is, with its archive, and the copy holding it is
                // quarantined; failing the pass instead retried it every five seconds,
                // each try rewriting the records before it into the active archive
                // for nothing, 38 GB on the lab ([Resolved #165](../../../../../../docs/src/appendix/resolved/corrupt-record-compaction-loop.md))
                self.phases.loaded += 1;
                self.phases.load += read_started.elapsed();
                let read = match read {
                    Ok(read) => read,
                    Err(ServerError::Shoal(ShoalError::CorruptArchive { .. })) => {
                        kept = true;
                        self.report_corrupt(entry.key, false).await;
                        continue;
                    }
                    // a chosen archive whose file went during the pass keeps what it held (item 361),
                    // and its copy is repaired from a peer (item 363)
                    Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, path })) => {
                        kept = true;
                        self.note_missing(archive, &path);
                        self.report_lost([entry.key]).await;
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                // a record from before checksums is held to its table's partition type before it is
                // written under one, since a walk reads a record its read verified with no validation:
                // one that is not its type is kept where it lies and reported as a corrupt one is
                // ([O225](../../../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
                if unchecked && !decodes_as::<T, R>(&read) {
                    kept = true;
                    self.report_corrupt(entry.key, false).await;
                    continue;
                }
                // what the map holds for it now, a record of its own: a partition in pieces is
                // gathered as a chain, never here (F133); and its live rows, where it held them (O203)
                let rows = counted.get(&entry.key).copied();
                let old = ChainEntry::single(entry).with_rows(rows);
                // a record past the bound, which only a build before F133 wrote, is cut into the
                // records a merge writes it in as it moves, so old data converges on bounded
                // records; the rest move as they lie
                if T::CUTS_RECORDS && read.len() > self.max_record_bytes {
                    // its live rows from the partition it decodes, where the map keeps them (O203)
                    let partition = T::decode(&read)?;
                    let cut_rows = if self.map.counts_rows() { partition.live_rows() } else { rows };
                    let records = partition.into_records(self.max_record_bytes, self.map.base_records())?;
                    if records.len() > 1 {
                        copied += records.iter().map(|record| record.len() as u64).sum::<u64>();
                        let moved = write_records(
                            &mut self.writer,
                            &self.map,
                            &mut self.map_writer,
                            &mut self.staged,
                            active_id,
                            entry.key,
                            &records,
                            cut_rows,
                        )
                        .await?;
                        self.phases.pieces += moved.pieces.len() as u64;
                        self.chains.push(moved);
                        olds.insert(entry.key, old);
                        if copied >= self.pass_bytes {
                            more = true;
                            break;
                        }
                        read_started = Instant::now();
                        continue;
                    }
                }
                // write this entry to our new archive as a checksummed record
                let start =
                    write_record(active_writer(&mut self.writer, &self.map).await?, &read[..])
                        .await?;
                copied += read.len() as u64;
                // update our entries info
                entry.archive = active_id;
                entry.offset = start;
                // wrap our entry in a map intent: an entry, or the counted chain of one record its entry
                // was, its rows unchanged by the move (O203)
                if rows.is_some() {
                    stage_intent(&mut self.staged, &MapIntent::of_chain(&ChainEntry::single(entry).with_rows(rows)))?;
                } else {
                    let intent = MapIntent::Entry(entry);
                    // stage this map intent, for the intent log once the record is durable
                    stage_map_intent!(self.staged, intent, Entry);
                }
                // a long rewrite writes what it staged early, its records first
                bound_staged(&mut self.writer, &mut self.map_writer, &mut self.staged).await?;
                // a record of a row that keeps bytes apart gains its fields record as it moves, so
                // archives written before fields records converge on them (F155)
                if keeps_fields {
                    if let Some(fields) = fields_worth_keeping(fields_of_record::<T, R>(&read[..])?, entry.size) {
                        self.stretch.push(entry, fields);
                        if self.stretch.is_full() {
                            self.flush_fields(active_id).await?;
                        }
                    }
                }
                // add this entry to our entries list
                self.entries.push((entry.key, entry, rows));
                olds.insert(entry.key, old);
                // a pass that copied its budget stops here, inside the archive if it
                // has to: one archive can hold hundreds of megabytes, and a pass held a
                // cut for 228 s on the lab copying one
                // ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench))
                if copied >= self.pass_bytes {
                    more = true;
                    break;
                }
                // the wait for the next read starts once this one is written
                read_started = Instant::now();
            }
            // the reads still in flight are dropped before the archive is closed
            drop(reads);
            // close our archive
            archive.close().await?;
            // a partly copied archive stays: the records the pass copied are repointed
            // at its end and the rest still live here, for the next pass
            if more {
                precompaction += used;
                break 'archives;
            }
            // an archive still holding a record the pass could not move stays, since the map
            // names it
            if kept {
                continue;
            }
            // stage an intent that we are deleting this archive, written after the
            // records copied out of it are durable
            stage_intent(&mut self.staged, &MapIntent::DeleteArchive(old_id))?;
            self.phases.archives += 1;
            // save this archive path for deletion
            old_paths.push((old_id, path));
            // add this to our total compacted size
            precompaction += used;
        }
        // the chosen archives the pass did not reach are closed, for the next pass
        for (_, _, _, archive) in chosen {
            archive.close().await?;
        }
        // remove any archives that are no longer in used from our map
        // short circut and stop compacting early if we didn't compact any archives
        if self.entries.is_empty() && self.chains.is_empty() && old_paths.is_empty() {
            return Ok(more);
        }
        // the pass's fields records after its whole records, as a merge writes them (F155)
        let active_id = *self.map.active.borrow();
        self.flush_fields(active_id).await?;
        // flush our current writers
        self.sync_job().await?;
        // calculate the stats for this round of compaction
        let post_compaction = written_to(self.writer.as_ref()).saturating_sub(start_pos);
        // log out total amount of compacted data
        event!(Level::INFO, post_compaction, precompaction);
        // add the archive entries for the data we just synced, each over what the map held and each
        // with the fields record the pass made beside it (F155)
        repoint_whole(&self.map, &mut self.entries, &mut self.fields, &olds, false).await;
        // and every partition the pass wrote in pieces, over what the map held
        for chain in self.chains.drain(..) {
            let old = olds.get(&chain.base.key);
            self.map.set_chain(chain, old);
        }
        // remove our old archive files from our shared map
        for (old_id, _) in &old_paths {
            // remove this archive from our map
            self.map.remove_archive(old_id).await;
        }
        // flush the map's delta into a run if it is due, and begin its log again if that is
        self.settle_map().await?;
        // a test leaves the unlinks undone here, as a crash would: no map names these archives
        // any more, and the next start's sweep removes them (item 340)
        let paths: Vec<PathBuf> = old_paths.iter().map(|(_, path)| path.clone()).collect();
        if crate::server::faults::leaves_archive_unlinks(R::name(), &paths) {
            return Ok(more);
        }
        // delete our old archive files, every one tried: the map names none of them now, so one
        // already gone is no failure, and one that cannot be removed is the next start's sweep's
        // rather than a pass to try again, which would find nothing of it (item 340)
        for old_archive in paths {
            match glommio::io::remove(&old_archive).await {
                // log that we removed an old archive file
                Ok(()) => event!(
                    Level::INFO,
                    msg = "Removing old archive file",
                    path = old_archive.to_str()
                ),
                Err(error) if is_not_found(&error) => (),
                Err(error) => event!(
                    Level::WARN,
                    msg = "an archive the map no longer names could not be removed; the next start removes it",
                    path = %old_archive.display(),
                    error = %error,
                ),
            }
        }
        Ok(more)
    }

    /// Make a declared table's index follow what the job in progress merged, and commit it before any of
    /// the job's archives can be seen ([Resolved #436](../../../../../../docs/src/appendix/resolved/order-index-follows-its-merges.md))
    ///
    /// Every partition the job writes has its entry put, and one it held before and holds no more, or
    /// holds under another encoding, has its old entry removed, at the job's generation, as its writes'
    /// applies put them: so the index follows the archives whichever of a merge and an apply of the same
    /// write comes first, as a repair's re-handed segments let them. A job that keeps no index does
    /// nothing.
    ///
    /// # Errors
    ///
    /// An entry the index refuses, or a commit that fails every try: the job fails before its archives
    /// are seen.
    async fn commit_merged_order(&mut self) -> Result<(), ServerError> {
        // the job's entries put and removed, then committed through its generation before its archives are synced
        // and its map repointed
        let followed = self.follow_merged_order().await?;
        let Some(generation) = followed else {
            return Ok(());
        };
        self.commit_order(super::order_index::Through::Generation(generation))
            .await
            .map_err(|failure| match failure {
                JobFailure::Retry(error) | JobFailure::Fatal(error) => error,
            })
    }

    /// Put and remove the entries a declared table's job merged, at its generation, in steps that give the core
    /// up, and say the generation to commit through, none for a job that keeps no index (Resolved #436)
    ///
    /// # Errors
    ///
    /// An entry the index refuses.
    async fn follow_merged_order(&mut self) -> Result<Option<u64>, ServerError> {
        let Some(generation) = self.merged_order.generation.take() else {
            return Ok(None);
        };
        let Some(order) = self.map.order() else {
            return Ok(None);
        };
        let refused = |error| ServerError::GlommioGeneric(format!("a merge's order entry was refused: {error:?}"));
        let MergedOrder { old, old_bytes, new, new_bytes, .. } = &mut self.merged_order;
        // every partition the job wrote, its entry put, and one it held before under another encoding removed,
        // each at the job's generation, as its writes' applies put them, in steps that give the core up once they
        // have held it ORDER_FOLLOW_STEP, so a merge of thousands of partitions never holds its shard
        let mut since = Instant::now();
        let mut start = 0;
        for (at, (key, encoding_end, cover_end)) in new.iter().copied().enumerate() {
            let (encoding, cover) = (&new_bytes[start..encoding_end], &new_bytes[encoding_end..cover_end]);
            start = cover_end;
            if let Some(before) = old.remove(&key) {
                if old_bytes[before.clone()] != *encoding {
                    order.remove(&old_bytes[before], generation).map_err(refused)?;
                }
            }
            order.put(encoding, key, cover, generation).map_err(refused)?;
            if at % 16 == 15 && since.elapsed() >= ORDER_FOLLOW_STEP {
                // a step, marked for a measurement's timed poll (O214)
                crate::server::steps::mark_step();
                glommio::executor().yield_task_queue_now().await;
                since = Instant::now();
            }
        }
        // and every one it held and holds no more, deleted, removed
        for (at, (_, before)) in old.drain().enumerate() {
            order.remove(&old_bytes[before], generation).map_err(refused)?;
            if at % 16 == 15 && since.elapsed() >= ORDER_FOLLOW_STEP {
                // a step, marked for a measurement's timed poll (O214)
                crate::server::steps::mark_step();
                glommio::executor().yield_task_queue_now().await;
                since = Instant::now();
            }
        }
        Ok(Some(generation))
    }

    /// Commit the table's order index's entries of every generation this job made durable, once its
    /// archives hold them, tried again in place before the job reports itself done
    ///
    /// A job's commit comes after its archives are written and before it marks anything evictable or
    /// tells its shard the generation is compacted, so a group's checkpoint never passes an entry no
    /// run holds ([F164](../../../../../docs/src/features/order-index-at-apply.md)). A commit that
    /// fails leaves its maps sealed for the next try, so a try again is the same commit; only one that
    /// fails every try fails the job.
    ///
    /// # Arguments
    ///
    /// * `through` - The generations the job made durable
    async fn commit_order(&self, through: super::order_index::Through) -> Result<(), JobFailure> {
        self.poll_phases.enter(MergePhase::Order);
        // a table that declares no order has nothing to commit
        let Some(order) = self.map.order() else {
            return Ok(());
        };
        let mut wait = ORDER_COMMIT_BACKOFF;
        for attempt in 1..=ORDER_COMMIT_TRIES {
            match order.commit(through).await {
                Ok(_) => return Ok(()),
                Err(error) if attempt < ORDER_COMMIT_TRIES => {
                    event!(Level::WARN, msg = "an order index commit failed, and is tried again", table = R::name(), attempt, ?error);
                    glommio::timer::sleep(wait).await;
                    wait = wait.saturating_mul(2);
                }
                Err(error) => return Err(JobFailure::Fatal(error)),
            }
        }
        Ok(())
    }

    /// Merge the table's order index's runs as its rule asks, every merge it allows now on a task of its own beside
    /// this compactor, so a cut or an install queued behind a job never waits for a merge (F164), and one a level
    /// at once, so a large merge never holds a small one
    /// ([Resolved #448](../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
    fn spawn_order_merges(&self) {
        // a table that declares no order has nothing to merge, and a merge's task starts the next it makes due
        if let Some(order) = self.map.order() {
            super::order_index::OrderIndex::start_merges(&order);
        }
    }

    /// Shutdown this compactor
    async fn shutdown(&mut self) -> Result<(), ServerError> {
        // the order index's merges under way end before its index closes, and none starts after
        if let Some(order) = self.map.order() {
            order.end_merges().await;
        }
        // an active archive nothing was written to was never created, so there is nothing to
        // close or remove, only the map's intents to make durable
        let Some(mut writer) = self.writer.take() else {
            self.map_writer.write_all(&self.staged).await?;
            self.staged.clear();
            self.map_writer.sync().await?;
            self.map_writer.close().await?;
            return Ok(());
        };
        // flush and close our writer
        writer.sync().await?;
        writer.close().await?;
        // get our currently active id
        let active_id = *self.map.active.borrow();
        // build the path to our active archive
        let active_path = self.archive_path.join(active_id.to_string());
        // open the archive file and get its size
        // we do this rather then checking the writer position to ensure we
        // don't delete any archives with data
        let file = OpenOptions::new().read(true).dma_open(&active_path).await?;
        // check if our archive file is empty
        if file.file_size().await? == 0 {
            // stage an intent that we are deleting this archive
            stage_intent(&mut self.staged, &MapIntent::DeleteArchive(active_id))?;
            // remove this empty active archive from our map
            self.map
                .all_archives
                .borrow_mut()
                .remove(&self.map.active.borrow());
            // delete this empty archive file
            glommio::io::remove(active_path).await?;
        }
        // close our file handle
        file.close().await?;
        // the archive was synced before it closed, so nothing staged names a record it could lose
        self.map_writer.write_all(&self.staged).await?;
        self.staged.clear();
        // flush and close our map writer
        self.map_writer.sync().await?;
        self.map_writer.close().await?;
        Ok(())
    }

    /// Forget what a job that failed before writing had read, so its next try starts clean
    ///
    /// The sort and the load fill `changes` and `loaded` as they go; a try that stopped
    /// part way leaves them half full, and a second sort on top would count every intent
    /// twice.
    fn reset_job(&mut self) {
        // everything a job accumulates before it writes
        self.changes.clear();
        self.loaded.clear();
        self.entries.clear();
        self.stretch.clear();
        self.fields.clear();
        self.removals.clear();
        self.fragments.clear();
        self.chains.clear();
        self.olds.clear();
        self.pieces.clear();
        self.piece_stats = RecoveryStats::default();
        // and what it staged for the map, which names records the job never finished
        self.staged.clear();
    }

    /// Say once that the map names an archive whose file is not there, and count it
    ///
    /// Its records are lost to this copy: a read of them is answered `ArchiveMissing` by name, and
    /// the pass goes on without it ([Resolved #361](../../../../../../docs/src/appendix/resolved/lost-archive-skipped.md)).
    ///
    /// # Arguments
    ///
    /// * `archive` - The archive
    /// * `path` - Where its file was looked for
    fn note_missing(&mut self, archive: Uuid, path: &Path) {
        // once for each archive while this compactor runs
        if !self.missing_archives.insert(archive) {
            return;
        }
        let missing = &self.map.integrity.archives_missing;
        missing.set(missing.get() + 1);
        event!(
            Level::WARN,
            msg = "an archive the map names is not on disk: its records are read as missing, and archive passes go on without it",
            table = R::name(),
            archive = %archive,
            path = %path.display(),
        );
    }

    /// Tell the shard a record failed its checksum, once for each partition and reason
    ///
    /// The shard quarantines the copy holding it: for its checksum, as a read that met it
    /// would, or as unreadable when a merge of the log needs it, which its leader repairs
    /// without an operator. An archive holding one stays a candidate for every later pass, and a
    /// segment job waiting on one is tried again, so a partition already reported is not
    /// reported again.
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition whose record failed
    /// * `unreadable` - Whether a merge needs it, so the copy is repaired without an operator
    async fn report_corrupt(&mut self, partition: u64, unreadable: bool) {
        // once a partition and reason
        if !self.reported_corrupt.insert((partition, unreadable)) {
            return;
        }
        event!(
            Level::ERROR,
            msg = "a compaction met a record that failed its checksum",
            table = R::name(),
            partition = format!("{partition:016x}"),
            merge_waits = unreadable
        );
        let _ = self
            .shard_local_tx
            .send(ServerMsg::CorruptRecord {
                table: self.table_name,
                partition,
                unreadable,
            })
            .await;
    }

    /// Tell the shard some records are lost with their archive, a partition of each tablet once
    ///
    /// The shard quarantines each one's copy as unreadable, which its group's leader repairs from a
    /// peer without an operator. A tablet is reported once while this compactor runs, and again only
    /// once an install covering it has landed: a pass, a merge and a cut that meet the same lost
    /// archive again say nothing new, and an operator who released the quarantine is not fought
    /// ([Resolved #363](../../../../../../docs/src/appendix/resolved/lost-archive-repaired.md)).
    ///
    /// # Arguments
    ///
    /// * `partitions` - The partitions whose records could not be read for their archive's loss
    async fn report_lost(&mut self, partitions: impl IntoIterator<Item = u64>) {
        // one partition of each tablet not told of yet
        let mut fresh = Vec::new();
        for partition in partitions {
            // truncation cannot happen: a tablet id is twelve bits
            #[allow(clippy::cast_possible_truncation)]
            let tablet = Ring::tablet_of(partition) as u16;
            if self.reported_lost.insert(tablet) {
                fresh.push(partition);
            }
        }
        if fresh.is_empty() {
            return;
        }
        event!(
            Level::ERROR,
            msg = "records are lost with an archive whose file is gone; quarantining their copies to be repaired from a peer",
            table = R::name(),
            tablets = fresh.len(),
        );
        let _ = self
            .shard_local_tx
            .send(ServerMsg::LostRecords {
                table: self.table_name,
                partitions: fresh,
            })
            .await;
    }

    /// Run one compaction job
    ///
    /// # Arguments
    ///
    /// * `job` - The job
    ///
    /// # Errors
    ///
    /// Says whether the job can be tried again - it wrote nothing - or ended the compactor.
    async fn run_job(&mut self, job: CompactionJob) -> Result<AfterJob, JobFailure>
    where
        <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
        for<'a> <T::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // the phase a timed poll of it begins in: a merge reads first, and a pass and every other job are their own
        self.poll_phases.enter(match &job {
            CompactionJob::IntentLog { .. } | CompactionJob::Segment { .. } => MergePhase::Read,
            CompactionJob::Archives => MergePhase::Pass,
            _ => MergePhase::Other,
        });
        // a merge's writes counted as Standard I/O on the devices they reach, its archives' and its maps', from
        // its start to its end, since its writer's flushes happen where no caller sees them; so a scan's Bulk
        // reads of either device give way to it (F175)
        let map = self.map.clone();
        let _writes = matches!(
            &job,
            CompactionJob::IntentLog { .. } | CompactionJob::Segment { .. } | CompactionJob::Archives
        )
        .then(|| map.standard_writes(true));
        // handle this job
        match job {
            CompactionJob::IntentLog { path, generation } => {
                let _ = self.compact_intent(path, generation).await?;
            }
            CompactionJob::Segment {
                path,
                generation,
                frames,
                positions,
            } => {
                self.compact_segment(path, generation, frames, positions)
                    .await?;
            }
            // a cut and an install answer the shard with their own outcome, so only the
            // channel to it can fail here
            CompactionJob::Snapshot {
                group,
                table_fingerprint,
                tablets,
                at_least,
                memberships,
                retries,
                placement,
                expired_before,
                provenance,
                dir,
                requested,
            } => {
                // how long the cut waited behind other jobs, and how many are still queued
                // ([Resolved #174](../../../../../../docs/src/appendix/resolved/snapshot-cut-queue.md))
                event!(Level::INFO, msg = "taking a snapshot cut", table = R::name(), group = %group, queued_ms = requested.elapsed().as_millis() as u64, backlog = self.backlog.len() + self.jobs_rx.receiver().len());
                self.cut_snapshot(
                    group,
                    table_fingerprint,
                    tablets,
                    at_least,
                    memberships,
                    retries,
                    placement,
                    expired_before,
                    provenance,
                    dir,
                )
                .await
                .map_err(JobFailure::Fatal)?;
            }
            CompactionJob::Install {
                group,
                tablets,
                path,
            } => self
                .install_snapshot(group, tablets, path)
                .await
                .map_err(JobFailure::Fatal)?,
            CompactionJob::Drop { group, tablets } => self
                .drop_tablets(group, tablets)
                .await
                .map_err(JobFailure::Fatal)?,
            CompactionJob::Fault { fault, key, reply } => {
                // a fault the fixture asked for, answered with what was done
                let outcome = self.inject_fault(fault, key).await;
                let _ = reply.send(outcome);
            }
            // rewriting the archives copies live records forward and repoints the map once the
            // pass ends, so a failure part way leaves dead bytes and nothing lost: tried again.
            // A pass that stopped at its budget goes again behind the jobs queued meanwhile,
            // exempt from the interval as part of the pass it continues
            CompactionJob::Archives => {
                if !self.pass_continues {
                    self.last_pass = Some(Instant::now());
                }
                self.pass_continues = self.compact_archives().await.map_err(JobFailure::Retry)?;
                if self.pass_continues {
                    self.backlog.push_back(CompactionJob::Archives);
                }
            }
            CompactionJob::Shutdown => {
                // shutdown this compactor
                self.shutdown().await.map_err(JobFailure::Fatal)?;
                // stop handling compactor jobs
                return Ok(AfterJob::Stop);
            }
        }
        // and the order index's merges its commits made due, a merge a level on tasks of their own beside this
        // compactor: a segment's or a log's commit, and an install's or a drop's reconcile, all add runs (F164,
        // Resolved #448)
        self.spawn_order_merges();
        Ok(AfterJob::Continue)
    }

    /// Handle compaction jobs until told to stop
    ///
    /// A job that fails before it wrote anything is tried again after a backoff that doubles
    /// from a tenth of a second to five, for as long as it keeps failing, with a warning each
    /// time; new jobs are taken meanwhile, so one unreadable archive holds up its own log and,
    /// for a segment's merge, its table's later merges and drops, which run after it in order
    /// ([Resolved #260, 273](../../../../../../docs/src/appendix/resolved/checkpoint-in-segment-order.md)).
    /// A job that fails after writing ends the compactor with its error,
    /// which the shard's exit reports
    /// ([Resolved #91](../../../../../../docs/src/appendix/resolved/compaction-retry.md)).
    ///
    /// Skipped by `hotpath`: this loop runs for the life of the shard, so measuring it reports
    /// the process's lifetime rather than any work, and it swamps every real entry of a
    /// profile. The work is measured through `run_job` and its callees. Resolved #91's rewrite
    /// dropped the skip, and no profile was taken between it and the build breaking to show it
    /// ([Resolved #231](../../../../../../docs/src/appendix/resolved/compactor-loop-profiled.md)).
    ///
    /// # Errors
    ///
    /// The channel closing, or a job that failed past the point it could be tried again.
    #[cfg_attr(feature = "hotpath", hotpath::skip)]
    pub async fn start(mut self) -> Result<(), ServerError>
    where
        <T as Archive>::Archived: rkyv::Deserialize<T, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <T as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
        for<'a> <T::Intent as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // the jobs that failed before writing, waiting for their next try
        let mut retries: Vec<RetryJob> = Vec::new();
        loop {
            // a retry that is due comes before the channel
            let due = retries
                .iter()
                .position(|retry| retry.at <= Instant::now())
                .map(|index| retries.remove(index));
            let (job, attempts) = match due {
                Some(retry) => (retry.job, retry.attempts),
                None => {
                    // everything already sent comes off the channel first, so a cut asked for
                    // behind a run of merges is taken before them
                    // ([Resolved #174](../../../../../../docs/src/appendix/resolved/snapshot-cut-queue.md))
                    while let Ok(Some(job)) = self.jobs_rx.try_next() {
                        self.backlog.push_back(job);
                    }
                    // a held merge holds the merges and drops queued behind it (item 260)
                    let held = merges_held(&retries);
                    if let Some(job) = take_next(&mut self.backlog, held) {
                        (job, 0)
                    } else {
                        // wait for a job, but no longer than the earliest retry, and look again
                        // soon while a test holds the merges, since nothing the loop hears lifts it
                        let polled = (crate::server::faults::merges_held()
                            && !self.backlog.is_empty())
                        .then(|| Instant::now() + HELD_MERGE_POLL);
                        let earliest = retries
                            .iter()
                            .map(|retry| retry.at)
                            .chain(polled)
                            .min()
                            .map(|at| at.saturating_duration_since(Instant::now()));
                        let job = match earliest {
                            Some(wait) => {
                                // the kept receive survives the timer winning, so a job handed
                                // to it in the meantime is returned by the next wait
                                let mut recv = self.jobs_rx.next().fuse();
                                let mut timer = Box::pin(glommio::timer::sleep(wait)).fuse();
                                select! {
                                    job = recv => job?,
                                    () = timer => continue,
                                }
                            }
                            None => self.jobs_rx.next().await?,
                        };
                        // a job that arrives joins the backlog, where a hold judges it like any
                        self.backlog.push_back(job);
                        continue;
                    }
                }
            };
            // an archive pass with another queued behind it is that one's to do: a pass compacts
            // whatever qualifies when it runs, so the later one covers this one, and a backlog
            // of passes held every cut behind it ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench))
            if is_redundant(&job, &self.backlog) {
                continue;
            }
            // an archive pass waits out the interval since the last one began, once: it is
            // queued behind every segment, and one run as each merge ended copied an archive as
            // soon as it fell under half live, over and over, and cost the node's foreground a
            // tenth of its throughput ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench))
            if matches!(job, CompactionJob::Archives) && !self.pass_continues {
                if let Some(wait) = pass_wait(self.last_pass, self.pass_interval, Instant::now()) {
                    if !retries
                        .iter()
                        .any(|retry| matches!(retry.job, CompactionJob::Archives))
                    {
                        retries.push(RetryJob {
                            at: Instant::now() + wait,
                            job,
                            attempts: 0,
                        });
                    }
                    continue;
                }
            }
            // how long a job holds the compactor, which a queued cut waits out
            let kind = job_kind(&job);
            let started = Instant::now();
            self.phases = JobPhases::default();
            // every poll timed by its own cpu where a measurement asks, each counted under the phases it ran
            // in, a merge's whole as well (O192)
            let merge = matches!(job, CompactionJob::Segment { .. } | CompactionJob::IntentLog { .. });
            let timed = crate::server::faults::merge_polls_timed();
            let outcome = if timed {
                let phases = self.poll_phases.clone();
                let _ = phases.take();
                TimedPolls { inner: Box::pin(self.run_job(job.clone())), phases, merge }.await
            } else {
                self.run_job(job.clone()).await
            };
            // and a merge's whole time, with where it went, for the measurement's job figures
            if timed && merge && outcome.is_ok() {
                let nanos = |time: Duration| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX);
                let phases = &self.phases;
                crate::server::faults::count_merge_job(crate::server::faults::MergeJobTime {
                    wall_ns: nanos(started.elapsed()),
                    partitions: phases.written + phases.fragments,
                    read_ns: nanos(phases.read),
                    load_ns: nanos(phases.load),
                    apply_ns: nanos(phases.apply),
                    write_ns: nanos(phases.write),
                    sync_ns: nanos(phases.sync),
                    fold_ns: nanos(phases.fold),
                });
            }
            // and where it went: the frames read, the partitions or records read and their
            // time, the apply, the writes, the syncs and the map fold, in milliseconds
            // ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench))
            if started.elapsed() >= LONG_JOB {
                let phases = &self.phases;
                event!(
                    Level::INFO,
                    msg = "a compaction job ran long",
                    table = R::name(),
                    kind,
                    secs = started.elapsed().as_secs_f64(),
                    backlog = self.backlog.len() + self.jobs_rx.receiver().len(),
                    frames = phases.frames,
                    read_ms = phases.read.as_millis() as u64,
                    loaded = phases.loaded,
                    skipped = phases.skipped,
                    load_ms = phases.load.as_millis() as u64,
                    apply_ms = phases.apply.as_millis() as u64,
                    written = phases.written,
                    fragments = phases.fragments,
                    pieces = phases.pieces,
                    kept = phases.kept,
                    rewritten = phases.rewritten,
                    bytes = phases.bytes,
                    fields = phases.fields,
                    write_ms = phases.write.as_millis() as u64,
                    sync_ms = phases.sync.as_millis() as u64,
                    fold_ms = phases.fold.as_millis() as u64,
                    archives = phases.archives,
                );
            }
            // and what came of it, keeping a copy in case it has to be tried again
            match outcome {
                Ok(AfterJob::Continue) => (),
                Ok(AfterJob::Stop) => break,
                Err(JobFailure::Retry(error)) => {
                    // say so, and try it again after the backoff
                    let attempts = attempts + 1;
                    let delay = retry_backoff(attempts);
                    event!(
                        Level::WARN,
                        msg = "A compaction failed before writing and will be tried again",
                        table = R::name(),
                        attempts,
                        retry_in_ms = delay.as_millis() as u64,
                        error = ?error,
                    );
                    self.reset_job();
                    retries.push(RetryJob {
                        at: Instant::now() + delay,
                        job,
                        attempts,
                    });
                }
                Err(JobFailure::Fatal(error)) => return Err(error),
            }
        }
        Ok(())
    }
}

/// Whether a job is covered by one queued behind it
///
/// An archive pass compacts whatever qualifies when it runs, so a pass with another queued
/// behind it does nothing the later one will not. Nothing else is ever skipped.
///
/// # Arguments
///
/// * `job` - The job about to run
/// * `backlog` - The jobs queued behind it
fn is_redundant(job: &CompactionJob, backlog: &VecDeque<CompactionJob>) -> bool {
    matches!(job, CompactionJob::Archives)
        && backlog
            .iter()
            .any(|queued| matches!(queued, CompactionJob::Archives))
}

/// How long a job may hold the compactor before it is reported
const LONG_JOB: Duration = Duration::from_secs(5);

/// How long an archive pass asked for now waits, if the last one began too recently
///
/// A pass copies the live records out of every archive under half live. Run after every merge
/// it copies each archive as soon as it crosses half, where a later pass finds it deader and
/// copies less for the same space ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)).
///
/// # Arguments
///
/// * `last_pass` - When the last pass began, if one has
/// * `interval` - The least time between the starts of two passes
/// * `now` - The time now
fn pass_wait(last_pass: Option<Instant>, interval: Duration, now: Instant) -> Option<Duration> {
    // no pass yet, or the interval since the last one is over
    let due = last_pass? + interval;
    (due > now).then(|| due - now)
}

/// Where one compaction job spent its time, for the report of one that ran long
///
/// A merge's phases are the frames it read from its segment, the partitions it read from the
/// archives, the apply, the records written, the syncs and a map fold; an archive pass's reads
/// are its records copied ([O74](../../../../../../docs/src/appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)).
#[derive(Debug, Default)]
struct JobPhases {
    /// The frames a merge was handed
    frames: u64,
    /// Reading and decoding the frames
    read: Duration,
    /// The partitions a merge read from the archives, or the records a pass copied
    loaded: u64,
    /// The partitions a merge did not read since their first intent replaced them whole
    /// ([O150](../../../../../../docs/src/appendix/optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole))
    skipped: u64,
    /// Reading and decoding them
    load: Duration,
    /// Applying the intents to the partitions
    apply: Duration,
    /// The partitions a merge wrote
    written: u64,
    /// The fragments a merge wrote over partitions it did not read
    fragments: u64,
    /// The pieces the partitions it wrote whole continue in after their bases
    /// ([F133](../../../../../../docs/src/features/bounded-records.md))
    pieces: u64,
    /// The fields records written beside the partitions it wrote whole
    /// ([F155](../../../../../../docs/src/features/listing-fields-apart.md))
    fields: u64,
    /// The pieces of partitions in pieces a merge kept where they lay, or a pass left where they lay
    /// ([O167](../../../../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
    kept: u64,
    /// The pieces of partitions in pieces a merge rewrote, those of a partition rewritten whole among them
    rewritten: u64,
    /// The record bytes a merge or a pass wrote to the archives
    bytes: u64,
    /// Serializing and writing them, with any early syncs of staged intents
    write: Duration,
    /// Syncing the archive and the map's intent log at the job's end
    sync: Duration,
    /// Folding the map's intent log into a new map
    fold: Duration,
    /// The archives a pass emptied
    archives: u64,
}

/// A job's kind, for the report of one that ran long
///
/// # Arguments
///
/// * `job` - The job
fn job_kind(job: &CompactionJob) -> &'static str {
    match job {
        CompactionJob::IntentLog { .. } => "intent log",
        CompactionJob::Segment { .. } => "segment",
        CompactionJob::Snapshot { .. } => "snapshot",
        CompactionJob::Install { .. } => "install",
        CompactionJob::Drop { .. } => "drop",
        CompactionJob::Fault { .. } => "fault",
        CompactionJob::Archives => "archives",
        CompactionJob::Shutdown => "shutdown",
    }
}

/// The next job to run: the first snapshot cut queued, or else the oldest job
///
/// A cut reads the archives as they stand between two jobs, and the compactor is their only
/// writer, so one taken ahead of queued merges is as consistent as one taken after them, at a
/// lower boundary the new copy catches up from by log. Every other job keeps its order: an
/// install's place among the merges is what lets a merge skip the frames it replaced
/// ([Resolved #166](../../../../../../docs/src/appendix/resolved/segment-compaction-corrupt-loop.md)).
/// A cut waited behind every merge queued before it, and on a loaded node a move's destination
/// waited minutes for its snapshot ([Resolved #174](../../../../../../docs/src/appendix/resolved/snapshot-cut-queue.md)).
///
/// # Arguments
///
/// * `backlog` - The jobs taken off the channel, in the order they were sent
fn take_next(backlog: &mut VecDeque<CompactionJob>, held: bool) -> Option<CompactionJob> {
    // a cut anywhere in the backlog goes first, the earliest of them if there are several
    if let Some(cut) = backlog
        .iter()
        .position(|job| matches!(job, CompactionJob::Snapshot { .. }))
    {
        return backlog.remove(cut);
    }
    // while the merges are held, the oldest job that may pass them
    if held {
        let passes = backlog.iter().position(passes_held_merges)?;
        return backlog.remove(passes);
    }
    backlog.pop_front()
}

/// Whether the merges are held: behind a merge waiting to be tried again, or by a test
///
/// A table's segments are merged in order. A later one merged while an earlier one waits for its
/// retry has the earlier one's rows written over its own when the retry runs (item 273), and its
/// `SegmentCompacted` moved the checkpoint past rows the archives did not hold yet (item 260)
/// ([Resolved #260, 273](../../../../../../docs/src/appendix/resolved/checkpoint-in-segment-order.md)).
///
/// # Arguments
///
/// * `retries` - The jobs waiting to be tried again
fn merges_held(retries: &[RetryJob]) -> bool {
    // a merge waiting for its next try holds every later one, as does a test
    retries
        .iter()
        .any(|retry| matches!(retry.job, CompactionJob::Segment { .. }))
        || crate::server::faults::merges_held()
}

/// How soon a compactor whose merges a test holds looks again whether they were let go
const HELD_MERGE_POLL: Duration = Duration::from_millis(50);

/// Whether a job may run ahead of a held merge
///
/// A merge and a drop keep their order. A merge run ahead of an earlier one writes the earlier
/// one's rows over its own, and a drop run ahead of a merge of its group's frames has the merge
/// write the dropped rows back. An install may pass, since a merge skips what an install replaced
/// and a merge tried again may be waiting for one
/// ([Resolved #166](../../../../../../docs/src/appendix/resolved/segment-compaction-corrupt-loop.md));
/// so may an archive pass, which compacts whatever qualifies when it runs, a fixture's fault and
/// a shutdown.
///
/// # Arguments
///
/// * `job` - The job
fn passes_held_merges(job: &CompactionJob) -> bool {
    !matches!(
        job,
        CompactionJob::Segment { .. }
            | CompactionJob::Drop { .. }
            | CompactionJob::IntentLog { .. }
    )
}

#[cfg(test)]
mod order_tests {
    use super::*;

    /// A snapshot job for a group, with nothing in it the order depends on
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    fn cut(group: u64) -> CompactionJob {
        CompactionJob::Snapshot {
            group: GroupId(group),
            table_fingerprint: 0,
            tablets: Vec::new(),
            at_least: None,
            memberships: Vec::new(),
            retries: Vec::new(),
            placement: crate::shared::placement_state::PlacementHistory::default(),
            expired_before: 0,
            provenance: crate::server::replication::snapshot::SnapshotProvenance::at(
                crate::shared::identity::ClusterId::default(),
                crate::shared::identity::NodeId::mint(),
                crate::shared::protocol::MIN_PEER_VERSION,
            ),
            dir: PathBuf::new(),
            requested: std::time::Instant::now(),
        }
    }

    /// A merge job, told apart by its generation
    ///
    /// # Arguments
    ///
    /// * `generation` - The generation
    fn merge(generation: u64) -> CompactionJob {
        CompactionJob::IntentLog {
            path: PathBuf::new(),
            generation,
        }
    }

    /// The generation of a merge, or the group of a cut, to compare an order by
    ///
    /// # Arguments
    ///
    /// * `job` - The job
    fn label(job: &CompactionJob) -> String {
        match job {
            CompactionJob::IntentLog { generation, .. } => format!("merge {generation}"),
            CompactionJob::Snapshot { group, .. } => format!("cut {}", group.0),
            other => format!("{other:?}"),
        }
    }

    /// A cut queued behind merges is taken first, cuts keep their own order, and every other
    /// job runs in the order it was sent (item 174)
    #[test]
    fn a_snapshot_cut_is_taken_ahead_of_queued_merges() {
        let mut backlog: VecDeque<CompactionJob> =
            [merge(1), merge(2), cut(7), merge(3), cut(8), merge(4)]
                .into_iter()
                .collect();
        let mut order = Vec::new();
        while let Some(job) = take_next(&mut backlog, false) {
            order.push(label(&job));
        }
        assert_eq!(
            order,
            ["cut 7", "cut 8", "merge 1", "merge 2", "merge 3", "merge 4"]
        );
        // an archive pass with another queued behind it is skipped, and nothing else ever is
        let backlog: VecDeque<CompactionJob> = [merge(5), CompactionJob::Archives].into_iter().collect();
        assert!(is_redundant(&CompactionJob::Archives, &backlog));
        assert!(!is_redundant(&merge(4), &backlog));
        assert!(!is_redundant(&cut(9), &backlog));
        assert!(!is_redundant(&CompactionJob::Archives, &VecDeque::new()));
        // with no cut queued the order is the order sent
        let mut backlog: VecDeque<CompactionJob> = [merge(1), merge(2)].into_iter().collect();
        assert_eq!(take_next(&mut backlog, false).as_ref().map(label).as_deref(), Some("merge 1"));
        assert_eq!(take_next(&mut backlog, false).as_ref().map(label).as_deref(), Some("merge 2"));
        assert!(take_next(&mut backlog, false).is_none());
    }

    /// While a merge is held, a cut, an install and an archive pass run ahead of it, and the
    /// merges and drops behind it keep their place (item 260)
    #[test]
    fn a_held_merge_holds_the_merges_and_drops_behind_it() {
        // a segment, a drop, an install and an archive pass queued in that order
        let segment = |generation: u64| CompactionJob::Segment {
            path: PathBuf::new(),
            generation,
            frames: crate::server::wal::kept::HandedFrames::default(),
            positions: Vec::new(),
        };
        let drop = CompactionJob::Drop {
            group: GroupId(3),
            tablets: Vec::new(),
        };
        let install = CompactionJob::Install {
            group: GroupId(3),
            tablets: Vec::new(),
            path: PathBuf::new(),
        };
        let mut backlog: VecDeque<CompactionJob> =
            [segment(5), drop, install, cut(9), CompactionJob::Archives]
                .into_iter()
                .collect();
        // held: the cut, then what may pass a merge in the order sent, then nothing
        let mut order = Vec::new();
        while let Some(job) = take_next(&mut backlog, true) {
            order.push(job_kind(&job));
        }
        assert_eq!(order, ["snapshot", "install", "archives"]);
        // let go: the merge and the drop, in the order they were sent
        assert_eq!(take_next(&mut backlog, false).as_ref().map(job_kind), Some("segment"));
        assert_eq!(take_next(&mut backlog, false).as_ref().map(job_kind), Some("drop"));
        assert!(take_next(&mut backlog, false).is_none());
        // a segment waiting for its retry holds the merges, and an archive pass's retry does not
        let retry = |job: CompactionJob| RetryJob {
            at: Instant::now(),
            job,
            attempts: 1,
        };
        assert!(merges_held(&[retry(segment(4))]));
        assert!(!merges_held(&[retry(CompactionJob::Archives)]));
        assert!(!merges_held(&[]));
    }

    /// The first archive pass runs at once, and each after it waits out the interval since the
    /// last one began (O74)
    #[test]
    fn an_archive_pass_waits_out_the_interval() {
        let now = Instant::now();
        let interval = Duration::from_secs(60);
        // no pass yet: at once
        assert_eq!(pass_wait(None, interval, now), None);
        // one just begun: the whole interval
        assert_eq!(pass_wait(Some(now), interval, now), Some(interval));
        // one begun part of an interval ago: the rest of it
        let earlier = now - Duration::from_secs(20);
        assert_eq!(
            pass_wait(Some(earlier), interval, now),
            Some(interval - Duration::from_secs(20))
        );
        // one begun an interval ago or more: at once
        assert_eq!(pass_wait(Some(now - interval), interval, now), None);
        // no interval: always at once
        assert_eq!(pass_wait(Some(now), Duration::ZERO, now), None);
    }
}

#[cfg(test)]
mod cut_run_tests {
    use super::*;

    /// A record of a partition in an archive at an offset
    ///
    /// # Arguments
    ///
    /// * `archive` - The archive
    /// * `offset` - Where its payload starts, past its checksum
    /// * `size` - Its payload's length
    fn at(archive: Uuid, offset: u64, size: usize) -> ArchiveEntry {
        ArchiveEntry {
            key: offset,
            archive,
            offset,
            size,
        }
    }

    /// Neighbouring records are one run; an archive change, a wide gap, a full span or an
    /// oversized record ends one; and every record is in exactly one run, in order (O78)
    #[test]
    fn cut_runs_coalesce_neighbours_and_split_at_the_bounds() {
        let a = Uuid::from_u128(1);
        let b = Uuid::from_u128(2);
        let entries = vec![
            // three records back to back, each behind its checksum
            at(a, 8, 100),
            at(a, 116, 100),
            at(a, 224, 100),
            // a gap of other partitions under the bound, read through
            at(a, 324 + 8 + 1000, 100),
            // a gap past it starts a new run
            at(a, 400_000, 100),
            // another archive starts a new run
            at(b, 8, 100),
            // a record larger than a run's span is a run of its own
            at(b, 116, 2 * 1024 * 1024),
            at(b, 116 + 2 * 1024 * 1024 + 8, 100),
        ];
        let runs = cut_runs(&entries);
        let lens: Vec<usize> = runs.iter().map(|run| run.len()).collect();
        assert_eq!(lens, vec![4, 1, 1, 1, 1]);
        // every record once, in the order given
        let flat: Vec<u64> = runs.iter().flat_map(|run| run.iter().map(|e| e.key)).collect();
        assert_eq!(flat, entries.iter().map(|e| e.key).collect::<Vec<_>>());
        // a span of many small records stops at the run's bytes
        let many: Vec<ArchiveEntry> = (0..2_000u64).map(|i| at(a, 8 + i * 1_008, 1_000)).collect();
        for run in cut_runs(&many) {
            let span = run.last().unwrap().offset + 1_000 - (run[0].offset - 8);
            assert!(span <= CUT_RUN_BYTES, "{span}");
        }
        // an unverified archive's records touch with no checksum between and do not underflow
        let bare = vec![at(a, 0, 100), at(a, 100, 100)];
        assert_eq!(cut_runs(&bare).len(), 1);
        // no records, no runs
        assert!(cut_runs(&[]).is_empty());
    }
}
