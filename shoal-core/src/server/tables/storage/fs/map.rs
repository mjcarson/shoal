//! A map of archives for the file system storage engine

use futures::AsyncWriteExt;
use glommio::io::{DmaFile, DmaStreamWriter, DmaStreamWriterBuilder, OpenOptions, OwnedDmaBuffer, ReadResult};
use glommio::GlommioError;
use gxhash::GxHasher;
use rkyv::{Archive, Deserialize, Serialize};
use std::cell::{Cell, OnceCell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::Hasher;
use std::os::fd::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use tracing::{event, instrument, Level};
use uuid::Uuid;

/// The smallest intent log that is flushed into a run, whatever the delta holds
///
/// A log that repoints the same partitions again and again grows without the delta growing, so
/// it is bounded too: a restart replays at most this much, or `delta_entries` times 128 bytes
/// where that is more ([F76](../../../../../../docs/src/features/paged-archive-map.md)).
const MAP_FOLD_FLOOR: u64 = 1024 * 1024;

/// How many times one read follows its partition to where an archive pass moved it
///
/// A pass moves a record once and runs at most once a minute, so a read that finds its partition
/// gone from where it looked more often than this is not following a move
/// ([Resolved #343](../../../../../../docs/src/appendix/resolved/moved-partition-read-again.md)).
const MOVES_FOLLOWED: usize = 3;

use crate::server::errors::ShoalError;
use crate::server::scans::{DeviceIo, ForegroundRead, IoKind, TablePace};
use crate::shared::levels::LatencyLevel;
use crate::server::tables::partitions::{CheckRefused, CheckedRecord, DecodedPieces, RecordBytes};
use crate::server::tables::PartitionBytes;
use crate::server::ServerError;
use crate::shared::traits::TableNameSupport;
use crate::storage::{ArchiveMapKinds, FilteredFullArchiveMap, FullArchiveMap};

use super::conf::FileSystemTableConf;
use super::index::manifest::MapState;
use super::index::{Change, PagedIndex, Probe, RunFooter, Scan};
use super::reader::IntentLogReader;

/// The magic a checksummed archive begins with
///
/// A format 1 archive begins with the size of its first record, and no partition is
/// `0x4352414c414f4853` bytes long, so the first eight bytes of a file say which format it is.
pub const ARCHIVE_MAGIC: &[u8; 8] = b"SHOALARC";

/// The archive format this build writes
pub const ARCHIVE_FORMAT: u32 = 2;

/// The length of a format 2 archive's header: the magic, the version and a reserved word
pub const ARCHIVE_HEADER_LEN: usize = 16;

/// The length of a format 2 record's prefix: the size and the checksum
pub const RECORD_PREFIX_LEN: u64 = 16;

/// The boundary every record of an archive starts at, so its payload starts at one too
///
/// rkyv lays a `u128` out at a sixteen byte boundary and refuses a buffer that does not start
/// at one; records written back to back left a payload eight past a boundary whenever the one
/// before it ended there ([Resolved #228](../../../../../../docs/src/appendix/resolved/aligned-records.md)).
pub const ARCHIVE_RECORD_ALIGN: u64 = 16;

/// The direct I/O alignment a walk's draws assume before a table's map has opened an archive: a
/// page's size, which glommio aligns a device's logical blocks up to at most
/// ([F134](../../../../../../docs/src/features/walked-records-uncopied.md))
pub const UNKNOWN_READ_ALIGN: u64 = 4096;

/// Zeros to pad an archive up to its next record boundary with
const RECORD_PAD: [u8; ARCHIVE_RECORD_ALIGN as usize] = [0; ARCHIVE_RECORD_ALIGN as usize];

/// The bytes a record of this payload takes in its archive
///
/// Its prefix, its payload, and the padding that brings the record after it to a boundary. The
/// last record of an archive has no padding after it, so this counts up to fifteen bytes an
/// archive more than its file holds, which errs toward an archive looking live.
///
/// # Arguments
///
/// * `size` - The record's payload length
#[must_use]
pub fn record_footprint(size: usize) -> u64 {
    // the prefix, and the payload up to the next boundary
    RECORD_PREFIX_LEN + (size as u64).div_ceil(ARCHIVE_RECORD_ALIGN) * ARCHIVE_RECORD_ALIGN
}

/// Split records sorted by archive and offset into runs, each read with one read
///
/// A run is records of one archive whose span, from the first's checksum to the last's end, is
/// at most `span`, and whose gaps of other bytes between one record's end and the next one's
/// checksum are at most `gap`; a record larger than the span is a run of its own. A snapshot cut
/// reads through gaps of 128 KiB
/// ([O78](../../../../../../docs/src/appendix/optimizations.md#o78-a-snapshot-cut-read-one-record-at-a-time-in-key-order)),
/// and a scan's page through a few KiB, since over a tablet's sparse records a wider gap reads
/// several times its bytes to spare a few of its reads
/// ([W42](../../../../../../docs/src/future-work/scans/scan-speed.md)).
///
/// Returns each run as a range of `entries`, in order.
///
/// # Arguments
///
/// * `entries` - The records, sorted by archive and then offset
/// * `gap` - The widest gap of other bytes a run reads through
/// * `span` - The most bytes one run's read spans
#[must_use]
pub fn run_ranges(entries: &[ArchiveEntry], gap: u64, span: u64) -> Vec<std::ops::Range<usize>> {
    let mut runs = Vec::new();
    let mut start = 0;
    for index in 1..=entries.len() {
        // the run ends at the last record, or where the next one would not fit in it
        let ends = entries.get(index).is_none_or(|next| {
            let first = &entries[start];
            let previous = &entries[index - 1];
            let previous_end = previous.offset + previous.size as u64;
            next.archive != first.archive
                || next.offset < previous_end
                || next.offset.saturating_sub(8).saturating_sub(previous_end) > gap
                || next.offset + next.size as u64 - first.offset.saturating_sub(8) > span
        });
        if ends {
            runs.push(start..index);
            start = index;
        }
    }
    runs
}

/// What the records of an archive look like, and whether a read of one can be verified
///
/// An archive's format is fixed when it is created and never changes: a format 1 archive is
/// never written to again, since a restart mints a new active archive, and it is retired by
/// ordinary archive compaction, which rewrites what is still live in it into a format 2 one
/// ([F44](../../../../../../docs/src/features/repair.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveFormat {
    /// Format 1: `[size][payload]` records with nothing to verify a read against
    ///
    /// Written before F44. Corruption in one is caught only if rkyv's validation happens to
    /// reject it, and every read of one is counted as unverified.
    Unverified,
    /// Format 2: a header, then `[size][checksum][payload]` records
    ///
    /// The checksum is gxhash64 over the payload, seeded like the intent log's, and a read
    /// that does not hash to it is refused as [`ShoalError::CorruptArchive`].
    Checksummed,
}

impl ArchiveFormat {
    /// Decide an archive's format from its first bytes
    ///
    /// A file too short to hold the header is a format 1 archive that nothing was ever
    /// written to, or the active archive before its first sync: either way nothing points
    /// into it yet, and reading it as unverified is harmless.
    ///
    /// # Arguments
    ///
    /// * `head` - The first bytes of the archive, at least the header's length if it has one
    #[must_use]
    pub fn detect(head: &[u8]) -> Self {
        // a header is the magic, then the version this build knows
        if head.len() >= ARCHIVE_HEADER_LEN && &head[..8] == ARCHIVE_MAGIC {
            // the version follows the magic
            let version = u32::from_le_bytes([head[8], head[9], head[10], head[11]]);
            // this build writes format 2 and reads nothing newer
            if version == ARCHIVE_FORMAT {
                return ArchiveFormat::Checksummed;
            }
        }
        // no header, so this archive's records carry no checksum
        ArchiveFormat::Unverified
    }

    /// The header a new archive of this build begins with
    #[must_use]
    pub fn header() -> [u8; ARCHIVE_HEADER_LEN] {
        // the magic, the version and a reserved word
        let mut header = [0u8; ARCHIVE_HEADER_LEN];
        header[..8].copy_from_slice(ARCHIVE_MAGIC);
        header[8..12].copy_from_slice(&ARCHIVE_FORMAT.to_le_bytes());
        header
    }
}

/// The checksum a format 2 record carries for its payload
///
/// Seeded like the intent log's, so one hasher describes every checksummed record on disk.
///
/// # Arguments
///
/// * `payload` - The archived partition
#[must_use]
pub fn record_checksum(payload: &[u8]) -> u64 {
    // hash the payload with the same hasher the intent log uses
    let mut hasher = GxHasher::default();
    hasher.write(payload);
    hasher.finish()
}

/// Write one record into an archive: the size, the checksum, then the payload
///
/// This is the one place a record is written, whether by a compaction, an archive
/// compaction or a snapshot install, so every record a format 2 archive holds carries a
/// checksum. Returns the offset of the payload, which is what the map entry points at.
///
/// Every record starts at an [`ARCHIVE_RECORD_ALIGN`] boundary, zeros ahead of it where the
/// record before ended off one. Nothing reads an archive from one record to the next: every
/// read starts at an offset its map entry holds, so the padding is never read.
///
/// # Arguments
///
/// * `writer` - The active archive's writer
/// * `payload` - The archived partition
pub async fn write_record(
    writer: &mut DmaStreamWriter,
    payload: &[u8],
) -> Result<u64, ServerError> {
    // bring the record to a boundary, so its payload is read back at one (item 228)
    let over = writer.current_pos() % ARCHIVE_RECORD_ALIGN;
    if over != 0 {
        // the remainder is under the alignment, so this never truncates
        #[allow(clippy::cast_possible_truncation)]
        let pad = (ARCHIVE_RECORD_ALIGN - over) as usize;
        writer.write_all(&RECORD_PAD[..pad]).await?;
    }
    // write the size of this record's payload
    writer.write_all(&payload.len().to_le_bytes()).await?;
    // then the checksum a read verifies it against
    writer
        .write_all(&record_checksum(payload).to_le_bytes())
        .await?;
    // the map entry points at the payload, not at the prefix
    let offset = writer.current_pos();
    // then the payload itself
    writer.write_all(payload).await?;
    Ok(offset)
}

/// The bytes of a format 2 record's checksum, which a verified read of it reads ahead of its
/// payload
pub const RECORD_PREFIX_CHECKSUM: usize = 8;

/// A buffer of the heap's that a walk's read of an archive filled, which may cross to another
/// thread, held by every record sliced from it
/// ([F134](../../../../../../docs/src/features/walked-records-uncopied.md))
struct HeapRead(OwnedDmaBuffer);

impl AsRef<[u8]> for HeapRead {
    /// Every byte the read returned
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

/// Read a range of an archive into a buffer of the heap's, aligned for direct I/O at both ends
/// (F134)
///
/// The ring's registered buffers cannot be lent to another thread, so a read whose records cross
/// with a walk's page fills a heap buffer of its own, as an object read whose answer crosses does
/// ([F110](../../../../../../docs/src/features/store-checks-in-place.md)). At the archive's end the
/// device returns less than the aligned length, which each record's own check judges: a short read
/// here is not an error.
///
/// Returns the buffer and where the range starts in it.
///
/// # Arguments
///
/// * `file` - The archive's file
/// * `start` - Where the range starts
/// * `len` - How many bytes it spans
async fn read_heap(file: &DmaFile, start: u64, len: usize) -> Result<(bytes::Bytes, usize), ServerError> {
    // the whole blocks the range touches
    let from = file.align_down(start);
    let to = file.align_up(start + len as u64);
    let size = usize::try_from(to - from)
        .map_err(|_| ServerError::GlommioGeneric(format!("an archive read of {} bytes is past what memory holds", to - from)))?;
    let buffer = OwnedDmaBuffer::new(size)
        .ok_or_else(|| ServerError::GlommioGeneric(format!("no heap buffer of {size} bytes for an archive read")))?;
    // read into it, and shared from here on by every record sliced from it
    let read = file.read_into_at(buffer, from).await?;
    // truncation cannot happen: the offset is under one alignment
    #[allow(clippy::cast_possible_truncation)]
    let at = (start - from) as usize;
    Ok((bytes::Bytes::from_owner(HeapRead(read)), at))
}

/// An archive open for reads, and the format its records were written in
///
/// Handed out by [`ArchiveMap::get_archive`]. Every holder of an archive shares one open file,
/// the map's cache among them, so a record's read is the one operation it costs: a `dup` and a
/// close through the ring rode every read before
/// ([F120](../../../../../../docs/src/features/one-operation-a-record-read.md)). The format is
/// the holder's, decided when the file was opened, so a read through a handle taken before the
/// map let its archive go is verified as it would have been then
/// ([Resolved #341](../../../../../../docs/src/appendix/resolved/held-handle-reads-verified.md)).
#[derive(Debug, Clone)]
pub struct OpenArchive {
    /// The open file, shared by every holder
    file: Rc<DmaFile>,
    /// What the archive's records look like, decided once when the file was opened
    format: ArchiveFormat,
}

impl OpenArchive {
    /// What the archive's records look like
    #[must_use]
    pub fn format(&self) -> ArchiveFormat {
        self.format
    }

    /// Let this holder's share of the archive go
    ///
    /// The last holder closes the file through the ring; any other drops its share, which costs
    /// no operation. A share dropped without this is closed by glommio on its next I/O cycle, and
    /// never once its executor stops, so every holder releases on its way out.
    pub async fn release(self) -> Result<(), ServerError> {
        // the file is closed only when no other holder shares it
        self.file.close_rc().await?;
        Ok(())
    }
}

impl AsRawFd for OpenArchive {
    /// The descriptor every holder of this archive shares
    fn as_raw_fd(&self) -> RawFd {
        self.file.as_raw_fd()
    }
}

/// What the archives of one table have seen of their own integrity
///
/// Counted on the map because it is the one thing every reader of a table's archives on a
/// shard shares - the loader, the compactor and the direct reads - and reported through the
/// shard's replication report ([F44](../../../../../../docs/src/features/repair.md)).
#[derive(Debug, Default)]
pub struct IntegrityCounters {
    /// Reads of format 1 records, which nothing could verify
    pub unverified_reads: Cell<u64>,
    /// Reads whose payload did not hash to its checksum
    pub checksum_failures: Cell<u64>,
    /// Archives an archive pass found the map naming whose file is not there, each once
    /// ([Resolved #361](../../../../../../docs/src/appendix/resolved/lost-archive-skipped.md))
    pub archives_missing: Cell<u64>,
    /// Pages of fields alone that read a partition's whole record because its fields record was lost
    /// or failed its checksum ([F155](../../../../../../docs/src/features/listing-fields-apart.md))
    pub fields_fallbacks: Cell<u64>,
}

/// An entry for a partitions data in an archive
#[derive(Debug, Archive, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
pub struct ArchiveEntry {
    /// The key to this partition
    pub key: u64,
    /// The id of the archive this partition is on
    pub archive: Uuid,
    /// The start of this partitions data
    pub offset: u64,
    /// The length of this partitions data
    pub size: usize,
}

/// What decides whether a table's merges write the formats a build before them cannot read: fields
/// records ([F155](../../../../../../docs/src/features/listing-fields-apart.md)), a partition in
/// more records than a slot names a cell each, its pieces packed
/// ([O164](../../../../../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)),
/// and a chain's live rows kept in its slot
/// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
#[derive(Clone)]
pub enum FieldsGate {
    /// A standalone node, whose archives no other build reads: always
    Standalone,
    /// A cluster node: once the map it holds has each format's wire activated
    Cluster(crate::server::map::MapCell),
}

impl std::fmt::Debug for FieldsGate {
    /// Which gate this is, without the map a cluster node's holds
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // the map is the shard's, and says nothing about the gate
        match self {
            FieldsGate::Standalone => formatter.write_str("Standalone"),
            FieldsGate::Cluster(_) => formatter.write_str("Cluster"),
        }
    }
}

/// The most records a partition's whole rows are written in: its base and the pieces after it
///
/// An index page names a partition's pieces packed in runs past what its slot names a cell each, so
/// a base continues in at most 944 pieces, which leaves a page's room for sixteen fragments over
/// them; a partition larger than this many bounded records has its records grown to fit
/// ([F133](../../../../../../docs/src/features/bounded-records.md),
/// [O164](../../../../../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)).
/// A cluster writes this many only once [`PACKED_PIECES_WIRE_VERSION`](crate::shared::protocol::PACKED_PIECES_WIRE_VERSION)
/// is activated ([`ArchiveMap::base_records`]).
pub const MAX_BASE_RECORDS: usize = 945;

/// The most records a partition is written in while its pieces are named a cell each: a slot counts
/// them in the seven bits its flags byte has free, so 127 pieces after its base (F133)
pub const UNPACKED_BASE_RECORDS: usize = 128;

/// The different kinds of map intents
#[derive(Debug, PartialEq, Eq)]
pub enum MapIntentKinds {
    DeleteArchive,
    Entry,
    Remove,
    Chain,
    Pieces,
    Fields,
    Counted,
}

/// An intent line for our map intent log
///
/// New variants must be appended, since the discriminants of the existing ones
/// are what already written intent logs are read back with.
#[derive(Debug, Archive, Deserialize, Serialize)]
pub enum MapIntent {
    /// An archive has been deleted and is no longer in use
    DeleteArchive(Uuid),
    /// A new entry for partition in an archive
    Entry(ArchiveEntry),
    /// A partition has been pruned and no longer has data in any archive
    Remove(u64),
    /// A partition's whole chain: its base record and the fragments written over it, oldest first
    ///
    /// The whole chain rather than the fragment appended, so replaying an intent twice - a
    /// log folded into a map whose deletion a crash stopped - lands on the same chain instead
    /// of applying a fragment twice, which would put an older fragment's rows back over a
    /// newer one's ([F61](../../../../../../docs/src/features/fragmented-partitions.md)).
    ///
    /// A chain whose base is one record, as every chain was before
    /// [F133](../../../../../../docs/src/features/bounded-records.md), so a log of chains without
    /// pieces is the same bytes it always was.
    Chain(LoggedChain),
    /// A partition's whole chain whose base continues in pieces: its base record, the pieces its rows
    /// continue in, and the fragments written over them, oldest first
    /// ([F133](../../../../../../docs/src/features/bounded-records.md))
    ///
    /// Boxed, so the archived enum is no larger than it was before this variant: a reader finds an
    /// intent's root at its frame's end less the enum's size, and a larger enum would read every
    /// intent an older build logged eight bytes early, as no intent at all.
    Pieces(Box<LoggedPieces>),
    /// A partition's whole chain with a fields record beside its base
    /// ([F155](../../../../../../docs/src/features/listing-fields-apart.md))
    ///
    /// Boxed for `Pieces`' reason. A build before it reads a `Fields` frame as the end of the log,
    /// which is why no node writes a fields record until `FIELDS_WIRE_VERSION` is activated.
    Fields(Box<LoggedFields>),
    /// A partition's whole chain with the live rows of its base and pieces its writer counted
    /// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)):
    /// a sorted partition's, a whole record or in pieces, with any fragments over them
    ///
    /// Boxed for `Pieces`' reason. A build before it reads a `Counted` frame as the end of the log,
    /// which is why no cluster node counts a chain's rows until `ROW_COUNTS_WIRE_VERSION` is activated.
    Counted(Box<LoggedCounted>),
}

/// A chain as a `Chain` intent logs it: a base of one record and its fragments
///
/// Field for field what a chain was archived as before pieces, so every intent log written before
/// [F133](../../../../../../docs/src/features/bounded-records.md) reads back as it was written.
/// Never change its fields: the bytes are pinned by `a_logged_chain_is_the_bytes_it_always_was`.
#[derive(Debug, Archive, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct LoggedChain {
    /// The partition's base record, a whole partition
    pub base: ArchiveEntry,
    /// The fragments written over the base, oldest first
    pub fragments: Vec<ArchiveEntry>,
}

/// A chain as a `Pieces` intent logs it: a base, the pieces it continues in, and its fragments
#[derive(Debug, Archive, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct LoggedPieces {
    /// The partition's first record
    pub base: ArchiveEntry,
    /// The records its rows continue in after the base, in sort order
    pub pieces: Vec<ArchiveEntry>,
    /// The fragments written over the base and its pieces, oldest first
    pub fragments: Vec<ArchiveEntry>,
}

/// A chain as a `Fields` intent logs it: a base, its pieces and fragments, and the fields record
/// beside them (F155)
///
/// Never change its fields: the bytes are pinned by `a_logged_fields_chain_is_pinned`.
#[derive(Debug, Archive, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct LoggedFields {
    /// The partition's first record
    pub base: ArchiveEntry,
    /// The records its rows continue in after the base, in sort order
    pub pieces: Vec<ArchiveEntry>,
    /// The fragments written over the base and its pieces, oldest first
    pub fragments: Vec<ArchiveEntry>,
    /// The partition archived with the bytes its row keeps apart left out
    pub fields: ArchiveEntry,
}

/// A chain as a `Counted` intent logs it: a base, its pieces and fragments, and the live rows of the base
/// and its pieces (O203)
///
/// Never change its fields: the bytes are pinned by `a_logged_counted_chain_is_pinned`.
#[derive(Debug, Archive, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct LoggedCounted {
    /// The partition's first record
    pub base: ArchiveEntry,
    /// The records its rows continue in after the base, in sort order
    pub pieces: Vec<ArchiveEntry>,
    /// The fragments written over the base and its pieces, oldest first
    pub fragments: Vec<ArchiveEntry>,
    /// The live rows of its base and pieces, never its fragments'
    pub rows: u32,
}

/// A partition written as a base record, the pieces its rows continue in, and the fragments merged
/// over them since
///
/// A partition no larger than a merge's record bound is its base alone. A larger sorted one is
/// written as its base and pieces, each a whole partition of the rows after the record before it in
/// sort order, with no tombstone, so every record a reader verifies or folds is bounded
/// ([F133](../../../../../../docs/src/features/bounded-records.md)). Fragments lie over all of them
/// ([F61](../../../../../../docs/src/features/fragmented-partitions.md)).
///
/// A partition of one record with nothing over it may have a fields record beside it: the same
/// partition archived with the bytes its row keeps apart left out, which only a walk that asks for
/// fields alone reads ([F155](../../../../../../docs/src/features/listing-fields-apart.md)). The base is
/// always the whole partition, so every other reader reads it as it always did, and `records`,
/// `is_single` and `bytes` are what a fold reads, never the fields record; `held_records` and
/// `held_bytes` are what an archive holds of the partition, which a counter, a sweep or a move names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainEntry {
    /// The partition's first record: the whole partition when it has no pieces
    pub base: ArchiveEntry,
    /// The records the base's rows continue in, in sort order, each after the one before it
    pub pieces: Vec<ArchiveEntry>,
    /// The fragments written over the base and its pieces, oldest first
    pub fragments: Vec<ArchiveEntry>,
    /// The partition's fields record, beside a base of one record with nothing over it (F155)
    pub fields: Option<ArchiveEntry>,
    /// The live rows of its base and pieces, as the writer that wrote them counted them, never its
    /// fragments', which a count reads past; none where nothing counted them: an unsorted partition, one
    /// written before its map counted rows, or one a writer could not count
    /// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    pub rows: Option<u32>,
}

impl ChainEntry {
    /// A partition of one whole record
    ///
    /// # Arguments
    ///
    /// * `base` - Its record
    #[must_use]
    pub fn single(base: ArchiveEntry) -> Self {
        // no pieces, nothing written over it, no fields record and nothing counted
        ChainEntry {
            base,
            pieces: Vec::new(),
            fragments: Vec::new(),
            fields: None,
            rows: None,
        }
    }

    /// The same chain with the live rows of its base and pieces, or none (O203)
    ///
    /// # Arguments
    ///
    /// * `rows` - Its base's and pieces' live rows, if they were counted
    #[must_use]
    pub fn with_rows(mut self, rows: Option<u32>) -> Self {
        // a count of its records as written, which a fragment over them never moves
        self.rows = rows;
        self
    }

    /// The same chain with a fields record beside it, or none
    ///
    /// # Arguments
    ///
    /// * `fields` - The fields record
    #[must_use]
    pub fn with_fields(mut self, fields: Option<ArchiveEntry>) -> Self {
        // a fields record only ever lies beside a base of one record, as `fields_view` reads it
        self.fields = fields;
        self
    }

    /// The chain a walk of fields alone reads: its fields record as a partition of one record, or
    /// none when it has none or anything lies over its base (F155)
    #[must_use]
    pub fn fields_view(&self) -> Option<ChainEntry> {
        // a fields record beside pieces or fragments describes no partition a fold would make
        if !self.pieces.is_empty() || !self.fragments.is_empty() {
            return None;
        }
        self.fields.map(ChainEntry::single)
    }

    /// Whether the partition is one record: no pieces and no fragments
    ///
    /// A fields record beside the base does not count: the base is the whole partition.
    #[must_use]
    pub fn is_single(&self) -> bool {
        // a chain of anything more is read and folded record by record
        self.pieces.is_empty() && self.fragments.is_empty()
    }

    /// Every record an archive holds of the partition: what a fold takes, then its fields record
    ///
    /// What a counter of an archive's live bytes, a sweep's names and a move of its records read;
    /// never what a fold reads, which is `records` (F155).
    pub fn held_records(&self) -> impl Iterator<Item = &ArchiveEntry> {
        // the fold's records first, the fields record last
        self.records().chain(self.fields.iter())
    }

    /// The payload bytes of every record an archive holds of the partition, its fields record's too
    #[must_use]
    pub fn held_bytes(&self) -> u64 {
        // what the partition takes of its archives
        self.held_records().map(|record| record.size as u64).sum()
    }

    /// Every record of the partition in the order a fold takes them: the base, its pieces, then its
    /// fragments oldest first, and never its fields record
    pub fn records(&self) -> impl Iterator<Item = &ArchiveEntry> {
        // a fold of a piece adds its rows and a fragment's lays its own over them
        std::iter::once(&self.base)
            .chain(self.pieces.iter())
            .chain(self.fragments.iter())
    }

    /// The records that hold the partition's rows as last written whole: its base and its pieces
    pub fn base_records(&self) -> impl Iterator<Item = &ArchiveEntry> {
        // the base first, then each piece in sort order
        std::iter::once(&self.base).chain(self.pieces.iter())
    }

    /// The payload bytes of the base and its pieces
    #[must_use]
    pub fn base_bytes(&self) -> usize {
        // what the partition took when last written whole
        self.base_records().map(|record| record.size).sum()
    }

    /// The payload bytes of every record of the partition
    #[must_use]
    pub fn bytes(&self) -> u64 {
        // what a read of the whole chain reads
        self.records().map(|record| record.size as u64).sum()
    }
}

impl From<LoggedChain> for ChainEntry {
    /// A logged chain of a base of one record
    fn from(logged: LoggedChain) -> Self {
        // nothing continues its base, and it has no fields record
        ChainEntry {
            base: logged.base,
            pieces: Vec::new(),
            fragments: logged.fragments,
            fields: None,
            rows: None,
        }
    }
}

impl From<LoggedPieces> for ChainEntry {
    /// A logged chain whose base continues in pieces
    fn from(logged: LoggedPieces) -> Self {
        // every record as it was logged
        ChainEntry {
            base: logged.base,
            pieces: logged.pieces,
            fragments: logged.fragments,
            fields: None,
            rows: None,
        }
    }
}

impl From<LoggedFields> for ChainEntry {
    /// A logged chain with a fields record beside its base
    fn from(logged: LoggedFields) -> Self {
        // every record as it was logged, the fields record beside them
        ChainEntry {
            base: logged.base,
            pieces: logged.pieces,
            fragments: logged.fragments,
            fields: Some(logged.fields),
            rows: None,
        }
    }
}

impl From<LoggedCounted> for ChainEntry {
    /// A logged chain with the live rows of its base and pieces (O203)
    fn from(logged: LoggedCounted) -> Self {
        // every record as it was logged, and its rows
        ChainEntry {
            base: logged.base,
            pieces: logged.pieces,
            fragments: logged.fragments,
            fields: None,
            rows: Some(logged.rows),
        }
    }
}

impl MapIntent {
    /// The intent that logs a partition's whole chain: `Chain` while its base is one record, so a
    /// log holds the bytes it always held, `Pieces` once it continues in pieces, `Fields` once a
    /// fields record lies beside it (F155), and `Counted` once its writer counted its rows (O203)
    ///
    /// # Arguments
    ///
    /// * `chain` - The chain
    #[must_use]
    pub fn of_chain(chain: &ChainEntry) -> Self {
        // a counted chain has a form of its own, which no older build reads; only a sorted partition
        // is counted, and only an unsorted one keeps a fields record
        if let Some(rows) = chain.rows {
            debug_assert!(chain.fields.is_none(), "a counted chain has no fields record");
            return MapIntent::Counted(Box::new(LoggedCounted {
                base: chain.base,
                pieces: chain.pieces.clone(),
                fragments: chain.fragments.clone(),
                rows,
            }));
        }
        // a fields record has a form of its own, which no older build reads
        if let Some(fields) = chain.fields {
            return MapIntent::Fields(Box::new(LoggedFields {
                base: chain.base,
                pieces: chain.pieces.clone(),
                fragments: chain.fragments.clone(),
                fields,
            }));
        }
        // a base of one record logs as every chain logged before pieces
        if chain.pieces.is_empty() {
            return MapIntent::Chain(LoggedChain {
                base: chain.base,
                fragments: chain.fragments.clone(),
            });
        }
        MapIntent::Pieces(Box::new(LoggedPieces {
            base: chain.base,
            pieces: chain.pieces.clone(),
            fragments: chain.fragments.clone(),
        }))
    }

    /// The chain a `Chain`, a `Pieces`, a `Fields` or a `Counted` intent logs, none for any other intent
    #[must_use]
    pub fn chain(&self) -> Option<ChainEntry> {
        // any form of a whole chain
        match self {
            MapIntent::Chain(logged) => Some(ChainEntry::from(logged.clone())),
            MapIntent::Pieces(logged) => Some(ChainEntry::from((**logged).clone())),
            MapIntent::Fields(logged) => Some(ChainEntry::from((**logged).clone())),
            MapIntent::Counted(logged) => Some(ChainEntry::from((**logged).clone())),
            MapIntent::DeleteArchive(_) | MapIntent::Entry(_) | MapIntent::Remove(_) => None,
        }
    }

    /// Create a new archive entry MapIntent variant
    ///
    /// # Arguments
    ///
    /// * `key` - The key for this partition
    /// * `archive` - The id for the archive that contains this partition
    /// * `offset` - The start byte for this archive
    /// * `size` - The length of this partitions data in bytes
    pub fn entry(key: u64, archive: Uuid, offset: u64, size: usize) -> Self {
        // create a new archive entry
        let entry = ArchiveEntry {
            key,
            archive,
            offset,
            size,
        };
        // wrap our entry in our map intent enum
        MapIntent::Entry(entry)
    }

    /// Ensure that an intent is of a certain kind
    ///
    /// # Arguments
    ///
    /// * `kind` - The kind to compare against
    pub fn is_kind(&self, kind: MapIntentKinds) -> bool {
        match self {
            MapIntent::DeleteArchive(_) => kind == MapIntentKinds::DeleteArchive,
            MapIntent::Entry(_) => kind == MapIntentKinds::Entry,
            MapIntent::Remove(_) => kind == MapIntentKinds::Remove,
            MapIntent::Chain(_) => kind == MapIntentKinds::Chain,
            MapIntent::Pieces(_) => kind == MapIntentKinds::Pieces,
            MapIntent::Fields(_) => kind == MapIntentKinds::Fields,
            MapIntent::Counted(_) => kind == MapIntentKinds::Counted,
        }
    }
}

/// Each archive's length as the disk has it, or what kind of failure reading it met, filled as
/// a replay's entries name them
type ArchiveLengths = HashMap<Uuid, Result<u64, std::io::ErrorKind>>;

/// An intent as a replay takes it: a whole chain in either of its logged forms, or any other
enum Replayed {
    /// A `Chain` or a `Pieces` intent's chain
    Chain(ChainEntry),
    /// Every other intent
    Other(MapIntent),
}

/// Whether an entry's record lies inside its archive, as the archive is on disk
///
/// An archive that is not there is kept: that is another failure, reported loudly where the
/// record is read.
///
/// # Arguments
///
/// * `entry` - The entry
/// * `archive_dir` - The directory the table's archives are in
/// * `lengths` - The archives' lengths read so far, filled as they are needed
fn within_archive(entry: &ArchiveEntry, archive_dir: &Path, lengths: &mut ArchiveLengths) -> bool {
    // each archive's length is read once, and why it could not be is kept
    let length = *lengths.entry(entry.archive).or_insert_with(|| {
        std::fs::metadata(archive_dir.join(entry.archive.to_string()))
            .map(|meta| meta.len())
            .map_err(|error| error.kind())
    });
    match length {
        Ok(length) => entry.offset + entry.size as u64 <= length,
        Err(_) => true,
    }
}

/// Whether an archive a replayed entry names is on disk, as far as reading its length could tell
///
/// Only an archive whose file is not there is left out of the archives a map knows: its entries are
/// still applied, so a read of them says the archive is missing by name, but no archive pass
/// opens it and nothing names a file that does not exist
/// ([Resolved #361](../../../../../../docs/src/appendix/resolved/lost-archive-skipped.md)). One
/// whose length could not be read for another reason is known, as it was.
///
/// # Arguments
///
/// * `archive` - The archive
/// * `lengths` - The archives' lengths, read by `within_archive` before this is asked
fn on_disk(archive: &Uuid, lengths: &ArchiveLengths) -> bool {
    !matches!(lengths.get(archive), Some(Err(std::io::ErrorKind::NotFound)))
}

/// All archives sorted by how much of it is used
///
/// Only the bytes each archive holds: the entries of an archive are gathered when it is
/// compacted, never for every archive at once
/// ([O68](../../../../../../docs/src/appendix/optimizations.md#o68-every-archive-compaction-copies-the-shards-whole-partition-index)).
pub struct SortedUsageMap {
    /// This shards archive ids sorted by total used bytes
    pub sorted: BTreeMap<usize, Vec<Uuid>>,
}

impl SortedUsageMap {
    /// Create a new sorted usage map
    pub fn new() -> Self {
        SortedUsageMap {
            sorted: BTreeMap::default(),
        }
    }
}

impl Default for SortedUsageMap {
    /// An empty map
    fn default() -> Self {
        Self::new()
    }
}

impl<N: TableNameSupport> From<&FullArchiveMap<N>> for FilteredFullArchiveMap<N, ArchiveMap> {
    /// Filter a full archive map down to just a specfic storage engines maps
    ///
    /// # Arguments
    ///
    /// * `full` - The full archive map to filter
    fn from(full: &FullArchiveMap<N>) -> Self {
        // create a map to store our filesystem maps in
        let mut filtered: HashMap<N, Arc<ArchiveMap>> = HashMap::default();
        // step over all of our maps
        for (name, map) in full.map.borrow().iter() {
            // only add filesystem maps
            let ArchiveMapKinds::FileSystem(fs_map) = &*map;
            // add this filesystem map to our filtered map
            filtered.insert(*name, fs_map.clone());
        }
        // return only the filesystem maps
        FilteredFullArchiveMap {
            map: RefCell::new(filtered),
        }
    }
}

impl<N: TableNameSupport> FilteredFullArchiveMap<N, ArchiveMap> {
    /// Get the archive map for a single table
    ///
    /// The handle is cloned out rather than borrowed, so a caller that goes on to await
    /// against it is not holding a `RefCell` borrow of this map while it does.
    ///
    /// # Arguments
    ///
    /// * `table_name` - The name of the table to get the archive map of
    pub fn get_table_map(&self, table_name: N) -> Result<Arc<ArchiveMap>, ServerError> {
        // get this tables archive map, cloning the handle so the borrow ends here
        match self.map.borrow().get(&table_name) {
            Some(table_map) => Ok(table_map.clone()),
            None => Err(ServerError::Shoal(ShoalError::TableMapMissing)),
        }
    }
}

/// Check whether a failed open means the file was not there
///
/// Glommio reports the same errno in two shapes depending on whether it had a path to attach
/// to it, and an open by path can come back as either, so both have to be unwrapped to the
/// `std::io::Error` underneath before its kind means anything.
///
/// # Arguments
///
/// * `error` - The error an open failed with
pub(crate) fn is_not_found(error: &GlommioError<()>) -> bool {
    // unwrap whichever shape this error came back in and ask what its errno was
    match error {
        GlommioError::IoError(source) | GlommioError::EnhancedIoError { source, .. } => {
            source.kind() == std::io::ErrorKind::NotFound
        }
        // every other glommio error is about something other than the file not being there
        _ => false,
    }
}

/// What a table's archives hold per tablet, indexed by tablet
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TabletUsage {
    /// The archived bytes of every partition of each tablet
    pub bytes: Vec<u64>,
    /// How many archived partitions each tablet holds
    pub partitions: Vec<u64>,
    /// How many of them are chains, a base with fragments over it
    /// ([F61](../../../../../../docs/src/features/fragmented-partitions.md))
    pub chained: Vec<u64>,
}

/// The maps made in this process so far, so each map's usage counters are versioned apart from
/// every other's, a map made again in a dropped one's place among them
static USAGE_MAPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Which state a map's usage counters are in: the map, and how many changes it has made to them
///
/// Two versions are equal only when they are one map's counters unchanged, so a sum taken over
/// them at one version holds while the version does
/// ([O199](../../../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageVersion {
    /// The map, numbered apart from every other map this process made
    map: u64,
    /// How many changes it has made to its counters
    changes: u64,
}

/// What a table's archives hold over a set of its tablets, summed: a group's share of them
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GroupUsage {
    /// The archived bytes of every partition of those tablets
    pub bytes: u64,
    /// How many archived partitions those tablets hold
    pub partitions: u64,
    /// How many of them are chains, a base with fragments over it
    pub chained: u64,
}

impl TabletUsage {
    /// Nothing held on any tablet
    #[must_use]
    pub fn empty() -> Self {
        TabletUsage {
            bytes: vec![0u64; crate::server::ring::TABLET_COUNT],
            partitions: vec![0u64; crate::server::ring::TABLET_COUNT],
            chained: vec![0u64; crate::server::ring::TABLET_COUNT],
        }
    }

    /// What these tablets hold, summed, a tablet past the counters counting nothing
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets to sum over
    #[must_use]
    pub fn over(&self, tablets: &[u16]) -> GroupUsage {
        // a figure per tablet summed over the tablets asked for
        let sum = |per_tablet: &[u64]| -> u64 {
            tablets
                .iter()
                .map(|tablet| per_tablet.get(usize::from(*tablet)).copied().unwrap_or(0))
                .sum()
        };
        GroupUsage {
            bytes: sum(&self.bytes),
            partitions: sum(&self.partitions),
            chained: sum(&self.chained),
        }
    }

    /// What every tablet holds, summed
    #[must_use]
    pub fn total(&self) -> GroupUsage {
        GroupUsage {
            bytes: self.bytes.iter().sum(),
            partitions: self.partitions.iter().sum(),
            chained: self.chained.iter().sum(),
        }
    }

    /// Count a partition's entry onto its tablet
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `entry` - Its entry
    fn add(&mut self, key: u64, entry: &ArchiveEntry) {
        let tablet = crate::server::ring::Ring::tablet_of(key);
        self.bytes[tablet] += u64::try_from(entry.size).unwrap_or(u64::MAX);
        self.partitions[tablet] += 1;
    }

    /// Take a partition's entry off its tablet
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `entry` - The entry it was counted with
    fn remove(&mut self, key: u64, entry: &ArchiveEntry) {
        let tablet = crate::server::ring::Ring::tablet_of(key);
        self.bytes[tablet] =
            self.bytes[tablet].saturating_sub(u64::try_from(entry.size).unwrap_or(u64::MAX));
        self.partitions[tablet] = self.partitions[tablet].saturating_sub(1);
    }

    /// Count a partition's whole chain onto its tablet: one partition, every record's bytes, and a
    /// chain once if it has fragments
    ///
    /// A piece is bytes of the partition and not another partition, and a partition in pieces with
    /// no fragment is no chain in [F61](../../../../../../docs/src/features/fragmented-partitions.md)'s
    /// sense, so `chained` counts only what a fold of fragments costs a reader
    /// ([F133](../../../../../../docs/src/features/bounded-records.md)).
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - Its chain
    fn add_chain(&mut self, key: u64, chain: &ChainEntry) {
        // the partition by its base, then the bytes of every record after it and of its fields
        // record, which its archive holds too (F155)
        self.add(key, &chain.base);
        let tablet = crate::server::ring::Ring::tablet_of(key);
        for record in chain.pieces.iter().chain(chain.fragments.iter()).chain(chain.fields.iter()) {
            self.bytes[tablet] += u64::try_from(record.size).unwrap_or(u64::MAX);
        }
        // a chain is counted once, however long
        if !chain.fragments.is_empty() {
            self.chained[tablet] += 1;
        }
    }

    /// Take a partition's whole chain off its tablet
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - The chain it was counted with
    fn remove_chain(&mut self, key: u64, chain: &ChainEntry) {
        // the partition by its base, then the bytes of every record after it and of its fields record
        self.remove(key, &chain.base);
        let tablet = crate::server::ring::Ring::tablet_of(key);
        for record in chain.pieces.iter().chain(chain.fragments.iter()).chain(chain.fields.iter()) {
            self.bytes[tablet] = self.bytes[tablet]
                .saturating_sub(u64::try_from(record.size).unwrap_or(u64::MAX));
        }
        if !chain.fragments.is_empty() {
            self.chained[tablet] = self.chained[tablet].saturating_sub(1);
        }
    }
}

/// Fold a partition's base record and the records after it into one partition's archived bytes
///
/// The map holds no partition type, so the table's storage hands it this when the map is
/// opened for a table whose partitions can be written as fragments
/// ([F61](../../../../../../docs/src/features/fragmented-partitions.md)). The records after the
/// base are its pieces and then its fragments, oldest first: a piece holds rows no record before it
/// holds and no tombstone, so folding it adds its rows, and a partition in pieces is folded by the
/// same function ([F133](../../../../../../docs/src/features/bounded-records.md)).
pub type FoldFn = fn(&[u8], &[&[u8]]) -> Result<rkyv::util::AlignedVec, ServerError>;

/// Check one record's bytes as the table's partition type, set by the table where that type is known,
/// so the loader validates a get's pieces in its own task, a step between each, and the shard's loop
/// only makes each an archive
/// ([O165](../../../../../../docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call))
pub type CheckFn = fn(ReadResult) -> CheckedRecord;

/// Deserialize one checked record of a merge read as the table's partition type and join it onto the
/// records decoded before it, set by the table where that type is known, so the loader decodes a get's
/// merge in its own task, a step a piece, and the shard's loop only replays its resident rows over it
/// ([O201](../../../../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
pub type DecodeFn = fn(Option<DecodedPieces>, CheckedRecord) -> Result<DecodedPieces, CheckRefused>;

/// Deserialize one checked fragment of a chain of pieces as the table's partition type and fold it over the
/// partition its pieces were decoded into, set by the table where that type is known, so the loader folds a
/// get's chain of pieces in its own task, a step a fragment, and the shard's loop deserializes none of it
/// ([O228](../../../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
pub type FragmentFoldFn = fn(DecodedPieces, CheckedRecord) -> Result<DecodedPieces, CheckRefused>;

/// A partition a get's read found, before its pieces are checked
/// ([F133](../../../../../../docs/src/features/bounded-records.md), O165)
#[derive(Debug)]
pub enum Loadable {
    /// One whole partition: its one record, or its chain folded
    Whole(PartitionBytes),
    /// The records of a partition in pieces with no fragment over them, in sort order, each verified
    /// against its checksum and held as it lies, more than one, none checked yet
    Pieces(Vec<ReadResult>),
    /// The records of a partition in pieces with fragments over them, each verified against its checksum and
    /// held as it lies, none checked yet: the loader checks and decodes each piece, then checks each fragment
    /// and folds it over them, a step each ([O228](../../../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
    Chain {
        /// Its base and the pieces its rows continue in, in sort order, more than one
        pieces: Vec<ReadResult>,
        /// The fragments written over them, oldest first, at least one
        fragments: Vec<ReadResult>,
    },
}

/// How a declared table's archived record, a whole partition at its alignment, is made into its order
/// index entry, set by the table where its row type is known, so a compactor that installs or drops a
/// tablet's records makes its entries again ([F165](../../../../../../docs/src/features/order-index-carried.md))
///
/// Writes the entry's encoding and cover, and says whether the record holds a live row.
pub type OrderEncodeFn =
    fn(&[u8], u64, &mut Vec<u8>, &mut Vec<u8>) -> Result<bool, crate::shared::order::OrderEntryError>;

/// The inclusive range of partition keys one tablet holds
///
/// A tablet is the top bits of a key ([`crate::server::ring::Ring::tablet_of`]), so its keys are
/// one contiguous range and the paged index, sorted by key, holds each tablet's entries together.
///
/// # Arguments
///
/// * `tablet` - The tablet
#[must_use]
pub fn tablet_range(tablet: u16) -> (u64, u64) {
    // the placement rule's, which a walk of a tablet reads its range by too
    crate::shared::placement::tablet_range(tablet)
}

/// The live records an archive pass found in each archive it is compacting
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ArchiveContents {
    /// The partitions of one record whose record is in the archive
    ///
    /// A chained partition's base is never here: it is moved by folding its whole chain, since a
    /// whole record in its place would end the chain. Nor is one with a fields record, which is
    /// moved with its chain so the fields record is made again or carried (F155).
    pub records: Vec<ArchiveEntry>,
    /// The live rows of each of those records whose writer counted them, by partition
    /// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)),
    /// which a move of the record carries, so the map holds what it held
    pub rows: HashMap<u64, u32>,
    /// The chains with any record in the archive, base, piece, fragment or fields record
    pub chains: Vec<ChainEntry>,
}

/// Every record of one partition's chain as read, each verified apart and none folded
/// ([F133](../../../../../../docs/src/features/bounded-records.md))
///
/// Each record is held as its reader holds it: where glommio's read left it on its executor, or
/// for a walk in a buffer of the heap's that may cross to another thread with its page
/// ([F134](../../../../../../docs/src/features/walked-records-uncopied.md)).
#[derive(Debug)]
pub struct ChainRead<B = ReadResult> {
    /// The chain the records were read from, which may be where a moved partition was followed to
    pub chain: ChainEntry,
    /// The base's payload and each piece's after it, in sort order, never empty
    pub base: Vec<B>,
    /// Each fragment's payload, oldest first
    pub fragments: Vec<B>,
}

/// How a reader of a chain reads each record of it: into glommio's own buffer, which never leaves
/// its executor, or into a buffer of the heap's a walk's page carries to another thread (F134)
pub trait RecordRead: Sized {
    /// Read one record of a map, verified as every read of a record is
    ///
    /// The read's own future, never one wrapped around it, so a chain read this way nests no
    /// deeper than it did before it was generic.
    ///
    /// # Arguments
    ///
    /// * `map` - The archive map
    /// * `entry` - Where the record is
    fn read_from<'a>(
        map: &'a ArchiveMap,
        entry: &'a ArchiveEntry,
    ) -> impl std::future::Future<Output = Result<Self, ServerError>> + 'a;
}

impl RecordRead for ReadResult {
    /// The record where glommio's read left it
    fn read_from<'a>(
        map: &'a ArchiveMap,
        entry: &'a ArchiveEntry,
    ) -> impl std::future::Future<Output = Result<Self, ServerError>> + 'a {
        // the read every get, merge and cut makes
        map.read_record(entry)
    }
}

impl RecordRead for RecordBytes {
    /// The record in a heap buffer of its own, which may cross to another thread
    fn read_from<'a>(
        map: &'a ArchiveMap,
        entry: &'a ArchiveEntry,
    ) -> impl std::future::Future<Output = Result<Self, ServerError>> + 'a {
        // the read a walk makes (F134)
        map.read_record_shared(entry)
    }
}

impl<B: std::ops::Deref<Target = [u8]>> ChainRead<B> {
    /// The payload bytes every record of the chain holds
    #[must_use]
    pub fn len(&self) -> usize {
        // the base and its pieces, then the fragments
        self.base.iter().chain(self.fragments.iter()).map(|read| read.len()).sum()
    }

    /// Whether the chain's records hold no bytes, which no written record does
    #[must_use]
    pub fn is_empty(&self) -> bool {
        // a record is never empty, so neither is a chain of them
        self.len() == 0
    }
}



/// The most fragments' spans one table's map keeps for its scans' pages
/// ([O172](../../../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
pub const FRAGMENT_SPANS: usize = 256;

/// The most bytes of sort keys one table's map keeps in its fragments' spans (O172)
pub const FRAGMENT_SPAN_BYTES: usize = 64 << 10;

/// The most bytes of sort keys one fragment's span may take and still be kept (O172)
pub const FRAGMENT_SPAN_MOST: usize = 4 << 10;

/// The first and last archived sort keys of a fragment over a sorted partition, tombstones' included,
/// which a scan's page reads the fragment by only where they meet its window (O172)
#[derive(Debug)]
pub struct FragmentSpan {
    /// Its first sort key, as its table archives one
    pub first: rkyv::util::AlignedVec,
    /// Its last sort key
    pub last: rkyv::util::AlignedVec,
}

/// The spans of the fragments a table's scans have read on this shard, by where each fragment lies
/// (O172)
///
/// A record is never rewritten in place and an archive's id is never used again, so where a fragment
/// lies names its rows for good: a span kept here goes stale once its fragment is folded away, and is
/// never wrong. It holds at most [`FRAGMENT_SPANS`] spans and [`FRAGMENT_SPAN_BYTES`] of their keys,
/// the oldest let go first.
#[derive(Debug, Default)]
pub struct FragmentSpans {
    /// Each span, by its fragment's archive and offset
    spans: HashMap<(Uuid, u64), Rc<FragmentSpan>>,
    /// Their places, oldest first
    order: std::collections::VecDeque<(Uuid, u64)>,
    /// The bytes of the keys held
    bytes: usize,
}

impl FragmentSpans {
    /// The span of the fragment that lies at an entry, if a page learned it
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the fragment lies
    #[must_use]
    pub fn get(&self, entry: &ArchiveEntry) -> Option<Rc<FragmentSpan>> {
        // by its archive and its place in it
        self.spans.get(&(entry.archive, entry.offset)).cloned()
    }

    /// Keep the span of the fragment that lies at an entry, letting the oldest go to stay within the
    /// bounds; a span past [`FRAGMENT_SPAN_MOST`] is not kept
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the fragment lies
    /// * `first` - Its first sort key
    /// * `last` - Its last sort key
    pub fn remember(&mut self, entry: &ArchiveEntry, first: rkyv::util::AlignedVec, last: rkyv::util::AlignedVec) {
        let place = (entry.archive, entry.offset);
        let size = first.len() + last.len();
        // too large to be worth its room, or kept already
        if size > FRAGMENT_SPAN_MOST || self.spans.contains_key(&place) {
            return;
        }
        // the oldest let go until this one fits beside the rest
        while self.spans.len() >= FRAGMENT_SPANS || self.bytes + size > FRAGMENT_SPAN_BYTES {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(span) = self.spans.remove(&oldest) {
                self.bytes -= span.first.len() + span.last.len();
            }
        }
        self.bytes += size;
        self.order.push_back(place);
        self.spans.insert(place, Rc::new(FragmentSpan { first, last }));
    }

    /// How many spans are kept
    #[cfg(test)]
    #[must_use]
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// Whether none is kept
    #[cfg(test)]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// The bytes of the keys kept
    #[cfg(test)]
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

/// A merge's or an order index's writes counted as Standard I/O on the devices they reach, each in flight
/// until this drops ([F175](../../../../../../docs/src/features/latency-levels-at-a-device.md))
#[derive(Debug)]
pub struct StandardWrites<'a> {
    /// The archives' device's count and the maps' device's, each none where the writes do not reach it
    /// or the node paces nothing
    ios: [Option<DeviceIo<'a>>; 2],
}

impl StandardWrites<'_> {
    /// How many devices the writes are counted on
    #[must_use]
    pub fn devices(&self) -> usize {
        self.ios.iter().flatten().count()
    }
}

/// A map of archives for the file system storage engine
///
/// The archives, their handles and formats, what they hold per tablet and per archive, and the
/// paged index of where every partition's records are
/// ([F76](../../../../../../docs/src/features/paged-archive-map.md)).
#[derive(Debug)]
pub struct ArchiveMap {
    /// The name of the table we are an archive map for
    table_name: String,
    /// The currently active archive id
    pub active: RefCell<Uuid>,
    /// Where every partition's records are, paged to disk
    ///
    /// Changed only through `set_partition`, `set_chain` and `remove_partition`, which keep
    /// `usage` and `archive_bytes` in step. A whole record always ends a partition's chain
    /// ([F61](../../../../../../docs/src/features/fragmented-partitions.md)).
    index: PagedIndex,
    /// How this table's partitions are folded from their chains, if they can be written as fragments
    folder: Cell<Option<FoldFn>>,
    /// How this table's records are checked as its partition type, for the loader's checks of a get's
    /// pieces (O165)
    checker: Cell<Option<CheckFn>>,
    /// How this table's checked records are deserialized and joined, for the loader's decode of a get's
    /// merge (O201)
    decoder: Cell<Option<DecodeFn>>,
    /// How this table's checked fragments are deserialized and folded over its decoded pieces, for the loader's
    /// fold of a get's chain of pieces (O228)
    fragment_folder: Cell<Option<FragmentFoldFn>>,
    /// This shard's order index of the table, when the table declares an order: kept beside the map
    /// so its compactor commits it with the archives and every reader of the map finds it
    /// ([F164](../../../../../../docs/src/features/order-index-at-apply.md))
    order: RefCell<Option<Rc<super::order_index::OrderIndex>>>,
    /// How a record of the table is made into its entry, when it declares an order (F165)
    order_encoder: Cell<Option<OrderEncodeFn>>,
    /// The pace of the device this table's archives are on, and the slot this shard counts its
    /// foreground reads in there; set once the shard's tables are made, and never on a node that
    /// answers no scans ([F119](../../../../../../docs/src/features/scan-pacing.md))
    pace: OnceCell<(Arc<TablePace>, usize)>,
    /// The pace of the device this table's maps lie on, which its order index lies beside and whose
    /// reads take it, another device's than its archives' where the roots are apart; set with `pace`
    /// ([Resolved #443](../../../../../../docs/src/appendix/resolved/ordered-index-paced-by-its-own-device.md))
    maps_pace: OnceCell<Arc<TablePace>>,
    /// The pace of the device this table's intent log is on, whose writes and syncs it counts as
    /// Standard I/O there in `pace`'s slot; set with `pace`
    /// ([F175](../../../../../../docs/src/features/latency-levels-at-a-device.md))
    log_pace: OnceCell<Arc<TablePace>>,
    /// Whether this table's merges write fields records, which its shard sets once it has its map:
    /// a standalone node's always, a cluster node's once the fields wire is activated, and a map no
    /// shard set never ([F155](../../../../../../docs/src/features/listing-fields-apart.md))
    fields_gate: OnceCell<FieldsGate>,
    /// The bytes and partitions the index holds per tablet, kept as it changes
    ///
    /// A shard's replication report asks for it on every tick, and a pass over a map of millions
    /// of partitions a few times a second was a shard core's work for nothing
    /// ([O57](../../../../../../docs/src/appendix/optimizations.md#o57-tablet-bytes-are-rescanned-from-the-whole-archive-map-on-every-report)).
    usage: RefCell<TabletUsage>,
    /// This map's number among every map this process made, for its counters' versions (O199)
    usage_map: u64,
    /// How many changes this map has made to its usage counters, which every change moves (O199)
    usage_changes: Cell<u64>,
    /// The bytes of live records each archive holds, their prefixes included, kept as it changes
    ///
    /// What an archive pass orders the archives by. It was counted by a pass over the whole
    /// index each time ([O68](../../../../../../docs/src/appendix/optimizations.md#o68-every-archive-compaction-copies-the-shards-whole-partition-index)),
    /// which a paged index would read from disk.
    archive_bytes: RefCell<HashMap<Uuid, u64>>,
    /// The archives open for reads, each shared with every read of it in flight
    ///
    /// An archive is kept here only while it is in `all_archives`, so one a pass removed is never
    /// kept again ([Resolved #342](../../../../../../docs/src/appendix/resolved/removed-archive-cached-again.md)).
    pub loaded_archives: RefCell<HashMap<Uuid, OpenArchive>>,
    /// Whether `close_all` ran, after which no archive is kept open
    closed: Cell<bool>,
    /// The widest direct I/O alignment of any archive this map has opened, zero before it has opened
    /// one: what a walk's draws size a heap read's buffer by before they read
    /// ([F134](../../../../../../docs/src/features/walked-records-uncopied.md))
    read_align: Cell<u64>,
    /// What this table's archives have seen of their own integrity
    pub integrity: IntegrityCounters,
    /// All archives this shard knows about
    pub all_archives: RefCell<HashSet<Uuid>>,
    /// The path to this shard's committed map: its manifest
    pub map_path: PathBuf,
    /// The path a manifest is written to before it is renamed over the last
    pub temp_map_path: PathBuf,
    /// The path to this shards archive map intent log
    pub intent_path: PathBuf,
    /// The config for this table
    conf: FileSystemTableConf,
    /// The spans of the fragments this table's scans have read on this shard, which a page cut inside
    /// a partition reads a fragment by only where it meets its window
    /// ([O172](../../../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
    fragment_spans: RefCell<FragmentSpans>,
}

impl ArchiveMap {
    /// The span of the fragment that lies at an entry, if a scan's page on this shard learned it (O172)
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the fragment lies
    #[must_use]
    pub fn fragment_span(&self, entry: &ArchiveEntry) -> Option<Rc<FragmentSpan>> {
        // kept by where it lies, which names its rows for good
        self.fragment_spans.borrow().get(entry)
    }

    /// Keep the span a scan's page learned of the fragment that lies at an entry (O172)
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the fragment lies
    /// * `first` - Its first sort key
    /// * `last` - Its last sort key
    pub fn remember_fragment_span(&self, entry: &ArchiveEntry, first: rkyv::util::AlignedVec, last: rkyv::util::AlignedVec) {
        // the oldest let go as the bounds say
        self.fragment_spans.borrow_mut().remember(entry, first, last);
    }

    /// Load an archive map for this shard from disk if one exists
    ///
    /// The committed manifest and the runs it names are opened, and the map's intent log is
    /// replayed over them into the delta.
    #[instrument(name = "ArchiveMap::new", skip(conf), err(Debug))]
    pub async fn new(
        shard_name: &str,
        table_name: &str,
        conf: &FileSystemTableConf,
    ) -> Result<Self, ServerError> {
        // where this shard's map, its staged manifest and its intent log are
        let map_dir = conf.get_archive_map_path(table_name);
        let temp_dir = conf.get_archive_map_temp_path(table_name);
        let mut intent_path = conf.get_archive_intent_path(table_name);
        intent_path.push(shard_name);
        // the committed index and what it counted
        let (index, state) = PagedIndex::open(&map_dir, &temp_dir, shard_name, &conf.map).await?;
        // the counters as the manifest left them, or none for a map never committed
        let usage = if state.tablet_bytes.len() == crate::server::ring::TABLET_COUNT {
            TabletUsage {
                bytes: state.tablet_bytes,
                partitions: state.tablet_partitions,
                chained: state.tablet_chained,
            }
        } else {
            TabletUsage::empty()
        };
        let map = ArchiveMap {
            table_name: table_name.to_owned(),
            active: RefCell::new(Uuid::new_v4()),
            index,
            folder: Cell::new(None),
            checker: Cell::new(None),
            decoder: Cell::new(None),
            fragment_folder: Cell::new(None),
            order: RefCell::new(None),
            order_encoder: Cell::new(None),
            pace: OnceCell::new(),
            maps_pace: OnceCell::new(),
            log_pace: OnceCell::new(),
            fields_gate: OnceCell::new(),
            usage: RefCell::new(usage),
            usage_map: USAGE_MAPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            usage_changes: Cell::new(0),
            archive_bytes: RefCell::new(state.archive_bytes.into_iter().collect()),
            loaded_archives: RefCell::new(HashMap::with_capacity(1000)),
            closed: Cell::new(false),
            read_align: Cell::new(0),
            integrity: IntegrityCounters::default(),
            all_archives: RefCell::new(state.all_archives.into_iter().collect()),
            map_path: map_dir.join(shard_name),
            temp_map_path: temp_dir.join(shard_name),
            intent_path,
            conf: conf.clone(),
            fragment_spans: RefCell::new(FragmentSpans::default()),
        };
        // what was logged since the last commit, replayed over it
        let archive_dir = conf.get_archive_path(table_name);
        map.replay(&archive_dir).await?;
        // and every archive a standing entry is in known, whatever an older build left out (item 340)
        map.know_counted(&archive_dir);
        Ok(map)
    }

    /// Know every archive the counters hold live records in, if it is on disk
    ///
    /// A build before [Resolved #339](../../../../../../docs/src/appendix/resolved/archives-known-after-restart.md)'s
    /// fix left an archive written since its map's last commit out of `all_archives`, and the
    /// commits since folded away the entries replay would have put it back from. Its live records
    /// are counted in `archive_bytes` all the same, so it is known again here and a pass deletes it
    /// once it is dead; left out, a pass weighed it only while it held a record, and the file stayed
    /// once it held none ([Resolved #340](../../../../../../docs/src/appendix/resolved/orphan-archives-swept.md)).
    /// Only an archive whose file exists, since every one `all_archives` names does
    /// ([Resolved #161](../../../../../../docs/src/appendix/resolved/failed-start-empty-archive.md)).
    ///
    /// # Arguments
    ///
    /// * `archive_dir` - The directory the table's archives are in
    fn know_counted(&self, archive_dir: &Path) {
        // the archives the counters name and the set does not: none, unless an older build ran
        let unknown: Vec<Uuid> = {
            let known = self.all_archives.borrow();
            self.archive_bytes
                .borrow()
                .keys()
                .filter(|archive| !known.contains(archive))
                .copied()
                .collect()
        };
        if unknown.is_empty() {
            return;
        }
        // each one that is on disk known from here on
        let mut known = 0u64;
        for archive in unknown {
            if archive_dir.join(archive.to_string()).is_file() {
                self.all_archives.borrow_mut().insert(archive);
                known += 1;
            }
        }
        // said once a start, since it is a repair of what an older build left
        if known > 0 {
            event!(
                Level::INFO,
                msg = "knew again archives the map's entries are in and its set had left out",
                table = %self.table_name,
                archives = known,
            );
        }
    }

    /// Replay the map's intent log over the committed index, into the delta
    ///
    /// An entry whose record lies past the end of its archive is skipped, so the entry before
    /// it stands. A build before [Resolved #159](../../../../../../docs/src/appendix/resolved/map-ahead-of-archive.md)
    /// could write an intent to the log before the record it names reached its archive, and a
    /// crash between the two left the map naming bytes the disk never got. The job that wrote
    /// such an entry never finished, so the log it was compacting is still there and is
    /// compacted again over the entry before.
    ///
    /// Replaying a log over a manifest it was already flushed into - a commit whose log deletion
    /// a crash stopped - lands on the same index, and the counters move by what each intent
    /// changed from what the index held, so they land on the same figures too.
    ///
    /// # Arguments
    ///
    /// * `archive_dir` - The directory the table's archives are in, to check entries against
    #[instrument(name = "ArchiveMap::replay", skip_all, err(Debug))]
    async fn replay(&self, archive_dir: &Path) -> Result<(), ServerError> {
        // a map whose log was deleted and not yet made again has nothing to replay
        if !self.intent_path.exists() {
            return Ok(());
        }
        // every intent the log holds, in order
        let intents = read_intents(&self.intent_path).await?;
        if intents.is_empty() {
            return Ok(());
        }
        // what the committed index holds for every partition the log names, read at once
        let mut keys: Vec<u64> = intents
            .iter()
            .filter_map(|intent| match intent {
                MapIntent::Entry(entry) => Some(entry.key),
                MapIntent::Chain(chain) => Some(chain.base.key),
                MapIntent::Pieces(chain) => Some(chain.base.key),
                MapIntent::Fields(chain) => Some(chain.base.key),
                MapIntent::Counted(chain) => Some(chain.base.key),
                MapIntent::Remove(key) => Some(*key),
                MapIntent::DeleteArchive(_) => None,
            })
            .collect();
        keys.sort_unstable();
        keys.dedup();
        let mut current: HashMap<u64, ChainEntry> = self.index.lookup_many(&keys).await?;
        // the archives' lengths, read as entries name them, and the entries skipped
        let mut lengths: ArchiveLengths = HashMap::new();
        let mut skipped = 0u64;
        for intent in intents {
            // either form of a whole chain is replayed the same way
            let intent = match intent.chain() {
                Some(chain) => Replayed::Chain(chain),
                None => Replayed::Other(intent),
            };
            let intent = match intent {
                // a chain stands only if every record of it, each piece, fragment and its fields
                // record, reached its archive, so a chain a crash tore keeps the one before it
                Replayed::Chain(chain) => {
                    let whole = chain
                        .held_records()
                        .all(|record| within_archive(record, archive_dir, &mut lengths));
                    if !whole {
                        skipped += 1;
                        continue;
                    }
                    let key = chain.base.key;
                    // every archive a record of the chain lies in is one this shard has (item 339),
                    // a piece's as much as its base's, or an archive holding only pieces would be
                    // one no pass weighs and the sweep could take (F133), but one whose file is
                    // gone (item 361), and a fields record's as much as either (F155)
                    let mut known = self.all_archives.borrow_mut();
                    let archives = chain.held_records().map(|record| record.archive);
                    known.extend(archives.filter(|archive| on_disk(archive, &lengths)));
                    drop(known);
                    self.apply_change(key, current.get(&key), Change::Set(chain.clone()));
                    current.insert(key, chain);
                    continue;
                }
                Replayed::Other(intent) => intent,
            };
            match intent {
                MapIntent::DeleteArchive(id) => {
                    self.all_archives.borrow_mut().remove(&id);
                }
                // a whole record replaces whatever chain the partition had, if it is on disk
                MapIntent::Entry(entry) => {
                    if !within_archive(&entry, archive_dir, &mut lengths) {
                        skipped += 1;
                        continue;
                    }
                    let chain = ChainEntry::single(entry);
                    self.apply_change(
                        entry.key,
                        current.get(&entry.key),
                        Change::Set(chain.clone()),
                    );
                    current.insert(entry.key, chain);
                    // its archive is one this shard has, made since the last commit or not, so
                    // an archive pass weighs it, and deletes it once it is dead (item 339); one
                    // whose file is gone is not named, though its entry stands (item 361)
                    if on_disk(&entry.archive, &lengths) {
                        self.all_archives.borrow_mut().insert(entry.archive);
                    }
                }
                // this partition was pruned so it no longer has an archive entry
                MapIntent::Remove(key) => {
                    self.apply_change(key, current.get(&key), Change::Removed);
                    current.remove(&key);
                }
                // replayed above, as any form of a chain
                MapIntent::Chain(_) | MapIntent::Pieces(_) | MapIntent::Fields(_) | MapIntent::Counted(_) => {}
            }
        }
        // say so if a crash had left the log naming records that never reached disk
        if skipped > 0 {
            event!(
                Level::WARN,
                msg = "skipped map entries whose records lie past the end of their archive",
                log = %self.intent_path.display(),
                skipped,
            );
        }
        Ok(())
    }

    /// Record a change to one partition: its figures move by what it held and now holds
    ///
    /// The one place the index changes. `old` is what the index held for the partition, which
    /// every writer has at hand - it looked the chain up to merge over it, gathered it to move it,
    /// or scanned it to drop it - and the counters move by the difference, so they never need a
    /// pass over the index to stay what it names.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `old` - What the index held for it
    /// * `change` - What it holds now
    fn apply_change(&self, key: u64, old: Option<&ChainEntry>, change: Change) {
        // a writer's old chain has to be what the index holds, where the index can say so cheaply
        #[cfg(debug_assertions)]
        match self.index.probe(key) {
            Probe::Found(held) => debug_assert_eq!(
                Some(&held),
                old,
                "partition {key:016x} was changed from a chain the map does not hold"
            ),
            Probe::Absent => debug_assert!(
                old.is_none(),
                "partition {key:016x} was changed from a chain the map does not hold"
            ),
            Probe::Unknown => (),
        }
        // the old chain's figures off its tablet and its archives, and the counters' version moved
        // with them (O199)
        self.usage_changes.set(self.usage_changes.get() + 1);
        {
            let mut usage = self.usage.borrow_mut();
            if let Some(old) = old {
                usage.remove_chain(key, old);
            }
            if let Change::Set(chain) = &change {
                usage.add_chain(key, chain);
            }
        }
        // and every record's bytes off the archive it is in, onto the new one's: a piece's as much as
        // a base's, since an archive the counters call empty is deleted by the next pass (F133), and
        // a fields record's for the same reason (F155)
        {
            let mut archive_bytes = self.archive_bytes.borrow_mut();
            if let Some(old) = old {
                for record in old.held_records() {
                    let held = archive_bytes.entry(record.archive).or_default();
                    *held = held.saturating_sub(record_footprint(record.size));
                    if *held == 0 {
                        archive_bytes.remove(&record.archive);
                    }
                }
            }
            if let Change::Set(chain) = &change {
                for record in chain.held_records() {
                    *archive_bytes.entry(record.archive).or_default() +=
                        record_footprint(record.size);
                }
            }
        }
        // then the index, which the next lookup reads
        self.index.apply(key, change);
    }

    /// Update the location for a partition, ending whatever chain it had
    ///
    /// The record is the whole partition: any pieces, fragments and fields record it had are dropped
    /// from the map, so this is only ever called for a record that holds every row
    /// ([F133](../../../../../../docs/src/features/bounded-records.md)).
    ///
    /// # Arguments
    ///
    /// * `id` - The key of the partition to set the location for
    /// * `entry` - The archive entry for this partitions data
    /// * `old` - What the map held for it before
    pub fn set_partition(&self, id: u64, entry: ArchiveEntry, old: Option<&ChainEntry>) {
        debug_assert_eq!(id, entry.key, "an entry is set under its own key");
        // a whole record is a chain of one
        self.apply_change(id, old, Change::Set(ChainEntry::single(entry)));
    }

    /// Set a partition's whole chain: its base record and the fragments written over it
    ///
    /// # Arguments
    ///
    /// * `chain` - The chain, whose base names the partition
    /// * `old` - What the map held for it before
    pub fn set_chain(&self, chain: ChainEntry, old: Option<&ChainEntry>) {
        self.apply_change(chain.base.key, old, Change::Set(chain));
    }

    /// Drop the location for a partition that no longer has any data
    ///
    /// Without this a pruned partition keeps pointing at its pre-delete copy in
    /// an old archive, and the next read resurrects the deleted data.
    ///
    /// # Arguments
    ///
    /// * `id` - The key of the partition to forget
    /// * `old` - What the map held for it before
    pub fn remove_partition(&self, id: u64, old: Option<&ChainEntry>) {
        self.apply_change(id, old, Change::Removed);
    }

    /// What the map can say about a partition without reading anything
    ///
    /// The delta and cached pages answer; a run's filter rules most keys a run does not hold out.
    /// `Unknown` means a page has to be read, which [`ArchiveMap::chain_of`] does.
    ///
    /// # Arguments
    ///
    /// * `id` - The partition's key
    #[must_use]
    pub fn probe(&self, id: u64) -> Probe {
        self.index.probe(id)
    }

    /// A partition's chain, or its one record with no fragments, reading the pages it needs
    ///
    /// # Arguments
    ///
    /// * `id` - The partition's key
    pub async fn chain_of(&self, id: u64) -> Result<Option<ChainEntry>, ServerError> {
        self.index.lookup(id).await
    }

    /// Many partitions' chains at once, each page read once; a key with none is left out
    ///
    /// # Arguments
    ///
    /// * `ids` - The partitions' keys
    pub async fn chains_of(&self, ids: &[u64]) -> Result<HashMap<u64, ChainEntry>, ServerError> {
        self.index.lookup_many(ids).await
    }

    /// Every live partition of some tablets in key order, as the map stands now
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    #[must_use]
    pub fn scan_tablets(&self, tablets: &[u16]) -> Scan {
        self.index
            .scan(tablets.iter().map(|tablet| tablet_range(*tablet)).collect())
    }

    /// Every live partition of one inclusive key range in key order, as the map stands now
    ///
    /// The delta's entries in the range are copied and the runs taken before this returns, so a
    /// page of a walk sees the map as it stood when the page began however long its reads take
    /// ([F87](../../../../../../docs/src/features/tablet-walk.md)).
    ///
    /// # Arguments
    ///
    /// * `low` - The first key of the range
    /// * `high` - The last key of the range
    #[must_use]
    pub fn scan_range(&self, low: u64, high: u64) -> Scan {
        // its range held inline, so a walk page's view asks the allocator for nothing on its
        // shard's loop ([O154](../../../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop))
        self.index.scan_one(low, high)
    }

    /// A walk page's view of its range, whose cursors read the map's runs ahead up to the last key
    /// the walk will ask for, and past it through the pages of the tablets its page reads after it, and
    /// keep the pages for its next pages, apart from the point lookups' cache
    /// ([item 392](../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md),
    /// [O181](../../../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
    ///
    /// # Arguments
    ///
    /// * `low` - The first key of the range
    /// * `high` - The last key of the range
    /// * `to` - The last key whose every page the walk may read ahead to
    /// * `then` - The tablets the walk's page reads, ascending, whose pages past `to` alone it may read
    ///   on through; none for a walk of no other tablet
    #[must_use]
    pub fn scan_walk(&self, low: u64, high: u64, to: u64, then: Option<Arc<[u16]>>) -> Scan {
        // nothing is allocated here either: the read ahead is made at the scan's first read (O154)
        self.index.scan_walk(low, high, to, then)
    }

    /// A walk page's view of some named keys, its cursors reading only the pages that hold them and
    /// keeping each for a later key, apart from the point lookups' cache
    /// ([O197](../../../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    ///
    /// # Arguments
    ///
    /// * `points` - The keys, ascending and each once
    #[must_use]
    pub fn scan_walk_points(&self, points: Arc<[u64]>) -> Scan {
        // nothing is allocated here either: the cursors are made at the scan's first read (O154)
        self.index.scan_points(points)
    }

    /// A walk's look-on view of the tablets its page reads after its own, read only through the pages
    /// the scans' cache holds
    /// ([O191](../../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// # Arguments
    ///
    /// * `ranges` - The tablets' ranges, each inclusive
    #[must_use]
    pub fn scan_look_on(&self, ranges: Vec<(u64, u64)>) -> Scan {
        // made off the loop, its delta copied into a buffer of its own
        self.index.scan_look_on(ranges)
    }

    /// Every live partition in key order, as the map stands now
    #[must_use]
    pub fn scan_all(&self) -> Scan {
        self.index.scan_one(0, u64::MAX)
    }

    /// Whether the map holds any partition of some tablets
    ///
    /// Read from the counters kept per tablet, never from the index.
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    #[must_use]
    pub fn holds_any(&self, tablets: &[u16]) -> bool {
        let usage = self.usage.borrow();
        tablets.iter().any(|tablet| {
            usage
                .partitions
                .get(usize::from(*tablet))
                .is_some_and(|held| *held > 0)
        })
    }

    /// How many partitions the map counts on one tablet, chains of dead records included
    ///
    /// Read from the counters kept per tablet, never from the index, which a capture step judges a
    /// tablet to take ahead of its walk by
    /// ([O174](../../../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)).
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn tablet_partitions(&self, tablet: u16) -> u64 {
        // a tablet the counters have never seen holds none
        self.usage.borrow().partitions.get(usize::from(tablet)).copied().unwrap_or(0)
    }

    /// How many partitions the map holds, from the counters
    #[must_use]
    pub fn partition_count(&self) -> u64 {
        self.usage.borrow().partitions.iter().sum()
    }

    /// How many partitions have fragments over their base record
    #[must_use]
    pub fn chained_count(&self) -> u64 {
        self.usage.borrow().chained.iter().sum()
    }

    /// The live records an archive pass is about to move, for every archive it may compact
    ///
    /// One pass over the index gathers every archive's, rather than one pass an archive: the
    /// index is on disk, and a pass reads it
    /// ([O68](../../../../../../docs/src/appendix/optimizations.md#o68-every-archive-compaction-copies-the-shards-whole-partition-index)).
    /// A chain is gathered for every archive any record of it is in.
    ///
    /// # Arguments
    ///
    /// * `archives` - The archives the pass may compact
    #[instrument(name = "ArchiveMap::gather", skip_all, fields(archives = archives.len()), err(Debug))]
    pub async fn gather(
        &self,
        archives: &HashSet<Uuid>,
    ) -> Result<HashMap<Uuid, ArchiveContents>, ServerError> {
        let mut gathered: HashMap<Uuid, ArchiveContents> = HashMap::with_capacity(archives.len());
        // nothing asked for is nothing to read
        if archives.is_empty() {
            return Ok(gathered);
        }
        let mut scan = self.scan_all();
        while let Some((_, chain)) = scan.next().await? {
            if chain.is_single() && chain.fields.is_none() {
                // a partition of one record goes with the archive its record is in, with its live rows
                // where its writer counted them (O203)
                if archives.contains(&chain.base.archive) {
                    let contents = gathered.entry(chain.base.archive).or_default();
                    contents.records.push(chain.base);
                    if let Some(rows) = chain.rows {
                        contents.rows.insert(chain.base.key, rows);
                    }
                }
                continue;
            }
            // a chain goes with every archive any of its records is in, once each: a partition in
            // pieces as much as one with fragments, since moving its base alone as a whole record
            // would drop its pieces from the map (F133), and one with a fields record, which a move
            // of its base alone would leave named in an archive the pass then deletes (F155)
            let mut touched: Vec<Uuid> = chain
                .held_records()
                .map(|record| record.archive)
                .filter(|archive| archives.contains(archive))
                .collect();
            touched.sort_unstable();
            touched.dedup();
            for archive in touched {
                gathered
                    .entry(archive)
                    .or_default()
                    .chains
                    .push(chain.clone());
            }
        }
        Ok(gathered)
    }

    /// The bytes this map holds in memory: the paged index's delta, directories, filters and
    /// cached pages, and the counters kept beside it
    ///
    /// Bounded by the map's settings and not by how many partitions it names, apart from each
    /// run's filter ([F76](../../../../../../docs/src/features/paged-archive-map.md)).
    #[must_use]
    pub fn index_bytes(&self) -> usize {
        // the counters per tablet, three of them, and per archive
        let usage = 3 * crate::server::ring::TABLET_COUNT * std::mem::size_of::<u64>();
        let archives =
            self.archive_bytes.borrow().capacity() * (std::mem::size_of::<(Uuid, u64)>() + 1);
        self.index.resident_bytes() + usage + archives
    }

    /// The paged index, for a test of what it holds
    #[must_use]
    pub fn index(&self) -> &PagedIndex {
        &self.index
    }

    /// Give this map the fold for its table's partitions
    ///
    /// # Arguments
    ///
    /// * `folder` - How a chain is folded into one partition
    pub fn set_folder(&self, folder: FoldFn) {
        self.folder.set(Some(folder));
    }

    /// Give this map the check of its table's records as its partition type (O165)
    ///
    /// # Arguments
    ///
    /// * `checker` - How a record is checked
    pub fn set_checker(&self, checker: CheckFn) {
        self.checker.set(Some(checker));
    }

    /// The check of this table's records as its partition type, if its table gave it one (O165)
    #[must_use]
    pub fn checker(&self) -> Option<CheckFn> {
        self.checker.get()
    }

    /// Give this map the decode of its table's checked records as its partition type (O201)
    ///
    /// # Arguments
    ///
    /// * `decoder` - How a checked record is deserialized and joined onto those before it
    pub fn set_decoder(&self, decoder: DecodeFn) {
        self.decoder.set(Some(decoder));
    }

    /// The decode of this table's checked records as its partition type, if its table gave it one (O201)
    #[must_use]
    pub fn decoder(&self) -> Option<DecodeFn> {
        self.decoder.get()
    }

    /// Give this map the fold of its table's checked fragments over its decoded pieces (O228)
    ///
    /// # Arguments
    ///
    /// * `fragment_folder` - How a checked fragment is deserialized and folded over the pieces decoded before it
    pub fn set_fragment_folder(&self, fragment_folder: FragmentFoldFn) {
        self.fragment_folder.set(Some(fragment_folder));
    }

    /// The fold of this table's checked fragments over its decoded pieces, if its table gave it one (O228)
    #[must_use]
    pub fn fragment_folder(&self) -> Option<FragmentFoldFn> {
        self.fragment_folder.get()
    }

    /// Give this map its table's order index on this shard (F164)
    ///
    /// # Arguments
    ///
    /// * `order` - The index
    pub fn set_order(&self, order: Rc<super::order_index::OrderIndex>) {
        *self.order.borrow_mut() = Some(order);
    }

    /// This shard's order index of the table, none when the table declares no order (F164)
    #[must_use]
    pub fn order(&self) -> Option<Rc<super::order_index::OrderIndex>> {
        self.order.borrow().clone()
    }

    /// Give this map how a record of its table is made into its order index entry (F165)
    ///
    /// # Arguments
    ///
    /// * `encoder` - The table's encoder
    pub fn set_order_encoder(&self, encoder: OrderEncodeFn) {
        self.order_encoder.set(Some(encoder));
    }

    /// How a record of the table is made into its order index entry, none when it declares no order (F165)
    #[must_use]
    pub fn order_encoder(&self) -> Option<OrderEncodeFn> {
        self.order_encoder.get()
    }

    /// Take this shard's order index of the table out of the map, for its close (F164)
    pub fn take_order(&self) -> Option<Rc<super::order_index::OrderIndex>> {
        self.order.borrow_mut().take()
    }

    /// Give this map the pace of the device its archives are on, and the slot its shard counts its
    /// foreground reads in there (F119)
    ///
    /// # Arguments
    ///
    /// * `pace` - The device's pace
    /// * `slot` - The shard's slot, its id on this node
    pub fn set_pace(&self, pace: Arc<TablePace>, slot: usize) {
        // set once as the shard's tables are made, so a second is the same device's again
        let _ = self.pace.set((pace, slot));
    }

    /// Give this map the pace of the device its own files lie on, which its order index's reads take
    /// (Resolved #443)
    ///
    /// # Arguments
    ///
    /// * `pace` - The pace of the device the map's directory is on
    pub fn set_maps_pace(&self, pace: Arc<TablePace>) {
        // set once as the shard's tables are made, so a second is the same device's again
        let _ = self.maps_pace.set(pace);
    }

    /// The pace of the device this table's maps and its order index lie on, if this node paces its scans
    /// (Resolved #443)
    #[must_use]
    pub fn maps_pace(&self) -> Option<&Arc<TablePace>> {
        self.maps_pace.get()
    }

    /// Give this map the pace of the device its intent log is on, which counts the log's writes and syncs
    /// as Standard I/O there ([F175](../../../../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// # Arguments
    ///
    /// * `pace` - The pace of the device the intent log's directory is on
    pub fn set_log_pace(&self, pace: Arc<TablePace>) {
        // set once as the shard's tables are made, so a second is the same device's again
        let _ = self.log_pace.set(pace);
    }

    /// The pace of the device this table's intent log is on and this shard's slot there, if this node
    /// paces its scans (F175)
    #[must_use]
    pub fn log_pace(&self) -> Option<(Arc<TablePace>, usize)> {
        let (_, slot) = self.pace.get()?;
        Some((self.log_pace.get()?.clone(), *slot))
    }

    /// Count a merge's or an order index's writes as Standard I/O in flight on the device this table's
    /// archives are on, and on the one its maps lie on where that is another, until the guard drops, so a
    /// scan's Bulk reads of either give way to them
    /// ([F175](../../../../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// # Arguments
    ///
    /// * `archives` - Whether the writes reach the archives' device, which an order index's never do
    #[must_use]
    pub fn standard_writes(&self, archives: bool) -> StandardWrites<'_> {
        // none on a node that paces nothing
        let Some((pace, slot)) = self.pace.get() else {
            return StandardWrites { ios: [None, None] };
        };
        // the archives' device, if the writes reach it
        let first = archives.then(|| pace.io(*slot, LatencyLevel::Standard, IoKind::Write));
        // and the maps', unless it is the archives' device and counted already
        let maps = self
            .maps_pace
            .get()
            .filter(|maps| !archives || !Arc::ptr_eq(maps, pace))
            .map(|maps| maps.io(*slot, LatencyLevel::Standard, IoKind::Write));
        StandardWrites { ios: [first, maps] }
    }

    /// Tell this map whether its merges may write fields records, once its shard has its map (F155)
    ///
    /// # Arguments
    ///
    /// * `gate` - What decides it
    pub fn set_fields_gate(&self, gate: FieldsGate) {
        // set once as the shard starts, so a second is the same node's again
        let _ = self.fields_gate.set(gate);
    }

    /// Whether a merge, a pass or an install of this table writes fields records now (F155)
    ///
    /// A map no shard gated - one opened offline, by a rehome or a test - writes none, and nor does
    /// a cluster node before the fields wire is activated, since a build before it cannot read one.
    #[must_use]
    pub fn writes_fields(&self) -> bool {
        // and a test can hold them back to read a table as a build before them wrote it
        if crate::server::faults::fields_records_held() {
            return false;
        }
        match self.fields_gate.get() {
            None => false,
            Some(FieldsGate::Standalone) => true,
            Some(FieldsGate::Cluster(map)) => map.get().activated_wire >= crate::shared::protocol::FIELDS_WIRE_VERSION,
        }
    }

    /// The most records a merge, a pass or an install of this table writes a partition in now (O164)
    ///
    /// [`MAX_BASE_RECORDS`] where its pieces may be packed in its index's slot: on a standalone node,
    /// and on a cluster node once [`PACKED_PIECES_WIRE_VERSION`](crate::shared::protocol::PACKED_PIECES_WIRE_VERSION)
    /// is activated, since a build before it reads a packed slot as an index past its page. A map no
    /// shard gated - one opened offline, by a rehome or a test - writes no more than a slot names a
    /// cell each, [`UNPACKED_BASE_RECORDS`].
    #[must_use]
    pub fn base_records(&self) -> usize {
        // packed where the gate says every build that may read this map can read them
        let packs = match self.fields_gate.get() {
            None => false,
            Some(FieldsGate::Standalone) => true,
            Some(FieldsGate::Cluster(map)) => {
                map.get().activated_wire >= crate::shared::protocol::PACKED_PIECES_WIRE_VERSION
            }
        };
        if packs {
            MAX_BASE_RECORDS
        } else {
            UNPACKED_BASE_RECORDS
        }
    }

    /// Whether a merge, a pass or an install of this table counts the live rows of the chains it writes now
    /// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    ///
    /// On a standalone node, and on a cluster node once
    /// [`ROW_COUNTS_WIRE_VERSION`](crate::shared::protocol::ROW_COUNTS_WIRE_VERSION) is activated, since a
    /// build before it ends its intent log at a counted chain's intent and strides a counted page's slots
    /// wrong. A map no shard gated - one opened offline, by a rehome or a test - counts none. A writer that
    /// copies a chain keeps whatever count it had, which only a gate that allowed it ever wrote.
    #[must_use]
    pub fn counts_rows(&self) -> bool {
        // counted where the gate says every build that may read this map can read them
        match self.fields_gate.get() {
            None => false,
            Some(FieldsGate::Standalone) => true,
            Some(FieldsGate::Cluster(map)) => {
                map.get().activated_wire >= crate::shared::protocol::ROW_COUNTS_WIRE_VERSION
            }
        }
    }

    /// Whether a commit of this table's map writes its runs' footers paged, their directories and filters a block a
    /// step, now
    /// ([O214](../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
    ///
    /// On a standalone node, and on a cluster node once
    /// [`PAGED_FOOTER_WIRE_VERSION`](crate::shared::protocol::PAGED_FOOTER_WIRE_VERSION) is activated, since a build
    /// before it reads a paged run's trailer as no run's and refuses its map. A map no shard gated - one opened
    /// offline, by a rehome or a test - writes them whole.
    #[must_use]
    pub fn pages_footers(&self) -> bool {
        // paged where the gate says every build that may read this map can read them
        match self.fields_gate.get() {
            None => false,
            Some(FieldsGate::Standalone) => true,
            Some(FieldsGate::Cluster(map)) => {
                map.get().activated_wire >= crate::shared::protocol::PAGED_FOOTER_WIRE_VERSION
            }
        }
    }

    /// The pace of the device this table's archives are on, if this node paces its scans
    #[must_use]
    pub fn pace(&self) -> Option<&Arc<TablePace>> {
        self.pace.get().map(|(pace, _)| pace)
    }

    /// Count a foreground read of this table's archives in flight on its device at its level until the
    /// guard drops, so a scan's Bulk reads of the device give way to it (F119,
    /// [F175](../../../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// # Arguments
    ///
    /// * `level` - The level of the request it reads for
    #[must_use]
    pub fn foreground_read(&self, level: LatencyLevel) -> Option<ForegroundRead<'_>> {
        let (pace, slot) = self.pace.get()?;
        Some(pace.foreground(*slot, level))
    }

    /// Count a Standard I/O on this table's archives' device in flight until the guard drops, such as a
    /// merge's writes or an intent log's, so a scan's Bulk reads of the device give way to it
    /// ([F175](../../../../../docs/src/features/latency-levels-at-a-device.md))
    ///
    /// # Arguments
    ///
    /// * `kind` - Whether it reads or writes
    #[must_use]
    pub fn standard_io(&self, kind: IoKind) -> Option<DeviceIo<'_>> {
        let (pace, slot) = self.pace.get()?;
        Some(pace.io(*slot, LatencyLevel::Standard, kind))
    }

    /// The pace of this table's archives' device and its shard's slot on it, if this node paces its scans
    /// (F175)
    #[must_use]
    pub fn pace_slot(&self) -> Option<(&Arc<TablePace>, usize)> {
        self.pace.get().map(|(pace, slot)| (pace, *slot))
    }

    /// The table this map is for, by name
    #[must_use]
    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    /// Where this table's archives are
    #[must_use]
    pub fn archive_dir(&self) -> PathBuf {
        self.conf.get_archive_path(&self.table_name)
    }

    /// Where this table's maps are, and its order index beside them (Resolved #443)
    #[must_use]
    pub fn maps_dir(&self) -> PathBuf {
        self.conf.get_archive_map_path(&self.table_name)
    }

    /// Where this table's intent log is, on its latency sensitive root (F175)
    #[must_use]
    pub fn intent_dir(&self) -> PathBuf {
        self.conf.get_intent_path(&self.table_name)
    }

    /// Read a whole partition by its key, which has to be in the map
    ///
    /// A partition the map no longer names, before the read or under it, is `PartitionNotFound`.
    ///
    /// # Arguments
    ///
    /// * `id` - The partition's key
    pub async fn read_partition(&self, id: u64) -> Result<PartitionBytes, ServerError> {
        // a partition the map does not name has been pruned
        self.read_current(id)
            .await?
            .ok_or(ServerError::Shoal(ShoalError::PartitionNotFound {
                partition_id: id,
            }))
    }

    /// Read a whole partition by its key as the map has it, or nothing if the map no longer names it
    ///
    /// Every read of a partition by its key comes through here: a get's, a write's, and a direct
    /// read's. The partition is followed to where an archive pass moved it after the read found it
    /// ([Resolved #343](../../../../../../docs/src/appendix/resolved/moved-partition-read-again.md)).
    ///
    /// # Arguments
    ///
    /// * `id` - The partition's key
    pub async fn read_current(&self, id: u64) -> Result<Option<PartitionBytes>, ServerError> {
        // a partition the map does not name has been pruned
        let Some(chain) = self.chain_of(id).await? else {
            return Ok(None);
        };
        // a test may hold the read between finding its records and reading them
        crate::server::faults::wait_resolved_reads(&self.table_name).await;
        // read it where the map said, or where it moved since
        Ok(self.read_current_from(id, chain).await?.0)
    }

    /// Read a partition where a view of the map says its records are, following it if moved
    ///
    /// An archive pass removes an archive only once it has repointed every record in it, so an
    /// archive missing under a view is one a pass removed, and the map says where the partition is
    /// now, or that it is gone. A map that still names the archive the read missed has lost it,
    /// which is refused as missing. Returns the partition's bytes, or nothing if the map no longer
    /// names it, and whether it was looked up again.
    ///
    /// # Arguments
    ///
    /// * `id` - The partition's key
    /// * `chain` - Where the view says its records are
    pub async fn read_current_from(
        &self,
        id: u64,
        chain: ChainEntry,
    ) -> Result<(Option<PartitionBytes>, bool), ServerError> {
        // every record where the view says, or where the map says it moved, then one partition
        let (read, looked_again) = self.read_records_from(id, chain).await?;
        let bytes = match read {
            Some(read) => Some(self.join(read)?),
            None => None,
        };
        Ok((bytes, looked_again))
    }

    /// The bytes the archives hold per tablet, indexed by tablet
    ///
    /// Kept by every change to the map, so the figure is what the map names now: a partition
    /// replaced, removed or reloaded is counted as the map has it
    /// ([F46](../../../docs/src/features/capacity-rebalancing.md)).
    #[must_use]
    pub fn tablet_bytes(&self) -> Vec<u64> {
        self.tablet_usage().bytes
    }

    /// The bytes and partitions the archives hold per tablet, indexed by tablet
    ///
    /// The counters every change keeps, copied: no pass over the map
    /// ([O57](../../../../../../docs/src/appendix/optimizations.md#o57-tablet-bytes-are-rescanned-from-the-whole-archive-map-on-every-report)).
    #[must_use]
    pub fn tablet_usage(&self) -> TabletUsage {
        self.usage.borrow().clone()
    }

    /// What the archives hold over a set of tablets, summed in place from the counters
    ///
    /// What `tablet_usage` summed over the same tablets gives, with nothing copied: a tick's
    /// replication report reads every group's share this way
    /// ([O199](../../../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets to sum over
    #[must_use]
    pub fn usage_over(&self, tablets: &[u16]) -> GroupUsage {
        self.usage.borrow().over(tablets)
    }

    /// What the archives hold over every tablet, summed in place from the counters
    ///
    /// What a shard that hosts no groups reports a table by
    /// ([F182](../../../../../../docs/src/features/standalone-stats.md)).
    #[must_use]
    pub fn usage_total(&self) -> GroupUsage {
        self.usage.borrow().total()
    }

    /// Which state the usage counters are in, so a sum taken over them is taken again only once
    /// they changed
    /// ([O199](../../../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    #[must_use]
    pub fn usage_version(&self) -> UsageVersion {
        UsageVersion {
            map: self.usage_map,
            changes: self.usage_changes.get(),
        }
    }

    /// The bytes and partitions the archives hold per tablet, counted by one pass over the map
    ///
    /// What `tablet_usage` has to equal, for a test that the counters never drift.
    pub async fn tablet_usage_by_pass(&self) -> Result<TabletUsage, ServerError> {
        let mut usage = TabletUsage::empty();
        // every partition the map names lands on the tablet its key hashes into, its pieces and
        // fragments as bytes there too
        let mut scan = self.scan_all();
        while let Some((key, chain)) = scan.next().await? {
            usage.add_chain(key, &chain);
        }
        Ok(usage)
    }

    /// The bytes of live records each archive holds, counted by one pass over the map
    ///
    /// What the counters `sort_by_load` reads have to equal, for a test that they never drift.
    pub async fn archive_bytes_by_pass(&self) -> Result<HashMap<Uuid, u64>, ServerError> {
        let mut bytes: HashMap<Uuid, u64> = HashMap::new();
        let mut scan = self.scan_all();
        while let Some((_, chain)) = scan.next().await? {
            // what the counters count: every record an archive holds, a fields record's too
            for record in chain.held_records() {
                *bytes.entry(record.archive).or_default() += record_footprint(record.size);
            }
        }
        Ok(bytes)
    }

    /// The bytes of live records each archive holds, as the counters have them
    #[must_use]
    pub fn archive_bytes(&self) -> HashMap<Uuid, u64> {
        self.archive_bytes.borrow().clone()
    }

    /// Whether the counters have live records in an archive now
    ///
    /// An archive a pass removed had its records repointed first, so its bytes left the counters
    /// before its file went; one whose file was lost under them is still counted
    /// ([Resolved #363](../../../../../../docs/src/appendix/resolved/lost-archive-repaired.md)).
    ///
    /// # Arguments
    ///
    /// * `archive` - The archive
    #[must_use]
    pub fn counts_live(&self, archive: &Uuid) -> bool {
        // live bytes left in it, by the counters every repoint keeps
        self.archive_bytes
            .borrow()
            .get(archive)
            .is_some_and(|bytes| *bytes > 0)
    }

    /// Forget an archive's live bytes in the counters alone, so a test can hold a check that reads
    /// the index to what the index says when the counters are wrong
    ///
    /// # Arguments
    ///
    /// * `archive` - The archive
    #[cfg(test)]
    pub(crate) fn uncount(&self, archive: &Uuid) {
        self.archive_bytes.borrow_mut().remove(archive);
    }

    /// Build a writer for this maps data
    #[instrument(name = "ArchiveMap::new_writer", skip_all, err(Debug))]
    pub async fn new_writer(&self) -> Result<DmaStreamWriter, ServerError> {
        // open a file to our intent log
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .dma_open(&self.intent_path)
            .await?;
        // the log created, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // wrap our file in a stream writer
        let writer = DmaStreamWriterBuilder::new(file)
            .with_buffer_size(self.conf.throughput_sensitive.buffer_size)
            .with_write_behind(self.conf.throughput_sensitive.write_behind)
            .build();
        Ok(writer)
    }

    /// Build a writer for the currently active archive writer
    #[instrument(name = "ArchiveMap::get_active_writer", skip_all, err(Debug))]
    pub async fn get_active_writer(&self) -> Result<DmaStreamWriter, ServerError> {
        // if we already have the current active file open then just make a writer for it: a
        // writer closes its own file, so it takes a duplicate of the one the reads share
        if let Some(archive) = self.loaded_archives.borrow().get(&self.active.borrow()) {
            return Ok(DmaStreamWriterBuilder::new(archive.file.dup()?).build());
        }
        // build the path to this archive
        let mut path = self.conf.get_archive_path(&self.table_name);
        // add our active id
        path.push(self.active.borrow().to_string());
        // open this file
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .dma_open(&path)
            .await?;
        // its alignment is every archive's of this table, which a walk's draws size its reads by
        self.note_alignment(file.alignment());
        // add this archive to our active archive set, only once it exists: one named here
        // that the open failed to create would be opened by every later archive compaction
        self.all_archives.borrow_mut().insert(*self.active.borrow());
        // the reads share a duplicate of this file, and a new archive is this build's format,
        // which begins with the header that says so
        let shared = OpenArchive {
            file: Rc::new(file.dup()?),
            format: ArchiveFormat::Checksummed,
        };
        self.loaded_archives
            .borrow_mut()
            .insert(*self.active.borrow(), shared);
        // build a stream writer for this file
        let mut writer = DmaStreamWriterBuilder::new(file).build();
        // write the header, so a reader can tell this archive's records carry checksums
        writer.write_all(&ArchiveFormat::header()).await?;
        Ok(writer)
    }

    /// Keep the widest direct I/O alignment any archive of this map was opened at
    ///
    /// # Arguments
    ///
    /// * `alignment` - An archive's alignment, as its file reports it
    fn note_alignment(&self, alignment: u64) {
        // the widest seen, since a draw sized by a narrower one would hold less than a read fills
        self.read_align.set(self.read_align.get().max(alignment));
    }

    /// The direct I/O alignment a walk sizes a heap read's buffer by before it reads
    ///
    /// Every archive of a table is in one directory, on one device, so one alignment serves them
    /// all; before this map has opened any archive it is [`UNKNOWN_READ_ALIGN`], which no device's
    /// is above, so a draw made then holds at least what its read fills
    /// ([F134](../../../../../../docs/src/features/walked-records-uncopied.md)).
    #[must_use]
    pub fn read_alignment(&self) -> u64 {
        // the widest seen, or the widest any device has before one is
        match self.read_align.get() {
            0 => UNKNOWN_READ_ALIGN,
            alignment => alignment,
        }
    }

    /// Read a whole partition: its one record, or its chain folded into one partition
    ///
    /// Every record of a chain is verified against its checksum as it is read, as
    /// `read_record` does for one, each apart from the others.
    ///
    /// # Arguments
    ///
    /// * `chain` - The partition's chain
    pub async fn read_chain(&self, chain: &ChainEntry) -> Result<PartitionBytes, ServerError> {
        // every record, then one partition of them
        let read = self.read_records(chain).await?;
        self.join(read)
    }

    /// Read every record of a partition's chain, each verified apart, without folding them
    ///
    /// What a reader that verifies and folds a bounded record at a time reads a chain with: a scan's
    /// page, and a get of a partition in pieces, which holds them in place
    /// ([F133](../../../../../../docs/src/features/bounded-records.md)).
    ///
    /// # Arguments
    ///
    /// * `chain` - The partition's chain
    pub async fn read_records<B: RecordRead>(&self, chain: &ChainEntry) -> Result<ChainRead<B>, ServerError> {
        // the base and each piece in sort order, every one verified as it is read
        let mut base = Vec::with_capacity(1 + chain.pieces.len());
        for record in chain.base_records() {
            base.push(B::read_from(self, record).await?);
        }
        // then every fragment, oldest first
        let mut fragments = Vec::with_capacity(chain.fragments.len());
        for fragment in &chain.fragments {
            fragments.push(B::read_from(self, fragment).await?);
        }
        Ok(ChainRead {
            chain: chain.clone(),
            base,
            fragments,
        })
    }

    /// Read every record of a partition where a view of the map says they are, following it if an
    /// archive pass moved it, each record verified apart and none folded
    ///
    /// The rule `read_current_from` keeps, for a reader of records
    /// ([Resolved #343](../../../../../../docs/src/appendix/resolved/moved-partition-read-again.md)),
    /// whichever way the records are held (F134). Returns the records, or nothing if the map no
    /// longer names the partition, and whether it was looked up again.
    ///
    /// # Arguments
    ///
    /// * `id` - The partition's key
    /// * `chain` - Where the view says its records are
    pub async fn read_records_from<B: RecordRead>(
        &self,
        id: u64,
        chain: ChainEntry,
    ) -> Result<(Option<ChainRead<B>>, bool), ServerError> {
        // the chain as it is, every record a fold takes
        self.read_records_from_as(id, chain, |chain| chain).await
    }

    /// Read a partition's records where a view says they are, following it if a pass moved it, the
    /// chain the map holds now read through the same view: a page of fields alone follows a moved
    /// partition to its fields record ([F155](../../../../../../docs/src/features/listing-fields-apart.md))
    ///
    /// # Arguments
    ///
    /// * `id` - The partition's key
    /// * `chain` - Where the view says its records are, already through `view`
    /// * `view` - What a page reads of a chain the map holds
    pub async fn read_records_from_as<B: RecordRead>(
        &self,
        id: u64,
        mut chain: ChainEntry,
        view: fn(ChainEntry) -> ChainEntry,
    ) -> Result<(Option<ChainRead<B>>, bool), ServerError> {
        let mut looked_again = false;
        // where the view says first, then where the map says it moved, a few moves at most
        for _ in 0..MOVES_FOLLOWED {
            match self.read_records(&chain).await {
                Ok(read) => return Ok((Some(read), looked_again)),
                Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, path })) => {
                    looked_again = true;
                    match self.chain_of(id).await?.map(view) {
                        // pruned since the view was taken, so there is nothing to read
                        None => return Ok((None, true)),
                        // the map stands by the records the read missed: lost, not moved
                        Some(now) if now == chain => {
                            return Err(ServerError::Shoal(ShoalError::ArchiveMissing {
                                archive,
                                path,
                            }))
                        }
                        // moved since the view was taken, so read it where it is now
                        Some(now) => {
                            event!(Level::DEBUG, msg = "a partition's archive moved under its read; reading it where it is now", table = %self.table_name, partition = format!("{id:016x}"), %archive);
                            chain = now;
                        }
                    }
                }
                Err(error) => return Err(error),
            }
        }
        // the last move followed: read it there, or say why not
        let read = self.read_records(&chain).await?;
        Ok((Some(read), looked_again))
    }

    /// A partition's records as a get holds them: in pieces, each verified and read in place, when
    /// its base continues in pieces and no fragment lies over them, or else one whole partition
    /// ([F133](../../../../../../docs/src/features/bounded-records.md)); the loader checks each piece
    /// as the table's type after, a step between each (O165)
    ///
    /// Pieces with fragments over them are handed on as their records too, where the table gave this map
    /// the decode and the fold the loader takes them through, a step a record, into one partition
    /// ([O228](../../../../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each)); a base of one record with fragments over it is folded here, as it always was.
    ///
    /// Returns nothing if the map no longer names the partition.
    ///
    /// # Arguments
    ///
    /// * `id` - The partition's key
    pub async fn read_loadable(&self, id: u64) -> Result<Option<Loadable>, ServerError> {
        // a partition the map does not name has been pruned
        let Some(chain) = self.chain_of(id).await? else {
            return Ok(None);
        };
        // a test may hold the read between finding its records and reading them
        crate::server::faults::wait_resolved_reads(&self.table_name).await;
        // read it where the map said, or where it moved since
        let Some(read) = self.read_records_from(id, chain).await?.0 else {
            return Ok(None);
        };
        // pieces with nothing over them are held as they are, each checked by the loader after
        if read.fragments.is_empty() && read.base.len() > 1 {
            return Ok(Some(Loadable::Pieces(read.base)));
        }
        // pieces with fragments over them are decoded and folded by the loader, a step a record, where the
        // table gave this map the decode and the fold (O228)
        if read.base.len() > 1 && self.decoder().is_some() && self.fragment_folder().is_some() {
            return Ok(Some(Loadable::Chain {
                pieces: read.base,
                fragments: read.fragments,
            }));
        }
        // anything else is one partition
        Ok(Some(Loadable::Whole(self.join(read)?)))
    }

    /// One whole partition of a chain's records: its one record, or every record folded
    ///
    /// # Arguments
    ///
    /// * `read` - The chain's records
    pub fn join(&self, read: ChainRead) -> Result<PartitionBytes, ServerError> {
        let ChainRead { chain, mut base, fragments } = read;
        // a partition of one record is that record
        if base.len() == 1 && fragments.is_empty() {
            return Ok(PartitionBytes::Record(base.remove(0)));
        }
        // otherwise its pieces and then its fragments folded over its first record
        let first = base.remove(0);
        let rest: Vec<ReadResult> = base.into_iter().chain(fragments).collect();
        self.fold_records(chain.base.key, &first, &rest)
    }

    /// Fold a base record and the records after it, read already, into one partition
    ///
    /// The records after the base are its pieces in sort order, then its fragments oldest first:
    /// folding a piece adds its rows ([F133](../../../../../../docs/src/features/bounded-records.md)).
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key, for the error
    /// * `base` - The base record's payload
    /// * `fragments` - Each later record's payload: the pieces, then the fragments oldest first
    pub fn fold_records<F: std::ops::Deref<Target = [u8]>>(
        &self,
        key: u64,
        base: &[u8],
        fragments: &[F],
    ) -> Result<PartitionBytes, ServerError> {
        // a chain this map cannot fold is one written by a table it was not opened for
        let Some(fold) = self.folder.get() else {
            return Err(ServerError::GlommioGeneric(format!(
                "partition {key} of {} is written as fragments and this map has no fold for it",
                self.table_name
            )));
        };
        let fragments: Vec<&[u8]> = fragments.iter().map(|read| &read[..]).collect();
        Ok(PartitionBytes::Folded(fold(base, &fragments)?))
    }

    /// The open archive a read of its records reads through, which has to exist already
    ///
    /// An archive this map has open is shared, never duplicated: a clone of its handle, which
    /// costs no operation ([F120](../../../../../../docs/src/features/one-operation-a-record-read.md)).
    /// One not open is opened and its format decided from its first bytes, and it is kept open
    /// for the reads after it only while this map knows the archive and is not closed, both read
    /// with nothing awaited before it is kept. An archive a pass removed while this read opened
    /// it serves this read alone, and the read's release closes it
    /// ([Resolved #342](../../../../../../docs/src/appendix/resolved/removed-archive-cached-again.md)).
    ///
    /// This never creates the archive it is asked for. Every caller of this is a read, and a
    /// read whose archive is not on disk has to hear so: creating an empty one instead makes
    /// the read come back short and the failure surface later as a validation error on bytes
    /// nobody wrote, which cannot name the file that went missing. Creating an archive is
    /// [`ArchiveMap::get_active_writer`]'s job and only ever happens for the active one.
    ///
    /// The handle is opened for writing as well as reading even though this is a read path,
    /// because [`ArchiveMap::get_active_writer`] serves the active archive out of the same
    /// `loaded_archives` cache this one fills. A read only handle cached here for the active
    /// id would be duplicated into a stream writer that cannot write.
    ///
    /// # Arguments
    ///
    /// * `archive_id` - The id of the archive to get a handle to
    //
    // deliberately not instrumented: this runs on every partition read, including the ones
    // that hit the handle cache, and a span there costs a registry slab insert per read to
    // say what `loader::read_partition`'s span already covers
    pub async fn get_archive(&self, archive_id: &Uuid) -> Result<OpenArchive, ServerError> {
        // an archive open already is shared with this read
        if let Some(archive) = self.loaded_archives.borrow().get(archive_id) {
            return Ok(archive.clone());
        }
        // we don't have a handle to this archive so get one
        // build the path to this archive
        let mut path = self.conf.get_archive_path(&self.table_name);
        // add our active id
        path.push(archive_id.to_string());
        // open this file, which must already be there
        let file = match OpenOptions::new()
            .read(true)
            .write(true)
            .dma_open(&path)
            .await
        {
            Ok(file) => file,
            // this archive is not on disk, so say which one instead of making an empty one
            Err(error) if is_not_found(&error) => {
                return Err(ServerError::Shoal(ShoalError::ArchiveMissing {
                    archive: *archive_id,
                    path,
                }))
            }
            // any other failure to open is reported as the IO error it is
            Err(error) => return Err(error.into()),
        };
        // its alignment, which a walk's draws size its reads by (F134)
        self.note_alignment(file.alignment());
        // decide this archive's format from its first bytes, once for the life of the handle
        let head = file.read_at(0, ARCHIVE_HEADER_LEN).await?;
        let format = ArchiveFormat::detect(&head);
        // say so when an archive from before checksums is opened, since every read of it
        // is one nothing can verify
        if format == ArchiveFormat::Unverified {
            event!(Level::WARN, msg = "Opened an archive with no checksums", table = %self.table_name, archive = %archive_id);
        }
        let archive = OpenArchive {
            file: Rc::new(file),
            format,
        };
        // kept open only for an archive the map still knows, by a map not closed, and only if
        // no other read kept one while this one opened it: read with no await before the insert,
        // so a removal is either wholly before this or finds the archive kept
        if !self.closed.get() && self.all_archives.borrow().contains(archive_id) {
            self.loaded_archives
                .borrow_mut()
                .entry(*archive_id)
                .or_insert_with(|| archive.clone());
        }
        Ok(archive)
    }

    /// Read one partition's record out of its archive and verify it
    ///
    /// This is the one place a partition's bytes leave an archive - the loader, the compactor's
    /// merge, an archive compaction, a snapshot cut and a direct read all come through here -
    /// so a format 2 record is verified against its checksum once per read, and a format 1
    /// record is counted as a read nothing could verify. A record that does not hash to its
    /// checksum is [`ShoalError::CorruptArchive`], which names the archive and the partition,
    /// and is counted ([F44](../../../../../../docs/src/features/repair.md)).
    ///
    /// The handle is released whether or not the read succeeded, and the read's own failure is
    /// the one reported.
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the partition's record is
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn read_record(&self, entry: &ArchiveEntry) -> Result<ReadResult, ServerError> {
        // the archive holding this record, shared with every other read of it
        let archive = self.get_archive(&entry.archive).await?;
        // read the record, then let the handle go whether or not that worked
        let read = self.read_record_from(&archive, entry).await;
        let released = archive.release().await;
        // a corrupt record is never hidden behind a failed close
        let read = read?;
        released?;
        Ok(read)
    }

    /// The read and the check, apart from the handle's lifetime
    ///
    /// Public for a canonical cut, which reads through handles it collected on the loop rather
    /// than through the cache, so an archive unlinked after the cut still reads
    /// ([F44](../../../../../../docs/src/features/repair.md)). The record is verified by the
    /// format the handle carries, whatever the map has done with the archive since.
    ///
    /// # Arguments
    ///
    /// * `archive` - The open archive
    /// * `entry` - Where the partition's record is
    pub async fn read_record_from(
        &self,
        archive: &OpenArchive,
        entry: &ArchiveEntry,
    ) -> Result<ReadResult, ServerError> {
        // a format 1 record has nothing to verify against, so read it as it is and count it
        if archive.format == ArchiveFormat::Unverified {
            self.integrity
                .unverified_reads
                .set(self.integrity.unverified_reads.get() + 1);
            return Ok(archive.file.read_at(entry.offset, entry.size).await?);
        }
        // read the checksum ahead of the payload and the payload in one read
        let read = archive.file.read_at(entry.offset - 8, entry.size + 8).await?;
        self.verify_record(entry, &read, 0)
    }

    /// Read a run of records that sit near each other in one archive with one read
    ///
    /// The run is read from the first record's start to the last one's end, the bytes of other
    /// partitions between them included, and each record is verified against its checksum and
    /// sliced out of the one buffer. A snapshot cut reads a group's records this way: one
    /// direct read per record, at the lab's 700 bytes a record, took a Zen1 host 5 to 8 s a
    /// set on a device busy flushing its WAL
    /// ([O78](../../../../../../docs/src/appendix/optimizations.md#o78-a-snapshot-cut-read-one-record-at-a-time-in-key-order)).
    ///
    /// # Arguments
    ///
    /// * `archive` - The open archive
    /// * `run` - The records, in offset order, all in `archive`
    pub async fn read_run_from(
        &self,
        archive: &OpenArchive,
        run: &[ArchiveEntry],
    ) -> Result<Vec<(u64, ReadResult)>, ServerError> {
        // every record verified apart, and the first refused in offset order fails the run
        let records = self.read_run_each(archive, run).await?;
        run.iter()
            .zip(records)
            .map(|(entry, record)| record.map(|payload| (entry.key, payload)))
            .collect()
    }

    /// Read a run of records that sit near each other in one archive with one read, each record
    /// verified apart
    ///
    /// The run is read from its first record's checksum to its last one's end, the bytes of
    /// other partitions between them included, and each record is verified against its checksum
    /// and sliced out of the one buffer exactly as a read of it alone would be: a record that
    /// fails is refused with the error a read of it alone answers, counted once, and the records
    /// beside it are handed on. A scan's page reads its runs this way, so a record's outcome never
    /// depends on the run it was read in
    /// ([M23](../../../../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load)).
    ///
    /// Returns each record's payload, or why it was refused, in the run's order.
    ///
    /// # Arguments
    ///
    /// * `archive` - The open archive
    /// * `run` - The records, all in `archive`
    ///
    /// # Errors
    ///
    /// Fails if the run cannot be read at all, which says nothing of any one record.
    pub async fn read_run_each(
        &self,
        archive: &OpenArchive,
        run: &[ArchiveEntry],
    ) -> Result<Vec<Result<ReadResult, ServerError>>, ServerError> {
        // a format 1 archive has no checksums ahead of its records, so its run starts at the
        // first record itself
        let verified = archive.format != ArchiveFormat::Unverified;
        let lead = if verified { 8 } else { 0 };
        // the span from the lowest record's checksum to the furthest record's end, nothing to
        // read for no records
        let start = run.iter().map(|entry| entry.offset - lead).min();
        let end = run.iter().map(|entry| entry.offset + entry.size as u64).max();
        let (Some(start), Some(end)) = (start, end) else {
            return Ok(Vec::new());
        };
        // truncation cannot happen: a run is bounded far below usize by its caller
        #[allow(clippy::cast_possible_truncation)]
        let read = archive.file.read_at(start, (end - start) as usize).await?;
        // each record verified and sliced as a read of it alone would be
        let records = run
            .iter()
            .map(|entry| {
                // where this record's checksum (or payload) sits inside the run's buffer
                #[allow(clippy::cast_possible_truncation)]
                let at = (entry.offset - lead - start) as usize;
                if verified {
                    self.verify_record(entry, &read, at)
                } else {
                    // counted the way a single unverified read is
                    self.integrity
                        .unverified_reads
                        .set(self.integrity.unverified_reads.get() + 1);
                    self.short_record(entry, &read, at, entry.size)
                }
            })
            .collect();
        Ok(records)
    }

    /// Read one partition's record out of its archive into a buffer of the heap's and verify it,
    /// for a walk, whose records cross to another thread with its page
    /// ([F134](../../../../../../docs/src/features/walked-records-uncopied.md))
    ///
    /// The record is verified exactly as [`ArchiveMap::read_record`] verifies one, counted once if
    /// it fails, and handed back where the read put it, never copied, unless it lies off a sixteen
    /// byte boundary. The handle is released whether or not the read succeeded.
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the partition's record is
    pub async fn read_record_shared(&self, entry: &ArchiveEntry) -> Result<RecordBytes, ServerError> {
        // the archive holding this record, shared with every other read of it
        let archive = self.get_archive(&entry.archive).await?;
        // read the record, then let the handle go whether or not that worked
        let read = self.read_record_shared_from(&archive, entry).await;
        let released = archive.release().await;
        // a corrupt record is never hidden behind a failed close
        let read = read?;
        released?;
        Ok(read)
    }

    /// The heap read and the check of one record, apart from the handle's lifetime (F134), handed
    /// back verified where its checksum was checked (O225)
    ///
    /// # Arguments
    ///
    /// * `archive` - The open archive
    /// * `entry` - Where the partition's record is
    async fn read_record_shared_from(
        &self,
        archive: &OpenArchive,
        entry: &ArchiveEntry,
    ) -> Result<RecordBytes, ServerError> {
        // a format 1 record has no checksum ahead of it, so its read starts at the record itself
        let verified = archive.format != ArchiveFormat::Unverified;
        let lead = if verified { RECORD_PREFIX_CHECKSUM } else { 0 };
        // the checksum and the payload in one read, aligned for direct I/O
        let (buffer, at) = read_heap(&archive.file, entry.offset - lead as u64, entry.size + lead).await?;
        let payload = if verified {
            self.verified_range(entry, &buffer, at)?
        } else {
            // counted the way a single unverified read is
            self.integrity
                .unverified_reads
                .set(self.integrity.unverified_reads.get() + 1);
            self.record_range(entry, &buffer, at, entry.size)?
        };
        // the payload where the read put it, inside the buffer since its range was judged so, and
        // verified against its checksum where it has one, so a look reads it with no validation (O225)
        let payload = buffer.slice(payload);
        Ok(if verified {
            RecordBytes::verified(payload)
        } else {
            RecordBytes::read(payload)
        })
    }

    /// Read a run of records that sit near each other in one archive with one read into a buffer
    /// of the heap's, each record verified apart and handed back where the read put it (F134)
    ///
    /// The run is read from its first record's checksum to its last one's end, aligned for direct
    /// I/O, the bytes of other partitions between them included, and each record is judged exactly
    /// as [`ArchiveMap::read_run_each`] judges one: refused with the error a read of it alone
    /// answers, counted once, and the records beside it handed on. Every record handed back shares
    /// the one buffer, which lives as long as any of them, and is verified where its checksum was
    /// checked, so a look reads it with no validation
    /// ([O225](../../../../../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)).
    ///
    /// Returns each record's payload, or why it was refused, in the run's order.
    ///
    /// # Arguments
    ///
    /// * `archive` - The open archive
    /// * `run` - The records, all in `archive`
    ///
    /// # Errors
    ///
    /// Fails if the run cannot be read at all, which says nothing of any one record.
    pub async fn read_run_shared(
        &self,
        archive: &OpenArchive,
        run: &[ArchiveEntry],
    ) -> Result<Vec<Result<RecordBytes, ServerError>>, ServerError> {
        // a format 1 archive has no checksums ahead of its records, so its run starts at the
        // first record itself
        let verified = archive.format != ArchiveFormat::Unverified;
        let lead = if verified { RECORD_PREFIX_CHECKSUM as u64 } else { 0 };
        // the span from the lowest record's checksum to the furthest record's end, nothing to
        // read for no records
        let start = run.iter().map(|entry| entry.offset - lead).min();
        let end = run.iter().map(|entry| entry.offset + entry.size as u64).max();
        let (Some(start), Some(end)) = (start, end) else {
            return Ok(Vec::new());
        };
        // truncation cannot happen: a run is bounded far below usize by its caller
        #[allow(clippy::cast_possible_truncation)]
        let (buffer, base) = read_heap(&archive.file, start, (end - start) as usize).await?;
        // each record judged and sliced as a read of it alone would be, from the one buffer
        let records = run
            .iter()
            .map(|entry| {
                // where this record's checksum (or payload) sits inside the buffer
                #[allow(clippy::cast_possible_truncation)]
                let at = base + (entry.offset - lead - start) as usize;
                let payload = if verified {
                    self.verified_range(entry, &buffer, at)?
                } else {
                    // counted the way a single unverified read is
                    self.integrity
                        .unverified_reads
                        .set(self.integrity.unverified_reads.get() + 1);
                    self.record_range(entry, &buffer, at, entry.size)?
                };
                // verified against its checksum where it has one, so a look reads it with no
                // validation (O225)
                let payload = buffer.slice(payload);
                Ok(if verified {
                    RecordBytes::verified(payload)
                } else {
                    RecordBytes::read(payload)
                })
            })
            .collect();
        Ok(records)
    }

    /// The bytes of the heap buffer a walk's read of a span fills: the span aligned out to this
    /// map's read alignment at both ends, which a page draws before it reads (F134)
    ///
    /// # Arguments
    ///
    /// * `start` - Where the span starts in its archive
    /// * `len` - How many bytes it spans
    #[must_use]
    pub fn read_buffer_len(&self, start: u64, len: u64) -> u64 {
        // the device reads whole blocks, so the buffer holds every block the span touches
        let alignment = self.read_alignment();
        let from = start - start % alignment;
        let to = start.saturating_add(len).div_ceil(alignment).saturating_mul(alignment);
        to - from
    }

    /// Verify one record's checksum inside a buffer and slice its payload out
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the partition's record is
    /// * `read` - A buffer holding the record's checksum and payload
    /// * `at` - Where in `read` the record's checksum starts
    fn verify_record(
        &self,
        entry: &ArchiveEntry,
        read: &ReadResult,
        at: usize,
    ) -> Result<ReadResult, ServerError> {
        // the payload verified where it lies, then sliced out as the map entry describes it
        let payload = self.verified_range(entry, read, at)?;
        Self::slice_of(entry, read, payload)
    }

    /// Slice a record's bytes out of a buffer, or name it torn when the buffer is short
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the partition's record is
    /// * `read` - The buffer
    /// * `at` - Where in `read` the bytes start
    /// * `len` - How many bytes
    fn short_record(
        &self,
        entry: &ArchiveEntry,
        read: &ReadResult,
        at: usize,
        len: usize,
    ) -> Result<ReadResult, ServerError> {
        // the bytes judged whole first, then sliced
        let range = self.record_range(entry, read, at, len)?;
        Self::slice_of(entry, read, range)
    }

    /// Where a record's payload lies in a buffer holding its checksum and payload, verified
    ///
    /// The one check every read of a format 2 record makes, whatever holds its buffer: a record
    /// that does not hash to its checksum, or one the buffer is short of, is
    /// [`ShoalError::CorruptArchive`] and counted once.
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the partition's record is
    /// * `bytes` - A buffer holding the record's checksum and payload
    /// * `at` - Where in `bytes` the record's checksum starts
    fn verified_range(
        &self,
        entry: &ArchiveEntry,
        bytes: &[u8],
        at: usize,
    ) -> Result<std::ops::Range<usize>, ServerError> {
        // the checksum and the payload together, or a torn record
        let record = self.record_range(entry, bytes, at, entry.size + 8)?;
        let payload = record.start + 8..record.end;
        // the payload has to hash to the checksum written beside it
        let expected = u64::from_le_bytes(bytes[record.start..payload.start].try_into()?);
        let found = record_checksum(&bytes[payload.clone()]);
        if expected != found {
            self.integrity
                .checksum_failures
                .set(self.integrity.checksum_failures.get() + 1);
            return Err(ServerError::Shoal(ShoalError::CorruptArchive {
                archive: entry.archive,
                partition_id: entry.key,
                expected,
                found,
            }));
        }
        // the payload alone, which is what the map entry describes
        Ok(payload)
    }

    /// Where a record's bytes lie in a buffer, or name it torn when the buffer is short of them
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the partition's record is
    /// * `bytes` - The buffer
    /// * `at` - Where in `bytes` the record's bytes start
    /// * `len` - How many bytes
    fn record_range(
        &self,
        entry: &ArchiveEntry,
        bytes: &[u8],
        at: usize,
        len: usize,
    ) -> Result<std::ops::Range<usize>, ServerError> {
        // a short read is a torn record, which is corruption of a different shape
        match at.checked_add(len) {
            Some(end) if end <= bytes.len() => Ok(at..end),
            _ => {
                self.integrity
                    .checksum_failures
                    .set(self.integrity.checksum_failures.get() + 1);
                Err(ServerError::Shoal(ShoalError::CorruptArchive {
                    archive: entry.archive,
                    partition_id: entry.key,
                    expected: 0,
                    found: 0,
                }))
            }
        }
    }

    /// Slice a range a record's checks judged whole out of a read's buffer
    ///
    /// # Arguments
    ///
    /// * `entry` - Where the partition's record is, for the error
    /// * `read` - The buffer
    /// * `range` - Where the bytes lie in it, inside it
    fn slice_of(
        entry: &ArchiveEntry,
        read: &ReadResult,
        range: std::ops::Range<usize>,
    ) -> Result<ReadResult, ServerError> {
        // a range inside the buffer always slices; refused rather than unwrapped all the same
        let len = range.len();
        match ReadResult::slice(read, range.start, len) {
            Some(slice) if slice.len() == len => Ok(slice),
            _ => Err(ServerError::Shoal(ShoalError::CorruptArchive {
                archive: entry.archive,
                partition_id: entry.key,
                expected: 0,
                found: 0,
            })),
        }
    }

    /// Remove an archive from our map
    ///
    /// The archive leaves the map's set and its cache before anything is awaited, so no read
    /// keeps it open again ([Resolved #342](../../../../../../docs/src/appendix/resolved/removed-archive-cached-again.md)),
    /// and the cache's share is released after: closed here if no read holds the file, and by
    /// the last read's release if one does. A failed close is logged and never returned, since
    /// the pass that removes an archive has repointed its records already, and has its delete to
    /// make durable and its file to unlink still.
    ///
    /// # Arguments
    ///
    /// * `id` - The id of the archive we are removing
    pub async fn remove_archive(&self, id: &Uuid) {
        // out of the set first, so a read that opens it from here on serves itself alone
        self.all_archives.borrow_mut().remove(id);
        // and out of the cache, the borrow ended before the release is awaited: a read landing
        // on this executor meanwhile borrows the same cache, and a borrow held across the await
        // panicked it ([Resolved #111](../../../../../../docs/src/appendix/resolved/archive-removal-borrow.md))
        let removed = self.loaded_archives.borrow_mut().remove(id);
        if let Some(removed) = removed {
            if let Err(error) = removed.release().await {
                event!(Level::WARN, msg = "a removed archive's handle failed to close", table = %self.table_name, archive = %id, error = %error);
            }
        }
    }

    /// Sort our archives by how much data they have
    ///
    /// They will be sorted from least used to most used, from the bytes each archive's live
    /// records hold, which every change to the map keeps: no pass over the index.
    #[instrument(name = "ArchiveMap::sort_by_load", skip_all)]
    pub fn sort_by_load(&self) -> SortedUsageMap {
        // every known archive starts at nothing, and every one a record is in at what it holds
        let mut used_by: HashMap<Uuid, usize> =
            HashMap::with_capacity(self.all_archives.borrow().len());
        for archive in self.all_archives.borrow().iter() {
            used_by.insert(*archive, 0);
        }
        // a record's footprint in its archive is its prefix and its payload: counted as the
        // payload alone, a fully live archive of short records read as under half live and every
        // pass copied it ([Resolved #179](../../../../../../docs/src/appendix/resolved/archive-usage-prefix.md)),
        // and since item 228 the padding to the next record's boundary as well (`record_footprint`)
        for (archive, bytes) in self.archive_bytes.borrow().iter() {
            *used_by.entry(*archive).or_default() += usize::try_from(*bytes).unwrap_or(usize::MAX);
        }
        // the archives by how much they hold, least first
        let mut sorted = SortedUsageMap::new();
        for (uuid, size) in used_by {
            sorted.sorted.entry(size).or_default().push(uuid);
        }
        sorted
    }

    /// The most intent log bytes the map holds before it is flushed, whatever the delta holds
    fn intent_bound(&self) -> u64 {
        // the floor, or a size the delta's cap implies where that is more
        MAP_FOLD_FLOOR.max(self.conf.map.delta_entries as u64 * 128)
    }

    /// Whether the map's delta holds enough partitions to be flushed into a run
    ///
    /// A flush writes the delta and the merges it makes due, not the whole map, so it is
    /// triggered by what the delta holds ([F76](../../../../../../docs/src/features/paged-archive-map.md)).
    #[must_use]
    pub fn flush_due(&self) -> bool {
        self.index.delta_len() >= self.conf.map.delta_entries.max(1)
    }

    /// Whether the map's intent log has grown past its bound and is begun again
    ///
    /// A flush keeps the log, since replaying it over the runs it was flushed into changes
    /// nothing; it is begun again once it holds more than 1 MiB or `delta_entries` times 128
    /// bytes, whichever is more, which is what a restart replays at most.
    ///
    /// # Arguments
    ///
    /// * `intent_bytes` - How many bytes the intent log holds
    #[must_use]
    pub fn rotate_due(&self, intent_bytes: u64) -> bool {
        intent_bytes > self.intent_bound()
    }

    /// What the map counts, as a manifest carries it
    fn state(&self) -> MapState {
        let usage = self.usage.borrow();
        MapState {
            all_archives: self.all_archives.borrow().iter().copied().collect(),
            tablet_bytes: usage.bytes.clone(),
            tablet_partitions: usage.partitions.clone(),
            tablet_chained: usage.chained.clone(),
            archive_bytes: self
                .archive_bytes
                .borrow()
                .iter()
                .map(|(archive, bytes)| (*archive, *bytes))
                .collect(),
        }
    }

    /// Flush the delta into a run, merge what is due, and commit a manifest naming the runs
    ///
    /// The intent log is left alone: [`ArchiveMap::compact_map`] deletes it once this lands.
    ///
    /// The index's commit is boxed, so its future is laid out on its own rather than inside
    /// every caller's. Writing a run reaches through the index, the run writer and glommio's
    /// stream writer to its blocking pool, about fifty of the compiler's layout queries deep,
    /// and every chain that commits a map - a compactor's job, a table's start, a rehome - used
    /// to carry all of it. The `hotpath` build's chains went past the compiler's depth of 128
    /// and a default build's stood four or five short of it
    /// ([Resolved #229](../../../../../../docs/src/appendix/resolved/hotpath-build.md)). One
    /// allocation a commit, which none of a query's paths makes.
    ///
    /// Its runs' footers are paged where the map's gate allows it, and whole otherwise
    /// ([O214](../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)).
    pub async fn commit(&self) -> Result<(), ServerError> {
        // the format every build that may read this map reads
        let footer = if self.pages_footers() { RunFooter::Paged } else { RunFooter::Whole };
        // laid out apart from the caller's future, which is what keeps every chain through a
        // commit short of the compiler's query depth
        Box::pin(self.index.commit(self.state(), footer)).await
    }

    /// Write the delta as a run no manifest names yet, if it holds `delta_entries` partitions
    ///
    /// For a rehome, whose destination's map is committed once, at the step's end, and whose
    /// delta would otherwise hold every partition the step moves
    /// ([F47](../../../../../../docs/src/features/local-rehome.md)). The stage is boxed for
    /// the reason [`ArchiveMap::commit`] is: it writes a run the same way.
    pub async fn stage_if_full(&self) -> Result<(), ServerError> {
        // only a delta at its bound is written early
        if self.index.delta_len() >= self.conf.map.delta_entries.max(1) {
            // laid out apart from the rehome's future, as a commit is, its footer whole as an ungated map's (O214)
            Box::pin(self.index.stage(RunFooter::Whole)).await?;
        }
        Ok(())
    }

    /// Commit the map and start its intent log again
    ///
    /// The delta is flushed into a run and a manifest naming it committed, then the intent log
    /// it replaced is deleted and a new one begun.
    #[instrument(name = "ArchiveMap::compact_map", skip_all)]
    pub async fn compact_map(&self) -> Result<DmaStreamWriter, ServerError> {
        // commit the delta into the runs
        self.commit().await?;
        // committed, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // delete our current intent log if it exists
        if let Err(error) = glommio::io::remove(&self.intent_path).await {
            // only a log that is not there is no failure
            let missing = matches!(&error, GlommioError::IoError(io_error) | GlommioError::EnhancedIoError { source: io_error, .. }
                if io_error.kind() == std::io::ErrorKind::NotFound);
            if !missing {
                return Err(ServerError::from(error));
            }
        }
        // the log removed, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // get a new map intent writer
        let writer = self.new_writer().await?;
        Ok(writer)
    }

    /// Close all of the archives in our map, and the index's runs
    ///
    /// No archive is kept open from here on, so a read still in flight releases its own. Every
    /// archive is released past one that fails, and the first failure is returned.
    pub async fn close_all(&self) -> Result<(), ServerError> {
        // nothing is kept open again, whatever a read in flight opens
        self.closed.set(true);
        // step over each archive and let the cache's share go, a holder still reading closing it
        let mut failed = None;
        for (_, archive) in self.loaded_archives.take() {
            if let Err(error) = archive.release().await {
                failed.get_or_insert(error);
            }
        }
        // and every run the index reads its pages from
        let closed = self.index.close().await;
        match failed {
            Some(error) => Err(error),
            None => closed,
        }
    }
}

/// Read every intent a map's intent log holds, in order
///
/// A whole frame that is no intent can only be what a partial flush left past the log's end -
/// recycled buffer memory, whose archive records share an intent's framing and checksum - so it
/// ends the log the way a torn frame does, rather than failing the shard
/// ([Resolved #148](../../../../../../docs/src/appendix/resolved/stale-intent-log-tail.md)).
///
/// # Arguments
///
/// * `path` - The intent log
#[instrument(name = "map::read_intents", err(Debug))]
pub async fn read_intents(path: &PathBuf) -> Result<Vec<MapIntent>, ServerError> {
    let mut intents = Vec::new();
    // get a reader for this intent file
    let mut reader = IntentLogReader::new(path).await?;
    // read all of the intent from this intent log
    while let Some(read) = reader.next_buff().await? {
        let decoded = rkyv::access::<ArchivedMapIntent, rkyv::rancor::Error>(&read[..])
            .and_then(rkyv::deserialize::<MapIntent, rkyv::rancor::Error>);
        match decoded {
            Ok(intent) => intents.push(intent),
            Err(error) => {
                tracing::warn!(
                    "A frame at position {} of {} is no map intent ({error}) - treating it as the end of the intent log",
                    reader.position,
                    path.display()
                );
                break;
            }
        }
    }
    // close our reader
    reader.close().await?;
    Ok(intents)
}

#[cfg(test)]
mod fragment_span_tests {
    use super::{ArchiveEntry, FragmentSpans, FRAGMENT_SPANS, FRAGMENT_SPAN_BYTES, FRAGMENT_SPAN_MOST};
    use rkyv::util::AlignedVec;
    use uuid::Uuid;

    /// A sort key of some bytes
    ///
    /// # Arguments
    ///
    /// * `len` - Its length
    fn key(len: usize) -> AlignedVec {
        let mut bytes = AlignedVec::with_capacity(len);
        bytes.extend_from_slice(&vec![7u8; len]);
        bytes
    }

    /// A fragment where it lies
    ///
    /// # Arguments
    ///
    /// * `archive` - Its archive
    /// * `offset` - Its place in it
    fn fragment(archive: Uuid, offset: u64) -> ArchiveEntry {
        ArchiveEntry {
            key: 1,
            archive,
            offset,
            size: 100,
        }
    }

    /// The spans a map keeps stay within their count and their bytes, the oldest let go first, a span
    /// past its bound never kept, and each found again by where its fragment lies
    /// ([O172](../../../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
    #[test]
    fn a_maps_fragment_spans_stay_within_their_bounds() {
        let archive = Uuid::new_v4();
        let mut spans = FragmentSpans::default();
        // past their count: the first ones go
        for offset in 0..(FRAGMENT_SPANS as u64 + 10) {
            spans.remember(&fragment(archive, offset), key(8), key(8));
        }
        assert_eq!(spans.len(), FRAGMENT_SPANS);
        assert!(spans.get(&fragment(archive, 0)).is_none(), "the oldest span was kept");
        assert!(spans.get(&fragment(archive, FRAGMENT_SPANS as u64 + 9)).is_some(), "the newest span was let go");
        // past their bytes: as many large spans as the bytes hold, and never more
        let mut spans = FragmentSpans::default();
        let half = FRAGMENT_SPAN_MOST / 2;
        for offset in 0..64u64 {
            spans.remember(&fragment(archive, offset), key(half), key(half));
            assert!(spans.bytes() <= FRAGMENT_SPAN_BYTES, "{} bytes of spans kept", spans.bytes());
        }
        assert_eq!(spans.len(), FRAGMENT_SPAN_BYTES / FRAGMENT_SPAN_MOST);
        // a span past its own bound is not kept, and a place kept is not kept twice
        let mut spans = FragmentSpans::default();
        spans.remember(&fragment(archive, 1), key(FRAGMENT_SPAN_MOST), key(1));
        assert!(spans.is_empty());
        spans.remember(&fragment(archive, 2), key(8), key(8));
        spans.remember(&fragment(archive, 2), key(8), key(8));
        assert_eq!((spans.len(), spans.bytes()), (1, 16));
        // and another archive's fragment at the same offset is another fragment
        assert!(spans.get(&fragment(Uuid::new_v4(), 2)).is_none());
        let span = spans.get(&fragment(archive, 2)).expect("a span kept by where it lies");
        assert_eq!((span.first.len(), span.last.len()), (8, 8));
    }
}

#[cfg(test)]
mod tests {
    use futures::AsyncWriteExt;
    use glommio::io::{DmaFile, DmaStreamWriterBuilder, OpenOptions};
    use glommio::LocalExecutor;
    use std::collections::HashSet;
    use std::hash::Hasher;
    use std::path::PathBuf;
    use tempfile::TempDir;

    use super::super::conf::{
        ArchiveMapConf, FileSystemLatencyWriterConf, FileSystemTableConf,
        FileSystemThroughputWriterConf,
    };
    use super::{ArchiveEntry, ArchiveMap, ChainEntry, GxHasher, MapIntent, Uuid};

    /// Create a temp dir on a filesystem that supports direct IO
    ///
    /// `TempDir::new` uses `/tmp`, which is usually tmpfs, and glommio silently
    /// disables O_DIRECT there.
    fn test_dir() -> TempDir {
        // build a path under cargo's target dir, which is on a real filesystem
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/shoal-test-tmp");
        // make sure our base dir exists
        std::fs::create_dir_all(&base).expect("Failed to create test tmp dir");
        TempDir::new_in(&base).expect("Failed to create temp dir")
    }

    /// A table's settings under a directory of its own, its paths made
    ///
    /// # Arguments
    ///
    /// * `temp_dir` - The directory
    /// * `map` - The archive map's settings
    async fn table_conf(temp_dir: &TempDir, map: ArchiveMapConf) -> FileSystemTableConf {
        let conf = FileSystemTableConf::builder()
            .latency_sensitive(FileSystemLatencyWriterConf::builder().path(temp_dir.path()))
            .throughput_sensitive(FileSystemThroughputWriterConf::builder().path(temp_dir.path()))
            .map(map);
        conf.setup_paths("T").await.expect("paths");
        conf
    }

    /// Frame a map intent as `[8-byte size][8-byte checksum][data]`
    ///
    /// # Arguments
    ///
    /// * `intent` - The map intent to serialize and frame
    fn framed(intent: &MapIntent) -> Vec<u8> {
        // serialize this intent
        let archived = rkyv::to_bytes::<rkyv::rancor::Error>(intent).unwrap();
        // compute a checksum over our payload
        let mut hasher = GxHasher::default();
        hasher.write(archived.as_slice());
        let checksum = hasher.finish();
        // build our framed record
        let mut record = Vec::with_capacity(16 + archived.len());
        record.extend_from_slice(&archived.len().to_le_bytes());
        record.extend_from_slice(&checksum.to_le_bytes());
        record.extend_from_slice(archived.as_slice());
        record
    }

    /// Commit a map holding some chains, with an empty intent log beside it, and close it
    ///
    /// # Arguments
    ///
    /// * `conf` - The table's settings
    /// * `chains` - The chains the committed map holds
    async fn committed(conf: &FileSystemTableConf, chains: &[ChainEntry]) {
        let map = ArchiveMap::new("Shard-0", "T", conf).await.expect("a map");
        for chain in chains {
            map.set_chain(chain.clone(), None);
        }
        let mut writer = map.compact_map().await.expect("a commit");
        writer.close().await.expect("a close");
        map.close_all().await.expect("a close");
    }

    /// A map packs a partition's pieces only where every build that may read it can: a standalone
    /// node's always, a cluster node's once the wire that packs them is activated, and an ungated
    /// map's never (O164)
    #[test]
    fn a_map_packs_pieces_only_once_its_gate_allows() {
        use crate::server::map::{MapCell, TabletMap};
        use crate::shared::protocol::{ORDERED_WIRE_VERSION, PACKED_PIECES_WIRE_VERSION};
        use super::{FieldsGate, MAX_BASE_RECORDS, UNPACKED_BASE_RECORDS};
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            // a map no shard gated writes no more than a slot names a cell each
            let ungated = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            assert_eq!(ungated.base_records(), UNPACKED_BASE_RECORDS);
            ungated.set_fields_gate(FieldsGate::Standalone);
            assert_eq!(ungated.base_records(), MAX_BASE_RECORDS, "a standalone node packs from its start");
            ungated.close_all().await.expect("a close");
            // a cluster node's packs once its map has the wire activated, and not before
            let at = |wire: u8| {
                std::sync::Arc::new(TabletMap {
                    activated_wire: wire,
                    ..TabletMap::default()
                })
            };
            let cell = MapCell::new(at(ORDERED_WIRE_VERSION));
            let clustered = ArchiveMap::new("Shard-1", "T", &conf).await.expect("a map");
            clustered.set_fields_gate(FieldsGate::Cluster(cell.clone()));
            assert_eq!(clustered.base_records(), UNPACKED_BASE_RECORDS, "below the wire, a cell a piece");
            cell.install(at(PACKED_PIECES_WIRE_VERSION));
            assert_eq!(clustered.base_records(), MAX_BASE_RECORDS, "at the wire, packed");
            clustered.close_all().await.expect("a close");
        });
    }

    /// A map counts the live rows of the chains it writes only where every build that may read it can read
    /// them: never ungated, always on a standalone node, and on a cluster node once its map has the wire
    /// that counts them activated
    /// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    #[test]
    fn a_map_counts_rows_only_once_its_gate_allows() {
        use crate::server::map::{MapCell, TabletMap};
        use crate::shared::protocol::{KEY_NAMED_WIRE_VERSION, ROW_COUNTS_WIRE_VERSION};
        use super::FieldsGate;
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            // a map no shard gated counts nothing, and a standalone node's counts from its start
            let ungated = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            assert!(!ungated.counts_rows(), "an ungated map counted rows");
            ungated.set_fields_gate(FieldsGate::Standalone);
            assert!(ungated.counts_rows(), "a standalone node counts from its start");
            ungated.close_all().await.expect("a close");
            // a cluster node's counts once its map has the wire activated, and not before
            let at = |wire: u8| {
                std::sync::Arc::new(TabletMap {
                    activated_wire: wire,
                    ..TabletMap::default()
                })
            };
            let cell = MapCell::new(at(KEY_NAMED_WIRE_VERSION));
            let clustered = ArchiveMap::new("Shard-1", "T", &conf).await.expect("a map");
            clustered.set_fields_gate(FieldsGate::Cluster(cell.clone()));
            assert!(!clustered.counts_rows(), "below the wire, nothing counted");
            cell.install(at(ROW_COUNTS_WIRE_VERSION));
            assert!(clustered.counts_rows(), "at the wire, counted");
            clustered.close_all().await.expect("a close");
        });
    }

    /// A map writes its runs' footers paged only where every build that may read it can read them: never ungated,
    /// always on a standalone node, and on a cluster node once its map has the wire that pages them activated
    /// ([O214](../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
    #[test]
    fn a_map_pages_its_footers_only_once_its_gate_allows() {
        use crate::server::map::{MapCell, TabletMap};
        use crate::shared::protocol::{PAGED_FOOTER_WIRE_VERSION, ROW_COUNTS_WIRE_VERSION};
        use super::FieldsGate;
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            // a map no shard gated writes whole footers, and a standalone node's pages them from its start
            let ungated = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            assert!(!ungated.pages_footers(), "an ungated map paged its footers");
            ungated.set_fields_gate(FieldsGate::Standalone);
            assert!(ungated.pages_footers(), "a standalone node pages from its start");
            ungated.close_all().await.expect("a close");
            // a cluster node's pages them once its map has the wire activated, and not before
            let at = |wire: u8| {
                std::sync::Arc::new(TabletMap {
                    activated_wire: wire,
                    ..TabletMap::default()
                })
            };
            let cell = MapCell::new(at(ROW_COUNTS_WIRE_VERSION));
            let clustered = ArchiveMap::new("Shard-1", "T", &conf).await.expect("a map");
            clustered.set_fields_gate(FieldsGate::Cluster(cell.clone()));
            assert!(!clustered.pages_footers(), "below the wire, whole");
            cell.install(at(PAGED_FOOTER_WIRE_VERSION));
            assert!(clustered.pages_footers(), "at the wire, paged");
            clustered.close_all().await.expect("a close");
        });
    }

    /// A logged entry past the end of its archive is skipped, and the entry before it stands
    ///
    /// The shape a crash left under a build before [Resolved #159](../../../../../../docs/src/appendix/resolved/map-ahead-of-archive.md):
    /// the map's intent log naming a record its archive never got.
    #[test]
    fn a_logged_entry_past_its_archive_keeps_the_one_before() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            let archive_dir = conf.get_archive_path("T");
            // two archives on disk: an old one that is whole, and the active one, cut short
            let (old, active, gone) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
            std::fs::write(archive_dir.join(old.to_string()), vec![1u8; 4096]).unwrap();
            std::fs::write(archive_dir.join(active.to_string()), vec![1u8; 1024]).unwrap();
            // the committed map knows partition 1 in the old archive
            let before = ArchiveEntry {
                key: 1,
                archive: old,
                offset: 512,
                size: 256,
            };
            committed(
                &conf,
                &[ChainEntry {
                    base: before,
                    pieces: Vec::new(),
                    fragments: vec![],
                    fields: None,
                    rows: None,
                }],
            )
            .await;
            // the log repoints 1 past the active archive's end, logs 2 there too, logs 3
            // inside it, and logs 4 in an archive that is not there at all
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let mut intents = framed(&MapIntent::entry(1, active, 2048, 256));
            intents.extend_from_slice(&framed(&MapIntent::entry(2, active, 900, 256)));
            intents.extend_from_slice(&framed(&MapIntent::entry(3, active, 512, 512)));
            intents.extend_from_slice(&framed(&MapIntent::entry(4, gone, 0, 64)));
            std::fs::write(&map.intent_path, &intents).unwrap();
            map.close_all().await.expect("a close");
            let loaded = ArchiveMap::new("Shard-0", "T", &conf)
                .await
                .expect("the map loads");
            // the entry before the torn one stands
            assert_eq!(loaded_base(&loaded, 1).await, Some(before));
            // a torn entry with nothing before it names nothing
            assert_eq!(loaded_base(&loaded, 2).await, None);
            // one inside its archive, up to its last byte, is kept
            assert_eq!(
                loaded_base(&loaded, 3).await.map(|entry| entry.archive),
                Some(active)
            );
            // and one in a missing archive is kept, for the read to report by name
            assert_eq!(
                loaded_base(&loaded, 4).await.map(|entry| entry.archive),
                Some(gone)
            );
            loaded.close_all().await.expect("a close");
        });
    }

    /// The base record a map names for a partition
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    /// * `key` - The partition's key
    async fn loaded_base(map: &ArchiveMap, key: u64) -> Option<ArchiveEntry> {
        map.chain_of(key)
            .await
            .expect("a lookup")
            .map(|chain| chain.base)
    }

    #[test]
    /// A remove intent drops a pruned partitions entry when the map is loaded back
    fn remove_intent_drops_an_entry() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            // the committed map already knows about a partition
            let stale = ArchiveEntry {
                key: 42,
                archive: Uuid::new_v4(),
                offset: 0,
                size: 128,
            };
            committed(
                &conf,
                &[ChainEntry {
                    base: stale,
                    pieces: Vec::new(),
                    fragments: vec![],
                    fields: None,
                    rows: None,
                }],
            )
            .await;
            // log an entry for a second partition and the removal of the first
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let mut intents = framed(&MapIntent::entry(7, stale.archive, 256, 64));
            intents.extend_from_slice(&framed(&MapIntent::Remove(stale.key)));
            std::fs::write(&map.intent_path, &intents).unwrap();
            map.close_all().await.expect("a close");
            // load this map back with its intent log applied
            let loaded = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            // our pruned partition should be gone, and our logged entry should be there
            assert_eq!(loaded_base(&loaded, stale.key).await, None);
            assert!(loaded_base(&loaded, 7).await.is_some());
            assert_eq!(loaded.partition_count(), 1);
            loaded.close_all().await.expect("a close");
        });
    }

    /// A chain's intent replayed twice lands on the same chain, and a whole record ends it
    ///
    /// A map intent names the whole chain, not the fragment appended, so a log replayed over a
    /// map that already holds it - a commit whose log deletion a crash stopped - puts no fragment
    /// in twice ([F61](../../../../../../docs/src/features/fragmented-partitions.md)).
    #[test]
    fn a_chain_replayed_twice_is_the_same_chain() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            let archive = Uuid::new_v4();
            std::fs::write(
                conf.get_archive_path("T").join(archive.to_string()),
                vec![1u8; 8192],
            )
            .unwrap();
            let at = |key: u64, offset: u64| ArchiveEntry {
                key,
                archive,
                offset,
                size: 100,
            };
            // partition 1 gains two fragments; partition 2 gains one and is then written whole;
            // partition 3 gains one and is then pruned
            let mut log = Vec::new();
            for intent in [
                MapIntent::entry(1, archive, 16, 100),
                MapIntent::of_chain(&ChainEntry {
                    base: at(1, 16),
                    pieces: Vec::new(),
                    fragments: vec![at(1, 200)],
                    fields: None,
                    rows: None,
                }),
                MapIntent::of_chain(&ChainEntry {
                    base: at(1, 16),
                    pieces: Vec::new(),
                    fragments: vec![at(1, 200), at(1, 400)],
                    fields: None,
                    rows: None,
                }),
                MapIntent::of_chain(&ChainEntry {
                    base: at(2, 600),
                    pieces: Vec::new(),
                    fragments: vec![at(2, 800)],
                    fields: None,
                    rows: None,
                }),
                MapIntent::entry(2, archive, 1000, 100),
                MapIntent::of_chain(&ChainEntry {
                    base: at(3, 1200),
                    pieces: Vec::new(),
                    fragments: vec![at(3, 1400)],
                    fields: None,
                    rows: None,
                }),
                MapIntent::Remove(3),
            ] {
                log.extend_from_slice(&framed(&intent));
            }
            // the whole log twice, as a replay over a map that already folded it would read
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let twice = [log.clone(), log].concat();
            std::fs::write(&map.intent_path, &twice).unwrap();
            map.close_all().await.expect("a close");
            let loaded = ArchiveMap::new("Shard-0", "T", &conf)
                .await
                .expect("the map loads");
            assert_eq!(
                loaded.chain_of(1).await.expect("a lookup"),
                Some(ChainEntry {
                    base: at(1, 16),
                    pieces: Vec::new(),
                    fragments: vec![at(1, 200), at(1, 400)],
                    fields: None,
                    rows: None,
                })
            );
            // a whole record ended partition 2's chain
            assert_eq!(
                loaded.chain_of(2).await.expect("a lookup"),
                Some(ChainEntry {
                    base: at(2, 1000),
                    pieces: Vec::new(),
                    fragments: vec![],
                    fields: None,
                    rows: None,
                })
            );
            // and a removal took partition 3 and its chain
            assert_eq!(loaded.chain_of(3).await.expect("a lookup"), None);
            // counted once each, however many times the log named them
            assert_eq!(loaded.partition_count(), 2);
            assert_eq!(loaded.chained_count(), 1);
            assert_eq!(
                loaded.tablet_usage(),
                loaded.tablet_usage_by_pass().await.expect("a pass")
            );
            loaded.close_all().await.expect("a close");
        });
    }

    /// A chain whose newest fragment never reached its archive is skipped, and the chain before stands
    #[test]
    fn a_chain_past_its_archive_keeps_the_chain_before() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            let archive = Uuid::new_v4();
            std::fs::write(
                conf.get_archive_path("T").join(archive.to_string()),
                vec![1u8; 1024],
            )
            .unwrap();
            let at = |offset: u64| ArchiveEntry {
                key: 7,
                archive,
                offset,
                size: 100,
            };
            let mut log = framed(&MapIntent::of_chain(&ChainEntry {
                base: at(16),
                pieces: Vec::new(),
                fragments: vec![at(200)],
                fields: None,
                rows: None,
            }));
            // the next fragment lies past the archive's end: a crash between its write and its sync
            log.extend_from_slice(&framed(&MapIntent::of_chain(&ChainEntry {
                base: at(16),
                pieces: Vec::new(),
                fragments: vec![at(200), at(2048)],
                fields: None,
                rows: None,
            })));
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            std::fs::write(&map.intent_path, &log).unwrap();
            map.close_all().await.expect("a close");
            let loaded = ArchiveMap::new("Shard-0", "T", &conf)
                .await
                .expect("the map loads");
            assert_eq!(
                loaded
                    .chain_of(7)
                    .await
                    .expect("a lookup")
                    .map(|chain| chain.fragments),
                Some(vec![at(200)])
            );
            loaded.close_all().await.expect("a close");
        });
    }

    /// A group's share of a table's tablet usage, summed in place from the counters, equals the
    /// sums over a copy of them
    /// ([O199](../../../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    ///
    /// A tick's replication report copied every table's three counters of 4,096 tablets and summed
    /// each group's tablets over the copy; it now sums them under the map's borrow. Every set of
    /// tablets a group may serve sums the same either way, past partitions added, a chain, a
    /// second partition on a tablet and one removed.
    #[test]
    fn a_groups_usage_summed_in_place_equals_the_copys() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            let archive = Uuid::new_v4();
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            // a partition on each of the first forty tablets, of sizes that tell them apart
            let at = |key: u64, offset: u64, size: usize| ArchiveEntry {
                key,
                archive,
                offset,
                size,
            };
            for tablet in 0..40u64 {
                let key = tablet << 52;
                let size = usize::try_from(100 + tablet).unwrap();
                map.set_partition(key, at(key, tablet * 4096, size), None);
            }
            // a second partition on tablet 7, a chain on tablet 9 and tablet 11's removed
            map.set_partition((7 << 52) | 1, at((7 << 52) | 1, 200_000, 64), None);
            let held = map.chain_of(9 << 52).await.expect("a lookup");
            let chain = ChainEntry {
                base: at(9 << 52, 9 * 4096, 109),
                pieces: Vec::new(),
                fragments: vec![at(9 << 52, 300_000, 32)],
                fields: None,
                rows: None,
            };
            map.set_chain(chain, held.as_ref());
            let held = map.chain_of(11 << 52).await.expect("a lookup");
            map.remove_partition(11 << 52, held.as_ref());
            // every set a group may serve: none, one, a run, scattered, every tablet, and one past
            // the counters, which counts nothing
            let all: Vec<u16> = (0..u16::try_from(crate::server::ring::TABLET_COUNT).unwrap()).collect();
            let sets: [&[u16]; 6] = [&[], &[7], &[5, 6, 7, 8, 9, 10, 11, 12], &[0, 9, 11, 39, 40], &all, &[9, 4096]];
            let copy = map.tablet_usage();
            for tablets in sets {
                // what the replication report summed over a copy before O199
                let sum = |per_tablet: &[u64]| -> u64 {
                    tablets
                        .iter()
                        .map(|tablet| per_tablet.get(usize::from(*tablet)).copied().unwrap_or(0))
                        .sum()
                };
                let in_place = map.usage_over(tablets);
                assert_eq!(in_place.bytes, sum(&copy.bytes), "bytes over {tablets:?}");
                assert_eq!(in_place.partitions, sum(&copy.partitions), "partitions over {tablets:?}");
                assert_eq!(in_place.chained, sum(&copy.chained), "chains over {tablets:?}");
            }
            // and the whole table's is every tablet's (F182)
            assert_eq!(map.usage_total(), map.usage_over(&all));
            assert_eq!(map.usage_total().partitions, 40);
            // and the figures are the partitions' own: tablet 7's two, 9's chain, 11's none
            assert_eq!(map.usage_over(&[7]).partitions, 2);
            assert_eq!(map.usage_over(&[7]).bytes, 107 + 64);
            assert_eq!(map.usage_over(&[9]).chained, 1);
            assert_eq!(map.usage_over(&[9]).bytes, 109 + 32);
            assert_eq!(map.usage_over(&[11]), super::GroupUsage::default());
            map.close_all().await.expect("a close");
        });
    }

    /// A map's usage version moves with every change to its counters and with nothing else, and a
    /// map opened again never takes its last one's
    /// ([O199](../../../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    ///
    /// A tick's replication report sums a group's tablets again only once its table's version moved,
    /// so a change that moved none would leave a group's figures stale, and a map made in a dropped
    /// one's place at the same count would have its sums taken for the old map's.
    #[test]
    fn a_maps_usage_version_moves_with_every_change_and_is_its_own() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            let archive = Uuid::new_v4();
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let at = |key: u64, offset: u64| ArchiveEntry {
                key,
                archive,
                offset,
                size: 100,
            };
            // reads move nothing
            let opened = map.usage_version();
            let _ = map.tablet_usage();
            let _ = map.usage_over(&[1, 2]);
            let _ = map.chain_of(1 << 52).await.expect("a lookup");
            assert_eq!(map.usage_version(), opened, "a read moved the version");
            // a set, a replacement and a removal each move it
            map.set_partition(1 << 52, at(1 << 52, 0), None);
            let set = map.usage_version();
            assert_ne!(set, opened, "a set left the version");
            let held = map.chain_of(1 << 52).await.expect("a lookup");
            map.set_partition(1 << 52, at(1 << 52, 4096), held.as_ref());
            let replaced = map.usage_version();
            assert_ne!(replaced, set, "a replacement left the version");
            let held = map.chain_of(1 << 52).await.expect("a lookup");
            map.remove_partition(1 << 52, held.as_ref());
            let removed = map.usage_version();
            assert_ne!(removed, replaced, "a removal left the version");
            // a commit writes the counters it has, and moves them not at all
            map.commit().await.expect("a commit");
            assert_eq!(map.usage_version(), removed, "a commit moved the version");
            map.close_all().await.expect("a close");
            // the same table's map opened again is a map of its own, at no version the last one had
            let reopened = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            for before in [opened, set, replaced, removed] {
                assert_ne!(reopened.usage_version(), before, "a map opened again took its last one's version");
            }
            reopened.close_all().await.expect("a close");
        });
    }

    /// An intent log replayed over the manifest it was already flushed into changes nothing
    ///
    /// What a crash between a commit's manifest and the deletion of the log it replaced leaves:
    /// every intent is replayed again, and the map and its counters land where they were, since
    /// each change moves the counters by what it replaces
    /// ([F76](../../../../../../docs/src/features/paged-archive-map.md)).
    #[test]
    fn an_intent_log_replayed_over_its_own_commit_changes_nothing() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            let archive = Uuid::new_v4();
            std::fs::write(
                conf.get_archive_path("T").join(archive.to_string()),
                vec![1u8; 1 << 20],
            )
            .unwrap();
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            // a run of changes, each logged as the compactor logs it and applied over what the
            // map held: inserts, a replacement, a chain, and a removal
            let at = |key: u64, offset: u64| ArchiveEntry {
                key,
                archive,
                offset,
                size: 100,
            };
            let mut log = Vec::new();
            for key in 0..50u64 {
                log.extend_from_slice(&framed(&MapIntent::Entry(at(key << 52, key * 128))));
                map.set_partition(key << 52, at(key << 52, key * 128), None);
            }
            let replaced = map.chain_of(3 << 52).await.expect("a lookup");
            log.extend_from_slice(&framed(&MapIntent::Entry(at(3 << 52, 9000))));
            map.set_partition(3 << 52, at(3 << 52, 9000), replaced.as_ref());
            let chain = ChainEntry {
                base: at(4 << 52, 4 * 128),
                pieces: Vec::new(),
                fragments: vec![at(4 << 52, 9200)],
                fields: None,
                rows: None,
            };
            let held = map.chain_of(4 << 52).await.expect("a lookup");
            log.extend_from_slice(&framed(&MapIntent::of_chain(&chain)));
            map.set_chain(chain, held.as_ref());
            let held = map.chain_of(5 << 52).await.expect("a lookup");
            log.extend_from_slice(&framed(&MapIntent::Remove(5 << 52)));
            map.remove_partition(5 << 52, held.as_ref());
            std::fs::write(&map.intent_path, &log).unwrap();
            // the commit lands and the crash takes the log's deletion with it
            map.commit().await.expect("a commit");
            let usage = map.tablet_usage();
            let bytes = map.archive_bytes();
            let mut whole = Vec::new();
            let mut scan = map.scan_all();
            while let Some(held) = scan.next().await.expect("a scan") {
                whole.push(held);
            }
            map.close_all().await.expect("a close");
            // opened again, the log replays over the manifest that already holds it
            let reopened = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            assert_eq!(reopened.tablet_usage(), usage);
            assert_eq!(reopened.archive_bytes(), bytes);
            assert_eq!(reopened.partition_count(), 49);
            let mut again = Vec::new();
            let mut scan = reopened.scan_all();
            while let Some(held) = scan.next().await.expect("a scan") {
                again.push(held);
            }
            assert_eq!(again, whole);
            assert_eq!(
                reopened.tablet_usage(),
                reopened.tablet_usage_by_pass().await.expect("a pass")
            );
            reopened.close_all().await.expect("a close");
        });
    }

    /// An archive written since the map's last commit is known again after a restart, and one an
    /// archive pass deleted since is not
    ///
    /// Item 339: replay took an archive out of `all_archives` on a `DeleteArchive` and put none
    /// in, so an archive named only by the log's entries, made since the last commit, was unknown
    /// after a restart: no archive pass weighed it, and once its records died it was never deleted.
    #[test]
    fn an_archive_written_since_the_last_commit_is_known_after_a_restart() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            // three archives made since the commit: one holding records, one holding a chain's
            // fragment, and one an archive pass emptied and deleted
            let (kept, fragmented, deleted) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
            for archive in [kept, fragmented, deleted] {
                std::fs::write(conf.get_archive_path("T").join(archive.to_string()), vec![1u8; 4096]).unwrap();
            }
            let at = |key: u64, archive: Uuid, offset: u64| ArchiveEntry {
                key,
                archive,
                offset,
                size: 100,
            };
            // the log as the compactor writes it: entries, a chain, a repoint, then the delete
            let mut log = Vec::new();
            log.extend_from_slice(&framed(&MapIntent::Entry(at(1 << 52, kept, 64))));
            log.extend_from_slice(&framed(&MapIntent::Entry(at(2 << 52, deleted, 64))));
            log.extend_from_slice(&framed(&MapIntent::of_chain(&ChainEntry {
                base: at(3 << 52, kept, 1024),
                pieces: Vec::new(),
                fragments: vec![at(3 << 52, fragmented, 64)],
                fields: None,
                rows: None,
            })));
            log.extend_from_slice(&framed(&MapIntent::Entry(at(2 << 52, kept, 2048))));
            log.extend_from_slice(&framed(&MapIntent::DeleteArchive(deleted)));
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let intent_path = map.intent_path.clone();
            map.close_all().await.expect("a close");
            std::fs::write(&intent_path, &log).unwrap();
            // opened again: the archives the log's standing entries name are known, so an archive
            // pass weighs them, and the deleted one is not
            let reopened = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let known = reopened.all_archives.borrow().clone();
            assert!(known.contains(&kept), "the archive holding records is unknown: {known:?}");
            assert!(known.contains(&fragmented), "the fragment's archive is unknown: {known:?}");
            assert!(!known.contains(&deleted), "the deleted archive is known: {known:?}");
            reopened.close_all().await.expect("a close");
        });
    }

    /// An archive a replayed entry names whose file is gone is not known, and the entry stands
    ///
    /// Its records stay named, so a read of them says the archive is missing by name and its
    /// bytes are counted, but the map names no file that is not there, which no archive pass may
    /// then open ([Resolved #361](../../../../../../docs/src/appendix/resolved/lost-archive-skipped.md))
    #[test]
    fn an_archive_missing_from_disk_is_not_known_after_replay() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            // one archive on disk, and one the log names whose file is gone
            let (kept, lost) = (Uuid::new_v4(), Uuid::new_v4());
            std::fs::write(conf.get_archive_path("T").join(kept.to_string()), vec![1u8; 4096]).unwrap();
            let at = |key: u64, archive: Uuid, offset: u64| ArchiveEntry {
                key,
                archive,
                offset,
                size: 100,
            };
            // a record in each, and a chain whose base is in the kept one and fragment in the lost
            let mut log = Vec::new();
            log.extend_from_slice(&framed(&MapIntent::Entry(at(1 << 52, kept, 64))));
            log.extend_from_slice(&framed(&MapIntent::Entry(at(2 << 52, lost, 64))));
            log.extend_from_slice(&framed(&MapIntent::of_chain(&ChainEntry {
                base: at(3 << 52, kept, 1024),
                pieces: Vec::new(),
                fragments: vec![at(3 << 52, lost, 128)],
                fields: None,
                rows: None,
            })));
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let intent_path = map.intent_path.clone();
            map.close_all().await.expect("a close");
            std::fs::write(&intent_path, &log).unwrap();
            // opened again: the lost archive is not known, the kept one is
            let reopened = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let known = reopened.all_archives.borrow().clone();
            assert!(known.contains(&kept), "the archive on disk is unknown: {known:?}");
            assert!(!known.contains(&lost), "an archive whose file is gone is known: {known:?}");
            // and both entries in the lost one stand, counted, so a read names what it lost
            let lost_entry = reopened.chain_of(2 << 52).await.expect("a lookup");
            assert_eq!(lost_entry.map(|chain| chain.base.archive), Some(lost));
            let chained = reopened.chain_of(3 << 52).await.expect("a lookup").expect("the chain stands");
            assert_eq!(chained.fragments.first().map(|fragment| fragment.archive), Some(lost));
            assert!(
                reopened.archive_bytes.borrow().get(&lost).is_some_and(|bytes| *bytes > 0),
                "the lost archive's records are not counted"
            );
            reopened.close_all().await.expect("a close");
        });
    }

    /// A chain is counted, gathered and committed as the map's other entries are
    ///
    /// Its fragments are bytes on its tablet and in their archives; an archive's records leave a
    /// chained base out, since a pass copying it alone would end the chain; the chains touching
    /// an archive are found by any of their records; and a commit and an open keep them
    /// ([F61](../../../../../../docs/src/features/fragmented-partitions.md)).
    #[test]
    fn a_chain_is_counted_gathered_and_saved() {
        use super::record_footprint;
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
            map.all_archives.borrow_mut().extend([a, b]);
            let at = |key: u64, archive: Uuid, offset: u64, size: usize| ArchiveEntry {
                key,
                archive,
                offset,
                size,
            };
            // partition 1 is one record in a; partition 2 has its base in a and a fragment in b
            map.set_partition(1, at(1, a, 16, 1000), None);
            let chain = ChainEntry {
                base: at(2, a, 1100, 2000),
                pieces: Vec::new(),
                fragments: vec![at(2, b, 16, 300)],
                fields: None,
                rows: None,
            };
            map.set_chain(chain.clone(), None);
            assert_eq!(map.chained_count(), 1);
            // the counters are what a pass counts, fragments as bytes and a chain as one partition
            let usage = map.tablet_usage();
            assert_eq!(usage, map.tablet_usage_by_pass().await.expect("a pass"));
            assert_eq!(usage.bytes.iter().sum::<u64>(), 3300);
            assert_eq!(usage.partitions.iter().sum::<u64>(), 2);
            assert_eq!(usage.chained.iter().sum::<u64>(), 1);
            // archive a's records leave the chained base out, and both archives find the chain
            let gathered = map.gather(&HashSet::from([a, b])).await.expect("a gather");
            assert_eq!(gathered[&a].records, vec![at(1, a, 16, 1000)]);
            assert!(gathered[&b].records.is_empty());
            assert_eq!(gathered[&a].chains, vec![chain.clone()]);
            assert_eq!(gathered[&b].chains, vec![chain.clone()]);
            // and b holds the fragment's bytes
            let load = map.sort_by_load();
            let b_used = load
                .sorted
                .iter()
                .find(|(_, ids)| ids.contains(&b))
                .map(|(used, _)| *used);
            assert_eq!(b_used, Some(record_footprint(300) as usize));
            // a commit and an open keep the chain
            let mut writer = map.compact_map().await.expect("a save");
            writer.close().await.expect("a close");
            map.close_all().await.expect("a close");
            let reopened = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            assert_eq!(
                reopened.chain_of(2).await.expect("a lookup"),
                Some(chain.clone())
            );
            assert_eq!(reopened.tablet_usage(), usage);
            // a whole record ends it, and its fragments' bytes go with it
            reopened.set_partition(2, at(2, b, 400, 2100), Some(&chain));
            assert_eq!(
                reopened
                    .chain_of(2)
                    .await
                    .expect("a lookup")
                    .map(|chain| chain.fragments),
                Some(vec![])
            );
            assert_eq!(
                reopened.tablet_usage(),
                reopened.tablet_usage_by_pass().await.expect("a pass")
            );
            assert_eq!(reopened.chained_count(), 0);
            reopened.close_all().await.expect("a close");
        });
    }

    /// The map's delta is flushed into a run at its cap, and its intent log is begun again only
    /// past its own bound
    ///
    /// A flush writes the delta and the merges it makes due, not the whole map, so it is the
    /// delta's size that triggers it. It keeps the log, which replays over the runs it was flushed
    /// into to the same map, and touches nothing but the map's directory: the log lives under the
    /// archive directory, and a flush that had to delete it there ended the compactor whenever
    /// that directory could not be written ([F76](../../../../../../docs/src/features/paged-archive-map.md)).
    #[test]
    fn the_map_is_flushed_by_its_delta_and_its_log() {
        use super::MAP_FOLD_FLOOR;
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::builder().delta_entries(100)).await;
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            let archive = Uuid::new_v4();
            // an empty delta is not due, and a log is begun again past the floor and not before
            assert!(!map.flush_due());
            assert!(!map.rotate_due(MAP_FOLD_FLOOR));
            assert!(map.rotate_due(MAP_FOLD_FLOOR + 1));
            // a delta at its cap is due
            for key in 0..99u64 {
                let entry = ArchiveEntry {
                    key,
                    archive,
                    offset: key,
                    size: 10,
                };
                map.set_partition(key, entry, None);
            }
            assert!(!map.flush_due());
            let entry = ArchiveEntry {
                key: 99,
                archive,
                offset: 99,
                size: 10,
            };
            map.set_partition(99, entry, None);
            assert!(map.flush_due());
            // a commit empties it into a run, and leaves the intent log as it was
            let logged = framed(&MapIntent::entry(99, archive, 99, 10));
            std::fs::write(&map.intent_path, &logged).unwrap();
            map.commit().await.expect("a commit");
            assert!(!map.flush_due());
            assert_eq!(map.index().delta_len(), 0);
            assert_eq!(map.index().run_count(), 1);
            assert_eq!(std::fs::read(&map.intent_path).unwrap(), logged);
            // and a rotation commits and begins the log again
            let mut writer = map.compact_map().await.expect("a rotation");
            writer.close().await.expect("a close");
            assert_eq!(std::fs::metadata(&map.intent_path).unwrap().len(), 0);
            assert_eq!(map.partition_count(), 100);
            map.close_all().await.expect("a close");
        });
    }

    /// Archives are ordered by what they hold, and every chosen archive's records are gathered in
    /// one pass over the index (O68)
    ///
    /// Every archive compaction copied the shard's whole partition index into vectors per
    /// archive, five million entries a shard on the lab, to compact the few archives below half
    /// used. It counts bytes per archive as the map changes, and gathers the archives it compacts
    /// in one pass over the paged index
    /// ([O68](../../../../../../docs/src/appendix/optimizations.md#o68-every-archive-compaction-copies-the-shards-whole-partition-index)).
    #[test]
    fn archives_are_ordered_by_load_and_gathered_in_one_pass() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::builder().delta_entries(2)).await;
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            // three archives holding one, two and three partitions of 128 bytes, committed into
            // runs of two as they go
            let archives = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
            let mut key = 0u64;
            for (at, archive) in archives.iter().enumerate() {
                map.all_archives.borrow_mut().insert(*archive);
                for _ in 0..=at {
                    let entry = ArchiveEntry {
                        key: key << 50,
                        archive: *archive,
                        offset: key * 128,
                        size: 128,
                    };
                    map.set_partition(key << 50, entry, None);
                    key += 1;
                    if map.flush_due() {
                        map.commit().await.expect("a commit");
                    }
                }
            }
            // ordered least used first, by the bytes each holds: every record's payload and its
            // sixteen byte prefix (item 179)
            let sorted = map.sort_by_load();
            let order: Vec<(usize, Vec<Uuid>)> = sorted.sorted.into_iter().collect();
            let expected: Vec<(usize, Vec<Uuid>)> = archives
                .iter()
                .enumerate()
                .map(|(at, archive)| ((at + 1) * (128 + 16), vec![*archive]))
                .collect();
            assert_eq!(order, expected);
            assert_eq!(
                map.archive_bytes(),
                map.archive_bytes_by_pass().await.expect("a pass")
            );
            // and each archive's records are its own, all of them
            let gathered = map
                .gather(&archives.iter().copied().collect())
                .await
                .expect("a gather");
            for (at, archive) in archives.iter().enumerate() {
                let records = &gathered[archive].records;
                assert_eq!(records.len(), at + 1);
                assert!(records.iter().all(|entry| entry.archive == *archive));
            }
            // an archive nothing lives in has none, which is what marks it for deletion
            let nothing = map
                .gather(&HashSet::from([Uuid::new_v4()]))
                .await
                .expect("a gather");
            assert!(nothing.is_empty());
            map.close_all().await.expect("a close");
        });
    }

    /// A long intent log is read back in blocks, not with three device reads a record (item 140)
    ///
    /// Each record's size, checksum and payload were direct reads of their own, so a map
    /// intent log of half a million records took a shard minutes to replay and failed the
    /// node's readiness timeout on every restart ([Resolved #140](../../../../../../docs/src/appendix/resolved/intent-log-read-ahead.md)).
    #[test]
    fn a_long_intent_log_is_read_in_blocks() {
        use super::super::reader::IntentLogReader;
        LocalExecutor::default().run(async {
            // a hundred thousand framed intents in one log
            let temp_dir = test_dir();
            let path = temp_dir.path().join("intents");
            let mut log = Vec::new();
            for key in 0..100_000u64 {
                log.extend_from_slice(&framed(&MapIntent::Remove(key)));
            }
            std::fs::write(&path, &log).expect("a log");
            // every one comes back, in order
            let mut reader = IntentLogReader::new(&path).await.expect("a reader");
            let mut next = 0u64;
            while let Some(read) = reader.next_buff().await.expect("a record") {
                let archived =
                    rkyv::access::<super::ArchivedMapIntent, rkyv::rancor::Error>(&read[..])
                        .expect("an intent");
                let intent = rkyv::deserialize::<MapIntent, rkyv::rancor::Error>(archived)
                    .expect("an intent");
                assert!(
                    matches!(intent, MapIntent::Remove(key) if key == next),
                    "{intent:?}"
                );
                next += 1;
            }
            assert_eq!(next, 100_000, "the log was not read to its end");
            assert!(!reader.truncated, "a whole log was read as a damaged one");
            // in a handful of device reads, not three hundred thousand
            let blocks = (log.len() as u64).div_ceil(4 * 1024 * 1024) + 1;
            assert!(
                reader.device_reads <= blocks,
                "{} records took {} device reads",
                next,
                reader.device_reads
            );
            reader.close().await.expect("a close");
        });
    }

    /// Frame some bytes the way an archive record is framed, which is how an intent is too
    ///
    /// # Arguments
    ///
    /// * `payload` - What the record holds
    fn archive_framed(payload: &[u8]) -> Vec<u8> {
        // the same checksum an intent carries, over the payload alone
        let mut hasher = GxHasher::default();
        hasher.write(payload);
        let mut record = Vec::with_capacity(16 + payload.len());
        record.extend_from_slice(&payload.len().to_le_bytes());
        record.extend_from_slice(&hasher.finish().to_le_bytes());
        record.extend_from_slice(payload);
        record
    }

    /// A whole frame past an intent log's end that is no intent ends the log (item 148)
    ///
    /// A partial flush wrote a whole aligned buffer, and what lay past the log's end in it was
    /// recycled memory: on the lab, archive records of the same table, whose framing and
    /// checksum an intent's share. After a crash the reader took the first one for an intent,
    /// passed its checksum, failed to decode it, and failed the shard, so the node never started
    /// again ([Resolved #148](../../../../../../docs/src/appendix/resolved/stale-intent-log-tail.md)).
    #[test]
    fn a_foreign_frame_past_an_intent_logs_end_ends_it() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let path = temp_dir.path().join("intents");
            // three intents, then an archive record the way the lab's file had one, then zeros
            let mut log = Vec::new();
            for key in 0..3u64 {
                log.extend_from_slice(&framed(&MapIntent::Remove(key)));
            }
            log.extend_from_slice(&archive_framed(
                b"My Boss, My Hero2001-12-14/ovLJAwkA28f8lwLL5Pq",
            ));
            log.resize(4096, 0);
            std::fs::write(&path, &log).expect("a log");
            // every intent before it is read, and the log ends there
            let intents = super::read_intents(&path)
                .await
                .expect("a log with a stale tail loads");
            assert_eq!(intents.len(), 3, "the three removes were not read");
            assert!(intents
                .iter()
                .enumerate()
                .all(|(at, intent)| matches!(intent, MapIntent::Remove(key) if *key == at as u64)));
        });
    }

    /// An intent log copied while it is written holds zeros past its end, never stale memory (item 148)
    ///
    /// What a crash leaves: the writer synced a partial buffer and was never closed, so nothing
    /// truncated the file to its end. glommio recycles DMA buffers without zeroing them, and a
    /// partial flush wrote the whole buffer
    /// ([Resolved #148](../../../../../../docs/src/appendix/resolved/stale-intent-log-tail.md)).
    #[test]
    fn an_intent_log_synced_but_not_closed_holds_zeros_past_its_end() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let path = temp_dir.path().join("intents");
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .dma_open(&path)
                .await
                .expect("a file");
            // recycled buffers full of archive records, which a fresh allocation may reuse
            let record = archive_framed(&[b'x'; 360]);
            let pollute = |file: &DmaFile| {
                for _ in 0..16 {
                    let mut stale = file.alloc_dma_buffer(128 * 1024);
                    for chunk in stale.as_bytes_mut().chunks_mut(record.len()) {
                        let len = chunk.len();
                        chunk.copy_from_slice(&record[..len]);
                    }
                    drop(stale);
                }
            };
            pollute(&file);
            let mut writer = DmaStreamWriterBuilder::new(file.dup().expect("a dup"))
                .with_buffer_size(128 * 1024)
                .build();
            // intents, synced the way the compactor syncs its map writer
            let mut written = 0usize;
            for key in 0..100u64 {
                let frame = framed(&MapIntent::Remove(key));
                written += frame.len();
                writer.write_all(&frame).await.expect("a write");
            }
            pollute(&file);
            writer.sync().await.expect("a sync");
            // the file as a crash leaves it
            let on_disk = std::fs::read(&path).expect("the file");
            let stale = on_disk[written..].iter().filter(|byte| **byte != 0).count();
            assert_eq!(
                stale, 0,
                "{stale} bytes past the intent log's end are not zero"
            );
            writer.close().await.expect("a close");
            file.close().await.expect("a close");
        });
    }

    /// A save a crash left half done does not stop the map being saved again (item 135)
    ///
    /// A save writes the whole map to a temp file and renames it over the live one. A process
    /// killed between the two leaves the temp file behind, and the next start's first save
    /// used to refuse to create it with `AlreadyExists`, which failed the shard and the node
    /// on every restart after that ([Resolved #135](../../../../../../docs/src/appendix/resolved/leftover-temp-map.md)).
    #[test]
    fn a_leftover_temp_map_does_not_stop_a_save() {
        use super::super::conf::FileSystemTableConf;
        use super::ArchiveMap;
        use futures::AsyncWriteExt as _;
        LocalExecutor::default().run(async {
            // a table's map under a directory of its own
            let temp_dir = test_dir();
            let conf = FileSystemTableConf::builder()
                .latency_sensitive(
                    super::super::conf::FileSystemLatencyWriterConf::builder()
                        .path(temp_dir.path()),
                )
                .throughput_sensitive(
                    super::super::conf::FileSystemThroughputWriterConf::builder()
                        .path(temp_dir.path()),
                );
            conf.setup_paths("T").await.expect("paths");
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            // what a save killed before its rename leaves: a partly written temp map
            std::fs::write(&map.temp_map_path, vec![0xAB; 12_345]).expect("a leftover temp map");
            // the next save goes through, and replaces the leftover rather than keeping it
            let mut writer = map
                .compact_map()
                .await
                .expect("a leftover temp map stopped the save");
            writer.close().await.expect("a close");
            assert!(
                !map.temp_map_path.exists(),
                "the save left its temp map behind instead of renaming it"
            );
            // and the map it saved loads back
            let reopened = ArchiveMap::new("Shard-0", "T", &conf).await;
            assert!(
                reopened.is_ok(),
                "the saved map did not load: {:?}",
                reopened.err()
            );
            map.close_all().await.expect("a close");
        });
    }

    /// Removing an archive does not hold the handle map across the close, so a read that lands
    /// while the handle is closing is served rather than panicking the shard
    ///
    /// Two archives are open. One task removes the first, whose close is an io_uring operation
    /// that suspends it; a second task reads the other through the handle cache meanwhile.
    /// Before [item 111](../../../../../../docs/src/appendix/resolved/archive-removal-borrow.md)
    /// the removal's `borrow_mut` lived across the await and the read's `borrow` panicked with
    /// "already mutably borrowed", taking the executor with it.
    #[test]
    fn removing_an_archive_does_not_hold_the_handle_map_across_the_close() {
        use super::super::conf::FileSystemTableConf;
        use super::ArchiveMap;
        use futures::AsyncWriteExt as _;
        use std::rc::Rc;
        LocalExecutor::default().run(async {
            // a table's map under a directory of its own
            let temp_dir = test_dir();
            let conf = FileSystemTableConf::builder()
                .latency_sensitive(
                    super::super::conf::FileSystemLatencyWriterConf::builder()
                        .path(temp_dir.path()),
                )
                .throughput_sensitive(
                    super::super::conf::FileSystemThroughputWriterConf::builder()
                        .path(temp_dir.path()),
                );
            conf.setup_paths("T").await.expect("paths");
            let map = Rc::new(ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map"));
            // two archives, both open in the handle cache
            let first = *map.active.borrow();
            let mut writer = map.get_active_writer().await.expect("a writer");
            writer.write_all(b"first").await.expect("a write");
            writer.close().await.expect("a close");
            let second = Uuid::new_v4();
            *map.active.borrow_mut() = second;
            let mut writer = map.get_active_writer().await.expect("a writer");
            writer.write_all(b"second").await.expect("a write");
            writer.close().await.expect("a close");
            assert!(map.loaded_archives.borrow().contains_key(&first));
            assert!(map.loaded_archives.borrow().contains_key(&second));
            // the removal suspends at the close; the read lands while it is suspended
            let remover = map.clone();
            let removing =
                glommio::spawn_local(async move { remover.remove_archive(&first).await });
            let reader = map.clone();
            let reading = glommio::spawn_local(async move { reader.get_archive(&second).await });
            removing.await;
            let handle = reading
                .await
                .expect("the read failed while an archive was being removed");
            handle.release().await.expect("a close");
            // the removed archive is gone from the cache and the other is still there
            assert!(!map.loaded_archives.borrow().contains_key(&first));
            assert!(map.loaded_archives.borrow().contains_key(&second));
            assert!(!map.all_archives.borrow().contains(&first));
            map.close_all().await.expect("a close");
        });
    }

    /// A `Chain` intent is the bytes a chain was logged as before pieces, so every log written
    /// before F133 reads back as it was written, and one written now reads in an older build
    ///
    /// The mirror below is the map's intent and chain as they stood before pieces: the same
    /// variants in the same order, and a chain of a base and its fragments.
    #[test]
    fn a_logged_chain_is_the_bytes_it_always_was() {
        use rkyv::{Archive, Serialize};
        /// A chain as it was archived before pieces
        #[derive(Archive, Serialize)]
        struct OldChain {
            /// The base record
            base: ArchiveEntry,
            /// The fragments, oldest first
            fragments: Vec<ArchiveEntry>,
        }
        /// The map's intent as it was archived before pieces
        #[derive(Archive, Serialize)]
        #[allow(dead_code)]
        enum OldIntent {
            /// An archive deleted
            DeleteArchive(Uuid),
            /// A whole record
            Entry(ArchiveEntry),
            /// A partition pruned
            Remove(u64),
            /// A whole chain
            Chain(OldChain),
        }
        let archive = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
        let at = |offset: u64, size: usize| ArchiveEntry {
            key: 7,
            archive,
            offset,
            size,
        };
        let chain = ChainEntry {
            base: at(16, 900),
            pieces: Vec::new(),
            fragments: vec![at(1000, 40), at(2000, 41)],
            fields: None,
            rows: None,
        };
        // a chain of no pieces is logged as a `Chain`, byte for byte as the old build logged it
        let now = rkyv::to_bytes::<rkyv::rancor::Error>(&MapIntent::of_chain(&chain)).unwrap();
        let old = rkyv::to_bytes::<rkyv::rancor::Error>(&OldIntent::Chain(OldChain {
            base: at(16, 900),
            fragments: vec![at(1000, 40), at(2000, 41)],
        }))
        .unwrap();
        assert_eq!(now.as_slice(), old.as_slice());
        // the archived intent is the size it was, which is where a reader finds an old frame's root
        assert_eq!(
            std::mem::size_of::<super::ArchivedMapIntent>(),
            std::mem::size_of::<ArchivedOldIntent>()
        );
        // and the old bytes read back as the chain they named
        let read = rkyv::access::<super::ArchivedMapIntent, rkyv::rancor::Error>(&old)
            .and_then(rkyv::deserialize::<MapIntent, rkyv::rancor::Error>)
            .expect("an old chain reads");
        assert_eq!(read.chain(), Some(chain));
        // a chain in pieces is a `Pieces` intent, which round-trips with its pieces
        let pieced = ChainEntry {
            base: at(16, 900),
            pieces: vec![at(1000, 1 << 20), at(2_048_592, 512)],
            fragments: vec![at(3_000_000, 40)],
            fields: None,
            rows: None,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&MapIntent::of_chain(&pieced)).unwrap();
        let read = rkyv::access::<super::ArchivedMapIntent, rkyv::rancor::Error>(&bytes)
            .and_then(rkyv::deserialize::<MapIntent, rkyv::rancor::Error>)
            .expect("a chain in pieces reads");
        assert!(matches!(read, MapIntent::Pieces(_)));
        assert_eq!(read.chain(), Some(pieced));
        // a chain with a fields record is a `Fields` intent, which round-trips with it (F155)
        let fielded = ChainEntry::single(at(16, 900)).with_fields(Some(at(9000, 300)));
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&MapIntent::of_chain(&fielded)).unwrap();
        let read = rkyv::access::<super::ArchivedMapIntent, rkyv::rancor::Error>(&bytes)
            .and_then(rkyv::deserialize::<MapIntent, rkyv::rancor::Error>)
            .expect("a chain with a fields record reads");
        assert!(matches!(read, MapIntent::Fields(_)));
        assert_eq!(read.chain(), Some(fielded));
    }

    /// A `Fields` intent's chain is the bytes of its fields in their order, so a log written today
    /// reads back the same tomorrow (F155)
    #[test]
    fn a_logged_fields_chain_is_pinned() {
        use rkyv::{Archive, Serialize};
        /// `LoggedFields` as it was first written
        #[derive(Archive, Serialize)]
        struct PinnedFields {
            /// The base record
            base: ArchiveEntry,
            /// Its pieces
            pieces: Vec<ArchiveEntry>,
            /// The fragments over them
            fragments: Vec<ArchiveEntry>,
            /// The fields record
            fields: ArchiveEntry,
        }
        let archive = Uuid::from_u128(0xfedc_ba98_7654_3210_fedc_ba98_7654_3210);
        let at = |offset: u64, size: usize| ArchiveEntry {
            key: 11,
            archive,
            offset,
            size,
        };
        let logged = super::LoggedFields {
            base: at(16, 16_720),
            pieces: vec![],
            fragments: vec![],
            fields: at(1 << 20, 336),
        };
        let pinned = PinnedFields {
            base: at(16, 16_720),
            pieces: vec![],
            fragments: vec![],
            fields: at(1 << 20, 336),
        };
        let now = rkyv::to_bytes::<rkyv::rancor::Error>(&logged).unwrap();
        let first = rkyv::to_bytes::<rkyv::rancor::Error>(&pinned).unwrap();
        assert_eq!(now.as_slice(), first.as_slice());
    }

    /// A build from before fields records reads a `Fields` intent as no intent it knows, which is
    /// why no node writes one until the fields wire is activated (F155)
    ///
    /// The mirror is the map's intent as it stood after pieces: the five variants it had.
    #[test]
    fn an_older_reader_stops_at_a_fields_intent() {
        use rkyv::{Archive, Serialize};
        /// A chain as `Chain` logs it
        #[derive(Archive, Serialize)]
        struct OldChain {
            /// The base record
            base: ArchiveEntry,
            /// The fragments, oldest first
            fragments: Vec<ArchiveEntry>,
        }
        /// A chain as `Pieces` logs it
        #[derive(Archive, Serialize)]
        struct OldPieces {
            /// The base record
            base: ArchiveEntry,
            /// Its pieces
            pieces: Vec<ArchiveEntry>,
            /// The fragments over them
            fragments: Vec<ArchiveEntry>,
        }
        /// The map's intent before fields records
        #[derive(Archive, Serialize)]
        #[allow(dead_code)]
        enum OldIntent {
            /// An archive deleted
            DeleteArchive(Uuid),
            /// A whole record
            Entry(ArchiveEntry),
            /// A partition pruned
            Remove(u64),
            /// A whole chain
            Chain(OldChain),
            /// A chain in pieces
            Pieces(Box<OldPieces>),
        }
        let at = |offset: u64, size: usize| ArchiveEntry {
            key: 3,
            archive: Uuid::nil(),
            offset,
            size,
        };
        let chain = ChainEntry::single(at(16, 900)).with_fields(Some(at(9000, 300)));
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&MapIntent::of_chain(&chain)).unwrap();
        // the archived intent kept its size, and an older reader refuses the new variant's frame
        assert_eq!(
            std::mem::size_of::<super::ArchivedMapIntent>(),
            std::mem::size_of::<ArchivedOldIntent>()
        );
        assert!(rkyv::access::<ArchivedOldIntent, rkyv::rancor::Error>(&bytes).is_err());
        // while every intent it knows reads as it did
        let whole = rkyv::to_bytes::<rkyv::rancor::Error>(&MapIntent::of_chain(&ChainEntry::single(at(16, 900)))).unwrap();
        assert!(rkyv::access::<ArchivedOldIntent, rkyv::rancor::Error>(&whole).is_ok());
    }

    /// A `Counted` intent's chain is the bytes of its fields in their order, so a log written today reads
    /// back the same tomorrow
    /// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    #[test]
    fn a_logged_counted_chain_is_pinned() {
        use rkyv::{Archive, Serialize};
        /// `LoggedCounted` as it was first written
        #[derive(Archive, Serialize)]
        struct PinnedCounted {
            /// The base record
            base: ArchiveEntry,
            /// Its pieces
            pieces: Vec<ArchiveEntry>,
            /// The fragments over them
            fragments: Vec<ArchiveEntry>,
            /// The live rows of the base and its pieces
            rows: u32,
        }
        let archive = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
        let at = |offset: u64, size: usize| ArchiveEntry {
            key: 17,
            archive,
            offset,
            size,
        };
        let logged = super::LoggedCounted {
            base: at(16, 1 << 20),
            pieces: vec![at(1_048_608, 900_000)],
            fragments: vec![at(2 << 20, 77)],
            rows: 4_321,
        };
        let pinned = PinnedCounted {
            base: at(16, 1 << 20),
            pieces: vec![at(1_048_608, 900_000)],
            fragments: vec![at(2 << 20, 77)],
            rows: 4_321,
        };
        let now = rkyv::to_bytes::<rkyv::rancor::Error>(&logged).unwrap();
        let first = rkyv::to_bytes::<rkyv::rancor::Error>(&pinned).unwrap();
        assert_eq!(now.as_slice(), first.as_slice());
    }

    /// A build from before counted chains reads a `Counted` intent as no intent it knows, which is why no
    /// cluster node counts a chain's rows until the wire that counts them is activated; a chain nothing
    /// counted logs as it always did, and a counted one reads back with its rows
    /// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    ///
    /// The mirror is the map's intent as it stood after fields records: the six variants it had.
    #[test]
    fn an_older_reader_stops_at_a_counted_intent() {
        use rkyv::{Archive, Serialize};
        /// A chain as `Chain` logs it
        #[derive(Archive, Serialize)]
        struct OldChain {
            /// The base record
            base: ArchiveEntry,
            /// The fragments, oldest first
            fragments: Vec<ArchiveEntry>,
        }
        /// A chain as `Pieces` logs it
        #[derive(Archive, Serialize)]
        struct OldPieces {
            /// The base record
            base: ArchiveEntry,
            /// Its pieces
            pieces: Vec<ArchiveEntry>,
            /// The fragments over them
            fragments: Vec<ArchiveEntry>,
        }
        /// A chain as `Fields` logs it
        #[derive(Archive, Serialize)]
        struct OldFields {
            /// The base record
            base: ArchiveEntry,
            /// Its pieces
            pieces: Vec<ArchiveEntry>,
            /// The fragments over them
            fragments: Vec<ArchiveEntry>,
            /// The fields record
            fields: ArchiveEntry,
        }
        /// The map's intent before counted chains
        #[derive(Archive, Serialize)]
        #[allow(dead_code)]
        enum OldIntent {
            /// An archive deleted
            DeleteArchive(Uuid),
            /// A whole record
            Entry(ArchiveEntry),
            /// A partition pruned
            Remove(u64),
            /// A whole chain
            Chain(OldChain),
            /// A chain in pieces
            Pieces(Box<OldPieces>),
            /// A chain with a fields record
            Fields(Box<OldFields>),
        }
        let at = |offset: u64, size: usize| ArchiveEntry {
            key: 3,
            archive: Uuid::nil(),
            offset,
            size,
        };
        // a counted whole record, and counted pieces with a fragment over them
        let single = ChainEntry::single(at(16, 900)).with_rows(Some(12));
        let pieced = ChainEntry {
            base: at(16, 900),
            pieces: vec![at(1_000, 800)],
            fragments: vec![at(2_000, 50)],
            fields: None,
            rows: Some(30),
        };
        // the archived intent kept its size, and an older reader refuses either counted frame
        assert_eq!(
            std::mem::size_of::<super::ArchivedMapIntent>(),
            std::mem::size_of::<ArchivedOldIntent>()
        );
        for chain in [&single, &pieced] {
            let intent = MapIntent::of_chain(chain);
            assert!(intent.is_kind(super::MapIntentKinds::Counted));
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&intent).unwrap();
            assert!(rkyv::access::<ArchivedOldIntent, rkyv::rancor::Error>(&bytes).is_err());
            // and this build reads it back whole, its rows with it
            let read = rkyv::from_bytes::<MapIntent, rkyv::rancor::Error>(&bytes).unwrap();
            assert_eq!(read.chain().as_ref(), Some(chain));
        }
        // while a chain nothing counted logs as a build before it reads
        for chain in [single.clone().with_rows(None), pieced.clone().with_rows(None)] {
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&MapIntent::of_chain(&chain)).unwrap();
            assert!(rkyv::access::<ArchivedOldIntent, rkyv::rancor::Error>(&bytes).is_ok());
        }
    }

    /// A counted chain is replayed with its rows, a whole record and pieces under fragments alike, gathered
    /// with them, its single record's rows beside its record, kept by a commit and an open, read back from
    /// the index's counted pages, and ended by a whole record set over it with nothing counted
    /// ([O203](../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    #[test]
    fn a_counted_chain_is_replayed_gathered_and_saved_with_its_rows() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            let a = Uuid::new_v4();
            std::fs::write(conf.get_archive_path("T").join(a.to_string()), vec![1u8; 16384]).unwrap();
            let at = |key: u64, offset: u64, size: usize| ArchiveEntry {
                key,
                archive: a,
                offset,
                size,
            };
            // a counted whole record, counted pieces with a fragment over them, and a record nothing counted
            let single = ChainEntry::single(at(1, 16, 900)).with_rows(Some(12));
            let pieced = ChainEntry {
                base: at(2, 1_024, 900),
                pieces: vec![at(2, 2_048, 800)],
                fragments: vec![at(2, 4_096, 50)],
                fields: None,
                rows: Some(30),
            };
            let plain = ChainEntry::single(at(3, 8_192, 700));
            let mut log = Vec::new();
            for intent in [
                MapIntent::of_chain(&single),
                MapIntent::of_chain(&pieced),
                MapIntent::Entry(plain.base),
            ] {
                log.extend_from_slice(&framed(&intent));
            }
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            std::fs::write(&map.intent_path, log).unwrap();
            map.close_all().await.expect("a close");
            // replayed with their rows, the record nothing counted with none
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("the map loads");
            for chain in [&single, &pieced, &plain] {
                assert_eq!(map.chain_of(chain.base.key).await.expect("a lookup").as_ref(), Some(chain));
            }
            // gathered: the counted record with its rows beside it, the chain whole with its own
            let gathered = map.gather(&HashSet::from([a])).await.expect("a gather");
            assert_eq!(gathered[&a].records, vec![single.base, plain.base]);
            assert_eq!(gathered[&a].rows, std::collections::HashMap::from([(1, 12)]));
            assert_eq!(gathered[&a].chains, vec![pieced.clone()]);
            // a commit and an open keep them, read back from the index's pages
            let mut writer = map.compact_map().await.expect("a save");
            writer.close().await.expect("a close");
            map.close_all().await.expect("a close");
            let reopened = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            for chain in [&single, &pieced, &plain] {
                assert_eq!(reopened.chain_of(chain.base.key).await.expect("a lookup").as_ref(), Some(chain));
            }
            // a whole record nothing counted set over a counted one ends its count
            reopened.set_partition(1, at(1, 12_000, 600), Some(&single));
            assert_eq!(reopened.chain_of(1).await.expect("a lookup").map(|chain| chain.rows), Some(None));
            reopened.close_all().await.expect("a close");
        });
    }

    /// A partition's fields record is replayed with its chain or not at all, counted in its
    /// archive's bytes, its archive known, gathered as a chain, kept by a commit and an open, and
    /// dropped with its bytes by a whole record set over it (F155)
    #[test]
    fn a_partition_with_a_fields_record_is_replayed_counted_gathered_and_saved() {
        use super::record_footprint;
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            // the base in a, its fields record in b alone
            let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
            for archive in [a, b] {
                std::fs::write(conf.get_archive_path("T").join(archive.to_string()), vec![1u8; 8192]).unwrap();
            }
            let at = |key: u64, archive: Uuid, offset: u64, size: usize| ArchiveEntry {
                key,
                archive,
                offset,
                size,
            };
            let fielded = ChainEntry::single(at(5, a, 16, 4000)).with_fields(Some(at(5, b, 16, 300)));
            // a fields record past its archive's end, as a crash before its sync would leave it
            let torn = ChainEntry::single(at(5, a, 4100, 2000)).with_fields(Some(at(5, b, 9000, 300)));
            let mut log = Vec::new();
            for intent in [MapIntent::of_chain(&fielded), MapIntent::of_chain(&torn)] {
                log.extend_from_slice(&framed(&intent));
            }
            // replayed twice, as a log folded into a map whose deletion a crash stopped is
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            std::fs::write(&map.intent_path, [log.clone(), log].concat()).unwrap();
            map.close_all().await.expect("a close");
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("the map loads");
            // the torn chain is skipped, and the one before it stands with its fields record
            assert_eq!(map.chain_of(5).await.expect("a lookup"), Some(fielded.clone()));
            // the archive holding the fields record alone is known and counted, so no pass or sweep
            // takes it while the chain names it
            assert!(map.all_archives.borrow().contains(&b));
            assert_eq!(map.archive_bytes().get(&b).copied(), Some(record_footprint(300)));
            assert_eq!(map.archive_bytes(), map.archive_bytes_by_pass().await.expect("a pass"));
            // the tablet counts the partition once, the fields record's bytes beside its base's, and
            // no chain: a fields record is no fragment
            let usage = map.tablet_usage();
            assert_eq!(usage, map.tablet_usage_by_pass().await.expect("a pass"));
            assert_eq!(usage.bytes.iter().sum::<u64>(), 4300);
            assert_eq!(usage.partitions.iter().sum::<u64>(), 1);
            assert_eq!(usage.chained.iter().sum::<u64>(), 0);
            // gathered as a chain for both archives, never as a record of its own
            let gathered = map.gather(&HashSet::from([a, b])).await.expect("a gather");
            assert!(gathered[&a].records.is_empty());
            assert_eq!(gathered[&a].chains, vec![fielded.clone()]);
            assert_eq!(gathered[&b].chains, vec![fielded.clone()]);
            // what a fold reads is the base alone, and the fields view its fields record
            assert!(fielded.is_single());
            assert_eq!(fielded.records().count(), 1);
            assert_eq!(fielded.held_records().count(), 2);
            assert_eq!(fielded.fields_view(), Some(ChainEntry::single(at(5, b, 16, 300))));
            // a commit and an open keep it, read back from the index's pages
            let mut writer = map.compact_map().await.expect("a save");
            writer.close().await.expect("a close");
            map.close_all().await.expect("a close");
            let reopened = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            assert_eq!(reopened.chain_of(5).await.expect("a lookup"), Some(fielded.clone()));
            assert!(reopened.all_archives.borrow().contains(&b));
            assert_eq!(reopened.archive_bytes(), reopened.archive_bytes_by_pass().await.expect("a pass"));
            // a whole record set over it ends its fields record, and its bytes leave b
            reopened.set_partition(5, at(5, a, 6200, 1500), Some(&fielded));
            assert_eq!(reopened.chain_of(5).await.expect("a lookup").map(|chain| chain.fields), Some(None));
            assert_eq!(reopened.archive_bytes().get(&b), None);
            reopened.close_all().await.expect("a close");
        });
    }


    /// A partition in pieces is replayed whole or not at all, counted with every piece's bytes, its
    /// pieces' archives known and weighed, gathered as a chain, and kept by a commit and an open
    ///
    /// An archive holding only a partition's pieces is live: counted, so no archive pass deletes it
    /// as empty, and known, so the sweep never takes it as an orphan (F133).
    #[test]
    fn a_partition_in_pieces_is_replayed_counted_gathered_and_saved() {
        use super::record_footprint;
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = table_conf(&temp_dir, ArchiveMapConf::default()).await;
            committed(&conf, &[]).await;
            // the base in a, its pieces in b alone, and a fragment over them in a
            let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
            for archive in [a, b] {
                std::fs::write(
                    conf.get_archive_path("T").join(archive.to_string()),
                    vec![1u8; 8192],
                )
                .unwrap();
            }
            let at = |key: u64, archive: Uuid, offset: u64, size: usize| ArchiveEntry {
                key,
                archive,
                offset,
                size,
            };
            let pieced = ChainEntry {
                base: at(5, a, 16, 1000),
                pieces: vec![at(5, b, 16, 1000), at(5, b, 1040, 500)],
                fragments: vec![],
                fields: None,
                rows: None,
            };
            let chained = ChainEntry {
                fragments: vec![at(5, a, 2000, 300)],
                ..pieced.clone()
            };
            // a piece past its archive's end, as a crash before its sync would leave it
            let torn = ChainEntry {
                pieces: vec![at(5, b, 16, 1000), at(5, b, 9000, 500)],
                fragments: vec![at(5, a, 2400, 300)],
                ..pieced.clone()
            };
            let mut log = Vec::new();
            for intent in [
                MapIntent::of_chain(&pieced),
                MapIntent::of_chain(&chained),
                MapIntent::of_chain(&torn),
            ] {
                log.extend_from_slice(&framed(&intent));
            }
            // replayed twice, as a log folded into a map whose deletion a crash stopped is
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            std::fs::write(&map.intent_path, [log.clone(), log].concat()).unwrap();
            map.close_all().await.expect("a close");
            let map = ArchiveMap::new("Shard-0", "T", &conf).await.expect("the map loads");
            // the torn chain is skipped, and the chain before it stands, pieces and all
            assert_eq!(map.chain_of(5).await.expect("a lookup"), Some(chained.clone()));
            // every archive a record lies in is known, b holding pieces alone
            assert!(map.all_archives.borrow().contains(&b));
            // the counters hold every record's bytes, a partition once, and one chain
            let usage = map.tablet_usage();
            assert_eq!(usage, map.tablet_usage_by_pass().await.expect("a pass"));
            assert_eq!(usage.bytes.iter().sum::<u64>(), 2800);
            assert_eq!(usage.partitions.iter().sum::<u64>(), 1);
            assert_eq!(usage.chained.iter().sum::<u64>(), 1);
            assert_eq!(map.archive_bytes(), map.archive_bytes_by_pass().await.expect("a pass"));
            assert_eq!(
                map.archive_bytes().get(&b).copied(),
                Some(record_footprint(1000) + record_footprint(500))
            );
            // gathered as a chain for both archives, never as a record of its own
            let gathered = map.gather(&HashSet::from([a, b])).await.expect("a gather");
            assert!(gathered[&a].records.is_empty());
            assert!(gathered[&b].records.is_empty());
            assert_eq!(gathered[&a].chains, vec![chained.clone()]);
            assert_eq!(gathered[&b].chains, vec![chained.clone()]);
            // a partition in pieces with no fragment is no chain in F61's count
            map.set_chain(pieced.clone(), Some(&chained));
            assert_eq!(map.chained_count(), 0);
            assert_eq!(map.tablet_usage(), map.tablet_usage_by_pass().await.expect("a pass"));
            // a commit and an open keep its pieces, read back from the index's pages
            let mut writer = map.compact_map().await.expect("a save");
            writer.close().await.expect("a close");
            map.close_all().await.expect("a close");
            let reopened = ArchiveMap::new("Shard-0", "T", &conf).await.expect("a map");
            assert_eq!(reopened.chain_of(5).await.expect("a lookup"), Some(pieced.clone()));
            assert!(reopened.all_archives.borrow().contains(&b));
            assert_eq!(
                reopened.archive_bytes(),
                reopened.archive_bytes_by_pass().await.expect("a pass")
            );
            // a whole record ends its pieces, and their bytes leave b
            reopened.set_partition(5, at(5, a, 3000, 2500), Some(&pieced));
            assert_eq!(reopened.chain_of(5).await.expect("a lookup").map(|chain| chain.pieces), Some(vec![]));
            assert_eq!(reopened.archive_bytes().get(&b), None);
            reopened.close_all().await.expect("a close");
        });
    }
}
