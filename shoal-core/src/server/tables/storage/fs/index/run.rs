//! A run of the paged archive map: an immutable file of index pages in key order
//!
//! A run is written once, by a flush of the delta or a merge of two runs, and never changed. What
//! a run keeps in memory is its directory - the first key of every page - its filter and its
//! archive table, which its footer names; its pages are read when a lookup needs them
//! ([F76](../../../../../../../docs/src/features/paged-archive-map.md)).
//!
//! A run is written in one of two formats, told apart by the magic its trailer ends with. Its
//! footer is either whole, the directory, the filter and the archives in one rkyv footer, as every
//! run was before O214 and as a cluster writes until wire 28 is activated; or paged, the directory
//! and the filter sections of their own, written and read a 64 KiB block a step, each block's
//! checksum in a small footer that names the archives
//! ([O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)).
//!
//! ```text
//! whole   [page 0][page 1]...[page n-1][footer, padded to a page, its last 32 bytes the trailer]
//! paged   [page 0][page 1]...[page n-1][keys][filter][footer, padded to a page, its last 32 bytes the trailer]
//! keys    each page's first key, u64 LE, padded to a page
//! filter  the filter's words, u64 LE, padded to a page
//! footer  whole: rkyv WholeFooter { first_keys, last_key, archives, filter, entries, removed }
//!         paged: rkyv PagedFooter { last_key, archives, probes, keys, filter, entries, removed },
//!         keys and filter each { offset, words, sums }, a gxhash of each 64 KiB block of the padded section
//! trailer [footer offset u64][footer length u64][footer checksum u64][b"SHOALRUN" whole, b"SHOALRN2" paged]
//! ```
//!
//! A commit builds its run from what its writer holds and reads nothing of it back, so a footer the
//! device stored wrongly is found at the run's next open, a table's start, rather than at its commit.

use futures::AsyncWriteExt;
use glommio::io::{DmaFile, DmaStreamWriter, DmaStreamWriterBuilder, OpenOptions};
use gxhash::GxHasher;
use rkyv::{Archive, Deserialize, Serialize};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::hash::Hasher;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use tracing::{event, instrument, Level};
use uuid::Uuid;

use crate::server::errors::ShoalError;
use crate::server::steps::{merge_step, STEP};
use crate::server::ServerError;
use crate::shared::placement::tablet_range;

use super::bloom::Bloom;
use super::cache::PageCache;
use super::page::{ArchiveTable, Change, Page, PageBuilder, PageView, PAGE_SIZE};

/// The magic the trailer of a run whose footer is whole ends with
const RUN_MAGIC: u64 = u64::from_le_bytes(*b"SHOALRUN");

/// The magic the trailer of a run whose directory and filter are sections of their own ends with
/// ([O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
const PAGED_MAGIC: u64 = u64::from_le_bytes(*b"SHOALRN2");

/// The length of a run's trailer
const TRAILER_LEN: usize = 32;

/// How many pages a scan or a merge reads at once, 64 KiB
const SCAN_PAGES: u32 = 16;

/// The buffer a run is written through
const WRITE_BUFFER: usize = 128 << 10;

/// The format a run's footer is written in
/// ([O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
///
/// Every build reads both; a build before wire 28 reads only `Whole`, so a cluster writes `Paged` only once 28 is
/// activated (`ArchiveMap::pages_footers`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunFooter {
    /// The directory, the filter and the archives in one rkyv footer, serialized and written in one poll, as every
    /// run was before O214
    Whole,
    /// The directory and the filter as sections of their own, written and read a 64 KiB block a step, and a small
    /// rkyv footer naming them and the archives
    Paged,
}

/// What a whole footer holds: everything about the run that is kept in memory
///
/// The bytes every run was written with before O214, field for field: never change its fields.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct WholeFooter {
    /// The first key of every page, in page order
    first_keys: Vec<u64>,
    /// The last key of the last page
    last_key: u64,
    /// The archives the run's entries name, by the run's own numbers
    archives: Vec<Uuid>,
    /// The filter of every key the run holds, removals included
    filter: Bloom,
    /// How many entries the run holds, removals included
    entries: u64,
    /// How many of them are removals
    removed: u64,
}

/// A section of a paged run: where its words lie and the checksum of each of its blocks (O214)
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
struct RunSection {
    /// Its offset in the file, a page's multiple
    offset: u64,
    /// How many words it holds, each a u64 little endian, before the padding that ends its last page
    words: u64,
    /// A gxhash of each `STEP` bytes of the padded section, its last block shorter
    sums: Vec<u64>,
}

/// What a paged run's footer holds: the run's small figures and archives, and where its directory and filter lie
/// (O214)
#[derive(Debug, Archive, Serialize, Deserialize)]
struct PagedFooter {
    /// The last key of the last page
    last_key: u64,
    /// The archives the run's entries name, by the run's own numbers
    archives: Vec<Uuid>,
    /// How many bits each key sets in its filter's block
    probes: u32,
    /// The first key of every page, in page order
    keys: RunSection,
    /// The filter of every key the run holds, removals included
    filter: RunSection,
    /// How many entries the run holds, removals included
    entries: u64,
    /// How many of them are removals
    removed: u64,
}

/// What a run keeps in memory, read from its footer or held by its writer
#[derive(Debug)]
struct RunParts {
    /// The first key of every page
    first_keys: Vec<u64>,
    /// The last key the run holds
    last_key: u64,
    /// The archives its entries name
    archives: Vec<Uuid>,
    /// The filter of every key it holds
    filter: Bloom,
    /// How many entries it holds, removals included
    entries: u64,
    /// How many of them are removals
    removed: u64,
}

impl From<WholeFooter> for RunParts {
    /// A whole footer's parts, moved out of it
    ///
    /// # Arguments
    ///
    /// * `footer` - The footer
    fn from(footer: WholeFooter) -> Self {
        // field for field
        RunParts {
            first_keys: footer.first_keys,
            last_key: footer.last_key,
            archives: footer.archives,
            filter: footer.filter,
            entries: footer.entries,
            removed: footer.removed,
        }
    }
}

/// The bytes a section of some words takes in a run's file, padded to whole pages, if it can be sized
///
/// # Arguments
///
/// * `words` - The words it holds
fn section_bytes(words: u64) -> Option<u64> {
    // eight bytes a word, padded to a page, none where either overflows
    words.checked_mul(8)?.checked_next_multiple_of(PAGE_SIZE as u64)
}

/// The path of a run's file
///
/// # Arguments
///
/// * `dir` - The directory a map's files are in
/// * `shard` - The shard the map is for
/// * `id` - The run's id
#[must_use]
pub fn run_path(dir: &Path, shard: &str, id: u64) -> PathBuf {
    dir.join(format!("{shard}.run-{id}"))
}

/// Every run file of a shard's map in a directory, with its id
///
/// # Arguments
///
/// * `dir` - The directory a map's files are in
/// * `shard` - The shard the map is for
#[must_use]
pub fn run_files(dir: &Path, shard: &str) -> Vec<(u64, PathBuf)> {
    // a run is named for its shard and its id, so another shard's run never matches
    let prefix = format!("{shard}.run-");
    let mut runs = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(id) = name
                .strip_prefix(&prefix)
                .and_then(|id| id.parse::<u64>().ok())
            {
                runs.push((id, entry.path()));
            }
        }
    }
    runs
}

/// A run, open for reads
#[derive(Debug)]
pub struct Run {
    /// The run's id, which names its file and its pages in the cache
    pub id: u64,
    /// The run's file
    pub path: PathBuf,
    /// The handle every read of its pages goes through
    file: DmaFile,
    /// The first key of every page
    first_keys: Vec<u64>,
    /// The last key the run holds
    last_key: u64,
    /// The archives its entries name
    archives: Vec<Uuid>,
    /// The filter of every key it holds
    filter: Bloom,
    /// How many entries it holds, removals included
    pub entries: u64,
    /// How many of them are removals
    pub removed: u64,
    /// How many reads of its pages its cursors have made of the device, which a test of what a walk
    /// costs its map counts
    /// ([item 392](../../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    pub(super) cursor_reads: Cell<u64>,
}

impl Run {
    /// Open a run, reading its footer: whole in one poll, or paged a block a step
    /// ([O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
    ///
    /// A run is read at a table's start; a commit builds the runs it writes from their writers. Its file is closed
    /// on any refusal or failure.
    ///
    /// # Arguments
    ///
    /// * `path` - The run's file
    /// * `id` - The run's id
    pub async fn open(path: PathBuf, id: u64) -> Result<Self, ServerError> {
        // the file, read only: a run never changes once it is written
        let file = OpenOptions::new().read(true).dma_open(&path).await?;
        // what it keeps in memory, read and checked, or the file closed and the refusal returned
        match Self::read_parts(&file, &path).await {
            Ok(parts) => Ok(Run::with_parts(id, path, file, parts)),
            Err(error) => {
                file.close().await?;
                Err(error)
            }
        }
    }

    /// A run open for reads, from what it keeps in memory
    ///
    /// # Arguments
    ///
    /// * `id` - The run's id
    /// * `path` - Its file
    /// * `file` - The handle its pages are read through
    /// * `parts` - Its directory, filter, archives and counts
    fn with_parts(id: u64, path: PathBuf, file: DmaFile, parts: RunParts) -> Self {
        // field for field, nothing read yet
        Run {
            id,
            path,
            file,
            first_keys: parts.first_keys,
            last_key: parts.last_key,
            archives: parts.archives,
            filter: parts.filter,
            entries: parts.entries,
            removed: parts.removed,
            cursor_reads: Cell::new(0),
        }
    }

    /// Read what a run keeps in memory from its file: its trailer, its footer and, for a paged run, its sections
    ///
    /// # Arguments
    ///
    /// * `file` - The run's file
    /// * `path` - Its path, which a refusal names
    async fn read_parts(file: &DmaFile, path: &Path) -> Result<RunParts, ServerError> {
        // a run is whole pages, its trailer in the last 32 bytes of the last
        let size = file.file_size().await?;
        let page = PAGE_SIZE as u64;
        if size < page || size % page != 0 {
            return Err(Self::corrupt(path, "it is not whole pages"));
        }
        let last = file.read_at_aligned(size - page, PAGE_SIZE).await?;
        let Some(trailer) = last.get(PAGE_SIZE - TRAILER_LEN..PAGE_SIZE) else {
            return Err(Self::corrupt(path, "its last page read short"));
        };
        let word = |at: usize| u64::from_le_bytes(trailer[at..at + 8].try_into().unwrap_or([0; 8]));
        let (offset, len, checksum, magic) = (word(0), word(8), word(16), word(24));
        // the footer within the file, summed without overflow: a trailer whose sum wrapped once read a
        // footer at an offset past the file, or one sized by the wrap, which no allocation holds
        // ([Resolved #433](../../../../../../../docs/src/appendix/resolved/run-trailer-overflow.md))
        let known = magic == RUN_MAGIC || magic == PAGED_MAGIC;
        if !known || offset.checked_add(len).is_none_or(|end| end > size) {
            return Err(Self::corrupt(path, "its trailer is not a run's"));
        }
        // the footer, checked against its checksum before it is read as one
        // truncation cannot happen: a footer is bounded far below usize by the file it is in
        #[allow(clippy::cast_possible_truncation)]
        let read = file.read_at(offset, len as usize).await?;
        let mut hasher = GxHasher::default();
        hasher.write(&read);
        if hasher.finish() != checksum {
            return Err(Self::corrupt(path, "its footer does not match its checksum"));
        }
        // copied to an aligned buffer, since rkyv reads it in place
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(read.len());
        aligned.extend_from_slice(&read);
        // a whole footer is everything at once, as every run before O214 was read
        if magic == RUN_MAGIC {
            let archived = rkyv::access::<ArchivedWholeFooter, rkyv::rancor::Error>(&aligned)?;
            let footer = rkyv::deserialize::<WholeFooter, rkyv::rancor::Error>(archived)?;
            return Ok(RunParts::from(footer));
        }
        // a paged one names its sections, read a block a step (O214)
        let archived = rkyv::access::<ArchivedPagedFooter, rkyv::rancor::Error>(&aligned)?;
        let footer = rkyv::deserialize::<PagedFooter, rkyv::rancor::Error>(archived)?;
        Self::read_paged(file, path, offset, footer).await
    }

    /// Read a paged run's directory and filter from their sections, each block checked against its sum and decoded,
    /// a step between blocks (O214)
    ///
    /// Each section has to begin where the one before it ends, the directory right after the pages it names, and the
    /// footer right after the filter, every sum taken without overflow, before anything is sized by its words: so a
    /// section lies within the file, and nothing is allocated past what the file holds.
    ///
    /// # Arguments
    ///
    /// * `file` - The run's file
    /// * `path` - Its path, which a refusal names
    /// * `footer_at` - Where its footer begins
    /// * `footer` - Its footer, checked against its checksum
    #[instrument(name = "Run::read_paged", skip_all, err(Debug))]
    async fn read_paged(file: &DmaFile, path: &Path, footer_at: u64, footer: PagedFooter) -> Result<RunParts, ServerError> {
        // the directory right after its pages, a first key a page, then the filter, then the footer
        let keys_at = footer.keys.words.checked_mul(PAGE_SIZE as u64);
        let keys_end = keys_at.and_then(|at| Self::section_end(&footer.keys, at));
        let filter_end = keys_end.and_then(|at| Self::section_end(&footer.filter, at));
        if footer.keys.words == 0 || filter_end != Some(footer_at) {
            return Err(Self::corrupt(path, "its sections are not where its footer says"));
        }
        // each section's words, read and checked a block at a time
        let first_keys = Self::read_section(file, path, &footer.keys).await?;
        let words = Self::read_section(file, path, &footer.filter).await?;
        let Some(filter) = Bloom::from_parts(words, footer.probes) else {
            return Err(Self::corrupt(path, "its filter is not whole blocks"));
        };
        Ok(RunParts {
            first_keys,
            last_key: footer.last_key,
            archives: footer.archives,
            filter,
            entries: footer.entries,
            removed: footer.removed,
        })
    }

    /// Where a paged run's section ends, if it begins where it should and its sums count its blocks (O214)
    ///
    /// # Arguments
    ///
    /// * `section` - The section, as its footer names it
    /// * `at` - Where it has to begin: where the one before it ends
    fn section_end(section: &RunSection, at: u64) -> Option<u64> {
        // its padded bytes, never past what a u64 counts
        let bytes = section_bytes(section.words)?;
        // where it should be, a sum for each block of it
        let blocks = bytes.div_ceil(STEP as u64);
        if section.offset != at || u64::try_from(section.sums.len()).ok()? != blocks {
            return None;
        }
        section.offset.checked_add(bytes)
    }

    /// Read a paged run's section a block at a time, each block checked against its sum and its words decoded, a
    /// step between blocks (O214)
    ///
    /// Its place was checked against the file first (`section_end`), so its words are no more than the file holds.
    ///
    /// # Arguments
    ///
    /// * `file` - The run's file
    /// * `path` - Its path, which a refusal names
    /// * `section` - The section
    async fn read_section(file: &DmaFile, path: &Path, section: &RunSection) -> Result<Vec<u64>, ServerError> {
        // its words and padded bytes, which the file's size bounds
        let (Ok(words), Some(Ok(padded))) = (
            usize::try_from(section.words),
            section_bytes(section.words).map(usize::try_from),
        ) else {
            return Err(Self::corrupt(path, "a section is larger than this host addresses"));
        };
        let mut decoded = Vec::with_capacity(words);
        for (block, sum) in section.sums.iter().enumerate() {
            // the block's place in the section, the last one shorter
            let at = block * STEP;
            let len = STEP.min(padded.saturating_sub(at));
            let read = file.read_at_aligned(section.offset + at as u64, len).await?;
            // a block read short, or whose bytes do not match its sum, is the map's corruption
            if read.len() != len {
                return Err(Self::corrupt(path, "a block of its sections read short"));
            }
            let mut hasher = GxHasher::default();
            hasher.write(&read);
            if hasher.finish() != *sum {
                return Err(Self::corrupt(path, "a block of its sections does not match its sum"));
            }
            // its words as far as the section's count, the rest its last page's padding
            let wanted = (words - decoded.len()).min(len / 8);
            decoded.extend(read[..wanted * 8].as_chunks::<8>().0.iter().map(|word| u64::from_le_bytes(*word)));
            // a step a block, so a large run's open holds its shard for a block at most
            merge_step().await;
        }
        Ok(decoded)
    }

    /// The error a run that cannot be read is reported as, logged with what was wrong
    ///
    /// # Arguments
    ///
    /// * `path` - The run's file
    /// * `why` - What was wrong with it
    fn corrupt(path: &Path, why: &str) -> ServerError {
        // the error carries no path, so the event names the file
        event!(Level::ERROR, msg = "an archive map run cannot be read", path = %path.display(), why);
        ServerError::Shoal(ShoalError::MapCorruption {
            found: 0,
            expected: 0,
        })
    }

    /// How many pages the run holds
    #[must_use]
    pub fn pages(&self) -> u32 {
        u32::try_from(self.first_keys.len()).unwrap_or(u32::MAX)
    }

    /// The archives the run's entries name, by its own numbers
    #[must_use]
    pub fn archives(&self) -> &[Uuid] {
        &self.archives
    }

    /// The page that would hold a key, if the run's keys span it
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn page_for(&self, key: u64) -> Option<u32> {
        // a key outside the run's span is on none of its pages
        if self.first_keys.first().is_none_or(|first| key < *first) || key > self.last_key {
            return None;
        }
        // the last page whose first key is at or below it
        let at = self.first_keys.partition_point(|first| *first <= key);
        u32::try_from(at.saturating_sub(1)).ok()
    }

    /// Whether the run may hold a key: false means it certainly does not
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn may_contain(&self, key: u64) -> bool {
        self.filter.may_contain(key)
    }

    /// Read one page and check it
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    pub async fn read_page(&self, page: u32) -> Result<Page, ServerError> {
        // one aligned read of the page
        let read = self
            .file
            .read_at_aligned(u64::from(page) * PAGE_SIZE as u64, PAGE_SIZE)
            .await?;
        // the page read, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        Page::new(&read).inspect_err(|_| self.report(page))
    }

    /// Say which page of which run failed its check
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    fn report(&self, page: u32) {
        event!(Level::ERROR, msg = "an archive map page failed its checksum", path = %self.path.display(), page);
    }

    /// The bytes the run holds in memory: its directory, its archive table and its filter
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.first_keys.capacity() * std::mem::size_of::<u64>()
            + self.archives.capacity() * std::mem::size_of::<Uuid>()
            + self.filter.bytes()
            + std::mem::size_of::<Self>()
    }

    /// Close the run's handle
    pub async fn close(self) -> Result<(), ServerError> {
        self.file.close().await?;
        // its file closed and the rest of it let go after, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        Ok(())
    }
}

/// Writes a run, a page at a time, from entries handed to it in key order
pub struct RunWriter {
    /// The id the run is written under
    id: u64,
    /// Its file
    path: PathBuf,
    /// The stream its pages go through
    writer: DmaStreamWriter,
    /// The page being filled
    page: PageBuilder,
    /// The first key of every page written
    first_keys: Vec<u64>,
    /// The last key pushed
    last_key: Option<u64>,
    /// The archives the entries name
    archives: ArchiveTable,
    /// The filter of every key pushed
    filter: Bloom,
    /// How many entries were pushed
    entries: u64,
    /// How many of them were removals
    removed: u64,
}

impl RunWriter {
    /// Start a run's file
    ///
    /// # Arguments
    ///
    /// * `path` - The file, which must not exist
    /// * `id` - The run's id
    /// * `keys` - The most keys the run will hold, which sizes its filter
    /// * `bits_per_key` - The filter's bits a key
    pub async fn create(
        path: PathBuf,
        id: u64,
        keys: usize,
        bits_per_key: u32,
    ) -> Result<Self, ServerError> {
        // a run is written once: a file already there is somebody else's
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .dma_open(&path)
            .await?;
        // the file created, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        let writer = DmaStreamWriterBuilder::new(file)
            .with_buffer_size(WRITE_BUFFER)
            .build();
        // its stream built, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // the filter, sized for every key it may be given, zeroed a step at a time: a merge's is megabytes (O214)
        let filter = Bloom::new_in_steps(keys, bits_per_key).await;
        // its filter made, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        Ok(RunWriter {
            id,
            path,
            writer,
            page: PageBuilder::default(),
            first_keys: Vec::new(),
            last_key: None,
            archives: ArchiveTable::default(),
            filter,
            entries: 0,
            removed: 0,
        })
    }

    /// Add an entry, whose key is above every key pushed before it
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    /// * `change` - What the index holds for it
    pub async fn push(&mut self, key: u64, change: Change) -> Result<(), ServerError> {
        // a chain no page can hold is refused rather than written torn
        if !PageBuilder::fits_alone(&change) {
            return Err(ServerError::GlommioGeneric(format!(
                "partition {key:016x} has a chain longer than an archive map page holds: at most 253 cells after its base, a cell a fragment and a piece, or packed pieces' runs a head and four sizes a cell; lower fragment_max_chain"
            )));
        }
        // a full page is written before this entry starts the next
        if !self.page.fits(&change) {
            self.write_page().await?;
        }
        // counted, filtered and added
        self.entries += 1;
        if change == Change::Removed {
            self.removed += 1;
        }
        self.filter.insert(key);
        self.last_key = Some(key);
        self.page.push(key, change);
        Ok(())
    }

    /// Write the page being filled
    async fn write_page(&mut self) -> Result<(), ServerError> {
        // nothing pushed is nothing to write
        let Some(first) = self.page.first_key() else {
            return Ok(());
        };
        self.first_keys.push(first);
        let bytes = self.page.encode(&mut self.archives);
        self.writer.write_all(&bytes).await?;
        // the page written, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        Ok(())
    }

    /// Write the last page and the footer, make the file durable, and open the run for reads, built from what this
    /// writer holds
    ///
    /// A run nothing was pushed to is no run: its file is removed and nothing is returned. Since
    /// [O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)
    /// the run is built from this writer's own directory, filter and archives and nothing of it is read back, and a
    /// paged footer's sections are written a block a step. A measurement that holds the map's commit to its form
    /// before O214 (`faults::hold_map_commit_steps`) has every run written whole as it was and read back.
    ///
    /// # Arguments
    ///
    /// * `format` - The format its footer is written in
    #[instrument(name = "RunWriter::finish", skip_all, err(Debug))]
    pub async fn finish(mut self, format: RunFooter) -> Result<Option<Run>, ServerError> {
        // an empty run is not kept
        let Some(last_key) = self.last_key else {
            self.writer.close().await?;
            glommio::io::remove(&self.path).await?;
            return Ok(None);
        };
        self.write_page().await?;
        // its last page written, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // held, written whole as before O214 and read back as any open reads it, so one binary measures both
        if crate::server::faults::map_commit_steps_held() {
            self.write_whole_as_before(last_key).await?;
            self.writer.sync().await?;
            self.writer.close().await?;
            return Ok(Some(Run::open(self.path, self.id).await?));
        }
        // the footer in the format asked for, and what the run keeps in memory moved back out of it
        let parts = match format {
            RunFooter::Whole => self.write_whole(last_key).await?,
            RunFooter::Paged => self.write_paged(last_key).await?,
        };
        // its footer written, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // durable before any manifest names it
        self.writer.sync().await?;
        // it synced, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        self.writer.close().await?;
        // its writer closed, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // opened for reads, what it keeps in memory the parts this writer built, read back never (O214)
        let file = OpenOptions::new().read(true).dma_open(&self.path).await?;
        // it opened for reads, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        let run = Run::with_parts(self.id, self.path, file, parts);
        // its run built, the rest of this writer let go after, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        Ok(Some(run))
    }

    /// The whole footer of what was pushed, its parts taken from this writer
    ///
    /// # Arguments
    ///
    /// * `last_key` - The last key pushed
    fn whole_footer(&mut self, last_key: u64) -> WholeFooter {
        // moved, never copied: the run built after it takes them back
        WholeFooter {
            first_keys: std::mem::take(&mut self.first_keys),
            last_key,
            archives: std::mem::take(&mut self.archives.ids),
            filter: std::mem::take(&mut self.filter),
            entries: self.entries,
            removed: self.removed,
        }
    }

    /// Write a whole footer as every run was written before O214: serialized by `rkyv::to_bytes`, copied into a
    /// zeroed tail, and written, in one poll
    ///
    /// # Arguments
    ///
    /// * `last_key` - The last key pushed
    async fn write_whole_as_before(&mut self, last_key: u64) -> Result<(), ServerError> {
        // the footer after the last page, padded so the trailer ends the last page of the file
        let offset = self.first_keys.len() as u64 * PAGE_SIZE as u64;
        let footer = self.whole_footer(last_key);
        let archived = rkyv::to_bytes::<rkyv::rancor::Error>(&footer)?;
        let mut hasher = GxHasher::default();
        hasher.write(&archived);
        let region = (archived.len() + TRAILER_LEN).div_ceil(PAGE_SIZE) * PAGE_SIZE;
        let mut tail = vec![0u8; region];
        tail[..archived.len()].copy_from_slice(&archived);
        let trailer = &mut tail[region - TRAILER_LEN..];
        trailer[0..8].copy_from_slice(&offset.to_le_bytes());
        trailer[8..16].copy_from_slice(&(archived.len() as u64).to_le_bytes());
        trailer[16..24].copy_from_slice(&hasher.finish().to_le_bytes());
        trailer[24..32].copy_from_slice(&RUN_MAGIC.to_le_bytes());
        self.writer.write_all(&tail).await?;
        Ok(())
    }

    /// Write a whole footer, the bytes every run before O214 was written with, serialized into a buffer reserved at
    /// its size and padded in place, with no second copy; returns what the run keeps in memory
    ///
    /// Still one poll: a footer a build before wire 28 reads is one rkyv archive (O214).
    ///
    /// # Arguments
    ///
    /// * `last_key` - The last key pushed
    async fn write_whole(&mut self, last_key: u64) -> Result<RunParts, ServerError> {
        // the footer after the last page, padded so the trailer ends the last page of the file
        let offset = self.first_keys.len() as u64 * PAGE_SIZE as u64;
        let footer = self.whole_footer(last_key);
        // its size nearly, what each part is laid out as with room for their headers and its root, and its tail
        let estimate = (footer.first_keys.len() + footer.filter.words().len()) * 8
            + footer.archives.len() * std::mem::size_of::<Uuid>()
            + 256;
        let room = (estimate + TRAILER_LEN).next_multiple_of(PAGE_SIZE);
        let buffer = rkyv::util::AlignedVec::<16>::with_capacity(room);
        let mut tail = rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(&footer, buffer)?;
        // hashed as serialized, then padded and given its trailer in place
        let len = tail.len();
        let mut hasher = GxHasher::default();
        hasher.write(&tail);
        let checksum = hasher.finish();
        close_tail(&mut tail, offset, len, checksum, RUN_MAGIC);
        self.writer.write_all(&tail).await?;
        Ok(RunParts::from(footer))
    }

    /// Write a paged footer: the directory and the filter as sections of their own, a 64 KiB block a step, then a
    /// small footer naming them and the archives; returns what the run keeps in memory (O214)
    ///
    /// # Arguments
    ///
    /// * `last_key` - The last key pushed
    async fn write_paged(&mut self, last_key: u64) -> Result<RunParts, ServerError> {
        // the directory right after the pages, then the filter, through one buffer of a block
        let keys_at = self.first_keys.len() as u64 * PAGE_SIZE as u64;
        let mut block = Vec::with_capacity(STEP);
        let keys = write_section(&mut self.writer, &self.first_keys, keys_at, &mut block).await?;
        let filter_at = keys_at + section_bytes(keys.words).unwrap_or(0);
        let filter = write_section(&mut self.writer, self.filter.words(), filter_at, &mut block).await?;
        let footer_at = filter_at + section_bytes(filter.words).unwrap_or(0);
        // the small footer, the archives moved into it and back out after
        let footer = PagedFooter {
            last_key,
            archives: std::mem::take(&mut self.archives.ids),
            probes: self.filter.probes(),
            keys,
            filter,
            entries: self.entries,
            removed: self.removed,
        };
        let mut tail = rkyv::to_bytes::<rkyv::rancor::Error>(&footer)?;
        let len = tail.len();
        let mut hasher = GxHasher::default();
        hasher.write(&tail);
        let checksum = hasher.finish();
        close_tail(&mut tail, footer_at, len, checksum, PAGED_MAGIC);
        self.writer.write_all(&tail).await?;
        // what the run keeps in memory, this writer's own
        Ok(RunParts {
            first_keys: std::mem::take(&mut self.first_keys),
            last_key,
            archives: footer.archives,
            filter: std::mem::take(&mut self.filter),
            entries: self.entries,
            removed: self.removed,
        })
    }
}

/// Pad a serialized footer with zeros to whole pages in place, its trailer in the last 32 bytes
///
/// # Arguments
///
/// * `tail` - The footer, serialized
/// * `offset` - Where it begins in the file
/// * `len` - Its serialized length
/// * `checksum` - The hash of its serialized bytes
/// * `magic` - Its format's magic
fn close_tail(tail: &mut rkyv::util::AlignedVec<16>, offset: u64, len: usize, checksum: u64, magic: u64) {
    // whole pages, the trailer ending the last
    let region = (len + TRAILER_LEN).next_multiple_of(PAGE_SIZE);
    tail.resize(region, 0);
    let trailer = &mut tail[region - TRAILER_LEN..];
    trailer[0..8].copy_from_slice(&offset.to_le_bytes());
    trailer[8..16].copy_from_slice(&(len as u64).to_le_bytes());
    trailer[16..24].copy_from_slice(&checksum.to_le_bytes());
    trailer[24..32].copy_from_slice(&magic.to_le_bytes());
}

/// Write a paged run's section a block at a time, each block's words encoded into one reused buffer, hashed and
/// written, a step between blocks
/// ([O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
///
/// Returns the section as the footer names it.
///
/// # Arguments
///
/// * `writer` - The run's stream
/// * `words` - The section's words
/// * `offset` - Where it begins in the file, a page's multiple
/// * `block` - The buffer each block is encoded into
async fn write_section(
    writer: &mut DmaStreamWriter,
    words: &[u64],
    offset: u64,
    block: &mut Vec<u8>,
) -> Result<RunSection, ServerError> {
    // the section padded to whole pages, in blocks of a step's bytes, the last shorter
    let padded = (words.len() * 8).next_multiple_of(PAGE_SIZE);
    let mut sums = Vec::with_capacity(padded.div_ceil(STEP));
    let mut at = 0;
    while at < padded {
        let len = STEP.min(padded - at);
        // the block's words little endian, and its last page's padding zeroed after them
        block.clear();
        let first = (at / 8).min(words.len());
        let last = ((at + len) / 8).min(words.len());
        for word in &words[first..last] {
            block.extend_from_slice(&word.to_le_bytes());
        }
        block.resize(len, 0);
        // hashed and written
        let mut hasher = GxHasher::default();
        hasher.write(block);
        sums.push(hasher.finish());
        writer.write_all(block).await?;
        at += len;
        // a step a block, so a large run's footer holds its shard for a block at most
        merge_step().await;
    }
    Ok(RunSection {
        offset,
        words: words.len() as u64,
        sums,
    })
}

/// What a read of a run's pages from the device waits for and holds before it is made, and lets go
/// of once its bytes are in
/// ([item 392](../../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
///
/// A scan page's reads of its map take their bytes from its device's pace and its place among the
/// device's scan reads, and their buffer from the scan budget, as its reads of records do; a driver's
/// page, a merge and a scan of the whole map wait for nothing ([`Unpaced`]).
#[allow(async_fn_in_trait)]
pub trait RunReads {
    /// Wait until `bytes` of a run's pages may be read from the device, holding what the read holds
    /// until [`RunReads::done`]
    ///
    /// # Arguments
    ///
    /// * `bytes` - What the read reads
    ///
    /// # Errors
    ///
    /// Fails once its reader is given up or its budget has no room for it, and nothing is read.
    async fn admit(&mut self, bytes: u64) -> Result<(), ServerError>;

    /// The read admitted last has its bytes in, or failed: what it held is let go
    ///
    /// # Arguments
    ///
    /// * `bytes` - What it read
    fn done(&mut self, bytes: u64);
}

/// The reads of a reader nothing paces: a driver's page, a merge, a scan of the whole map
#[derive(Debug, Default)]
pub struct Unpaced;

impl RunReads for Unpaced {
    /// Nothing to wait for
    ///
    /// # Arguments
    ///
    /// * `_bytes` - What the read reads
    async fn admit(&mut self, _bytes: u64) -> Result<(), ServerError> {
        Ok(())
    }

    /// Nothing to let go of
    ///
    /// # Arguments
    ///
    /// * `_bytes` - What it read
    fn done(&mut self, _bytes: u64) {}
}

/// What a walk's cursors read of their runs, which its page's figures count (item 392)
#[derive(Debug, Default)]
pub struct CursorReads {
    /// Reads of the runs' pages made of the device
    pub reads: Cell<u64>,
    /// Their bytes
    pub bytes: Cell<u64>,
    /// Pages taken from the scans' cache, with no read
    pub cached: Cell<u64>,
}

/// A walk page's read ahead: the scans' cache of its map's pages, the last key whose every page its
/// walk may read ahead to, the tablets past it whose pages alone it may read on through, and what its
/// cursors read, which every walk page counts whether it reads ahead or not (item 392, O181)
///
/// A walk asks for a tablet a page at a time, each page's view its own scan of the map, so each
/// page read its range's index pages and the next read its boundary page again. A walk's cursor
/// reads up to [`SCAN_PAGES`] at once, ahead of its range up to `to`, and on through the pages of
/// `then`'s tablets past it, and keeps the pages it did not need yet, and its range's last, in a
/// cache of the scans' own, which its walk's next pages take them from. A run's pages never change,
/// so a cached page is never stale.
///
/// A driver's walk goes on through its tablets in key order, so its `to` is the map's end. A scan's
/// is its own range's last key and `then` its page's tablets: a read never runs on past a page the
/// scan's own request does not read, though it may run through a few between two of its tablets
/// within one read, a read being dearer to a device than the pages it spans
/// ([O181](../../../../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss)).
#[derive(Debug)]
pub struct ReadAhead {
    /// The map's cache of the pages its walks read ahead, apart from the point lookups' cache; none
    /// where it has no room for a page, and then nothing is read ahead
    cache: Option<Rc<RefCell<PageCache>>>,
    /// The last key whose every page the walk may read ahead to
    to: u64,
    /// The tablets the walk's page reads, ascending, whose pages past `to` alone it may read on
    /// through; none for a walk of no other tablet (O181)
    then: Option<Arc<[u16]>>,
    /// What the scan's cursors read and took from the cache
    pub counts: CursorReads,
}

impl ReadAhead {
    /// A walk page's read ahead
    ///
    /// # Arguments
    ///
    /// * `cache` - The map's cache of the pages its walks read ahead, none for no read ahead
    /// * `to` - The last key whose every page the walk may read ahead to
    /// * `then` - The tablets the walk's page reads, ascending, whose pages past `to` alone it may read
    ///   on through, none for a walk of no other tablet
    #[must_use]
    pub fn new(cache: Option<Rc<RefCell<PageCache>>>, to: u64, then: Option<Arc<[u16]>>) -> Self {
        ReadAhead {
            cache,
            to,
            then,
            counts: CursorReads::default(),
        }
    }

    /// One past the last page of a run a read from `from` may read: every page up to the one holding
    /// `to`, and on through the pages of `then`'s tablets past it while each begins within the read's
    /// [`SCAN_PAGES`], never past the last of them it reaches (item 392, O181)
    ///
    /// # Arguments
    ///
    /// * `run` - The run read
    /// * `from` - The first page the read reads
    /// * `end` - One past the last page of the range being read, which a read always reaches
    fn last_page(&self, run: &Run, from: u32, end: u32) -> u32 {
        // a bound past the run's last key reads ahead to its last page, one before its first reads none
        // ahead
        let past = if self.to > run.last_key {
            run.pages()
        } else {
            run.page_for(self.to).map_or(end, |page| page + 1)
        };
        let mut last = past.clamp(end, run.pages());
        // past it, only the pages of the tablets the page reads after it (O181)
        let Some(then) = &self.then else {
            return last;
        };
        // no further than one read reaches, nor than the run's end
        let window = from.saturating_add(SCAN_PAGES).min(run.pages());
        // its tablets past the last key read already, in ascending order
        let after = then.partition_point(|tablet| tablet_range(*tablet).1 <= self.to);
        for tablet in &then[after..] {
            // a read that reaches its end already runs no further for any tablet after
            if last >= window {
                break;
            }
            let (low, high) = tablet_range(*tablet);
            // a tablet past the run's last key has no page in it, nor has any after it
            if low > run.last_key {
                break;
            }
            // one whose first page is past the read is read by a read of its own, as is any after it
            let first = run.page_for(low).unwrap_or(0);
            if first >= window {
                break;
            }
            // read through to its last page, the run's last where it runs past the run, or to the
            // read's end
            let end = if high > run.last_key {
                run.pages()
            } else {
                run.page_for(high).map_or(first + 1, |page| page + 1)
            };
            last = last.max(end.min(window));
        }
        last
    }
}

/// Reads a run's entries in key order, within some key ranges
///
/// A scan or a merge reads a run this way, a few pages at a time and never through the point
/// lookups' cache, so a pass over a whole run does not evict what point lookups have cached. A walk
/// page's cursor reads ahead of its range into a cache of the scans' own (item 392).
pub struct RunCursor {
    /// The run
    run: Rc<Run>,
    /// The ranges to read, each inclusive, in key order, shared by every cursor of one scan so a
    /// cursor makes no allocation of its own
    /// ([item 353](../../../../../../../docs/src/appendix/resolved/capture-allocations.md))
    ranges: Rc<[(u64, u64)]>,
    /// The next of them to read
    next_range: usize,
    /// The range being read
    current: Option<(u64, u64)>,
    /// The next page to read of the current range
    next_page: u32,
    /// One past the last page of the current range
    end_page: u32,
    /// Entries read and not yet handed out
    buffer: VecDeque<(u64, Change)>,
    /// A walk page's read ahead, shared by its scan's cursors; none for any other reader (item 392)
    ahead: Option<Rc<ReadAhead>>,
}

impl RunCursor {
    /// A cursor over some ranges of a run
    ///
    /// # Arguments
    ///
    /// * `run` - The run
    /// * `ranges` - The key ranges, each inclusive, in key order and disjoint, shared with the
    ///   scan's other cursors
    #[must_use]
    pub fn new(run: Rc<Run>, ranges: Rc<[(u64, u64)]>) -> Self {
        RunCursor {
            run,
            ranges,
            next_range: 0,
            current: None,
            next_page: 0,
            end_page: 0,
            buffer: VecDeque::new(),
            ahead: None,
        }
    }

    /// The same cursor, a walk page's, reading ahead through its scan's read ahead (item 392)
    ///
    /// # Arguments
    ///
    /// * `ahead` - The walk page's read ahead, shared by its scan's cursors
    #[must_use]
    pub fn reading_ahead(self, ahead: Rc<ReadAhead>) -> Self {
        RunCursor {
            ahead: Some(ahead),
            ..self
        }
    }

    /// Move to the next range that has pages, or report there is none
    fn next_range(&mut self) -> bool {
        while let Some(&(low, high)) = self.ranges.get(self.next_range) {
            // taken, whether or not the run holds any of it
            self.next_range += 1;
            // a range wholly outside the run's span reads nothing
            let Some(first) = self.run.first_keys.first() else {
                return false;
            };
            if high < *first || low > self.run.last_key {
                continue;
            }
            // a single key the run's filter rules out reads nothing, as a lookup of it reads nothing: a
            // walk of named keys' view asks every run for each of its keys
            // ([O197](../../../../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
            if low == high && !self.run.may_contain(low) {
                continue;
            }
            // from the page holding its low end, or the first page, to the one holding its high
            let start = self.run.page_for(low).unwrap_or(0);
            let end = self.run.page_for(high).unwrap_or(self.run.pages() - 1) + 1;
            self.current = Some((low, high));
            self.next_page = start;
            self.end_page = end;
            return true;
        }
        false
    }

    /// Keep a page's entries inside the current range
    ///
    /// # Arguments
    ///
    /// * `view` - The page
    /// * `low` - The range's first key
    /// * `high` - Its last key
    fn keep(&mut self, view: &PageView<'_>, low: u64, high: u64) {
        // from the first entry at or past its low end, until one past its high
        let start = view.lower_bound(low);
        for index in start..view.len() {
            let key = view.key(index);
            if key > high {
                break;
            }
            self.buffer
                .push_back((key, view.change(index, &self.run.archives)));
        }
    }

    /// Take the current range's next page from the scans' cache, where a walk's cursor read it ahead
    /// earlier, keeping its entries inside the range as a read of it would: whether there was one
    /// ([item 392](../../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    fn take_cached(&mut self) -> bool {
        let (low, high) = self.current.unwrap_or((0, u64::MAX));
        // only a walk's cursor reads ahead into the scans' cache
        let cached = self
            .ahead
            .as_ref()
            .and_then(|ahead| ahead.cache.as_ref())
            .and_then(|cache| cache.borrow_mut().get(self.run.id, self.next_page));
        let Some(page) = cached else {
            return false;
        };
        // counted for the walk's page, its entries kept, and the page after it next
        if let Some(ahead) = &self.ahead {
            ahead.counts.cached.set(ahead.counts.cached.get() + 1);
        }
        self.keep(&page.view(), low, high);
        self.next_page += 1;
        true
    }

    /// Whether the cursor's next entry is at hand with no read of the device: an entry read already,
    /// or none left to read, its ranges moved on and the pages the scans' cache holds taken as a read
    /// of them would take them
    /// ([O189](../../../../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    pub fn ready(&mut self) -> bool {
        loop {
            // an entry already read is at hand
            if !self.buffer.is_empty() {
                return true;
            }
            // a range read to its end moves on to the next, and none left is the cursor's end
            if self.current.is_none() || self.next_page >= self.end_page {
                if !self.next_range() {
                    return true;
                }
                continue;
            }
            // a page the scans' cache holds is taken, and one it does not is a read of the device
            if !self.take_cached() {
                return false;
            }
        }
    }

    /// The next entry of a cursor [`RunCursor::ready`] said has it at hand, or none once every range is
    /// read (O189)
    pub fn next_ready(&mut self) -> Option<(u64, Change)> {
        // what `ready` read, or nothing left
        self.buffer.pop_front()
    }

    /// The next entry in key order, or none once every range is read, each read of the device
    /// admitted by its reader first (item 392)
    ///
    /// # Arguments
    ///
    /// * `reads` - What each read of the device waits for and holds
    pub async fn next_with<R: RunReads>(&mut self, reads: &mut R) -> Result<Option<(u64, Change)>, ServerError> {
        loop {
            // an entry already read is handed out first
            if let Some(entry) = self.buffer.pop_front() {
                return Ok(Some(entry));
            }
            // a range read to its end moves on to the next
            if self.current.is_none() || self.next_page >= self.end_page {
                if !self.next_range() {
                    return Ok(None);
                }
                continue;
            }
            // a page a walk's cursor read ahead earlier is taken from the scans' cache, with no read
            // of the device (item 392)
            if self.take_cached() {
                continue;
            }
            let (low, high) = self.current.unwrap_or((0, u64::MAX));
            // a few pages at once, in one read: the range's pages left, or for a walk's cursor every
            // page up to the last its walk may read ahead to and on through its page's tablets, at
            // most `SCAN_PAGES` either way (item 392, O181)
            let last = match self.ahead.as_ref().filter(|ahead| ahead.cache.is_some()) {
                Some(ahead) => ahead.last_page(&self.run, self.next_page, self.end_page),
                None => self.end_page,
            };
            let count = (last - self.next_page).min(SCAN_PAGES);
            let bytes = count as usize * PAGE_SIZE;
            // the read waits for what its reader paces it by, and holds its place and its room
            // only while it is in flight (item 392)
            reads.admit(bytes as u64).await?;
            let read = self
                .run
                .file
                .read_at_aligned(u64::from(self.next_page) * PAGE_SIZE as u64, bytes)
                .await;
            reads.done(bytes as u64);
            let read = read?;
            // counted for the run, and for a walk's page (item 392)
            self.run.cursor_reads.set(self.run.cursor_reads.get() + 1);
            if let Some(ahead) = &self.ahead {
                ahead.counts.reads.set(ahead.counts.reads.get() + 1);
                ahead.counts.bytes.set(ahead.counts.bytes.get() + bytes as u64);
            }
            for at in 0..count {
                let number = self.next_page + at;
                // every page checked
                let page = read
                    .get(at as usize * PAGE_SIZE..(at as usize + 1) * PAGE_SIZE)
                    .unwrap_or(&[]);
                let view = PageView::parse(page).inspect_err(|_| self.run.report(number))?;
                // a page of the range has its entries inside it kept
                if number < self.end_page {
                    self.keep(&view, low, high);
                }
                // and a walk's cursor keeps for its walk's next pages the range's last page, where
                // the next begins, and every page past it it read ahead (item 392)
                if let Some(cache) = self.ahead.as_ref().and_then(|ahead| ahead.cache.as_ref()) {
                    if number + 1 >= self.end_page {
                        cache.borrow_mut().insert(self.run.id, number, Rc::new(Page::new(page)?));
                    }
                }
            }
            // the pages read past the range are its walk's, kept in the cache
            self.next_page = (self.next_page + count).min(self.end_page);
        }
    }
}

#[cfg(test)]
mod tests {
    use glommio::LocalExecutor;
    use std::path::{Path, PathBuf};
    use tempfile::TempDir;
    use uuid::Uuid;

    use super::super::page::{Change, PAGE_SIZE};
    use super::{
        close_tail, run_path, PagedFooter, Run, RunFooter, RunWriter, WholeFooter, PAGED_MAGIC, RUN_MAGIC, STEP,
        TRAILER_LEN,
    };
    use crate::server::errors::ShoalError;
    use crate::server::tables::storage::fs::map::{ArchiveEntry, ChainEntry};
    use crate::server::ServerError;

    /// Create a temp dir on a filesystem that supports direct IO, never `/tmp`'s tmpfs
    fn test_dir() -> TempDir {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/shoal-test-tmp");
        std::fs::create_dir_all(&base).expect("Failed to create test tmp dir");
        TempDir::new_in(&base).expect("Failed to create temp dir")
    }

    /// A chain of a base and some fragments over it, their archives taken in turn from a few
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `fragments` - How many fragments lie over its base
    /// * `archives` - The archives its records are in
    fn chain(key: u64, fragments: usize, archives: &[Uuid]) -> ChainEntry {
        // each record at an offset of its own, in the next archive
        let entry = |at: usize| ArchiveEntry {
            key,
            archive: archives[at % archives.len()],
            offset: at as u64 * 128,
            size: 100,
        };
        let mut chain = ChainEntry::single(entry(0));
        chain.fragments = (1..=fragments).map(entry).collect();
        chain
    }

    /// Write a run of some entries, every fiftieth a removal, its filter sized for some keys
    ///
    /// # Arguments
    ///
    /// * `dir` - The directory it is written in
    /// * `id` - Its id
    /// * `entries` - How many entries it holds
    /// * `fragments` - How many fragments each chain has, 250 for a page each
    /// * `filter_keys` - The keys its filter is sized for, which sizes its section
    /// * `footer` - Its footer's format
    async fn written(dir: &Path, id: u64, entries: u64, fragments: usize, filter_keys: usize, footer: RunFooter) -> Run {
        // a few archives, and keys in ascending order
        let archives: Vec<Uuid> = (0..4).map(|_| Uuid::new_v4()).collect();
        let mut writer = RunWriter::create(run_path(dir, "Shard-0", id), id, filter_keys, 10)
            .await
            .expect("a writer");
        for at in 0..entries {
            let key = at * 7 + 1;
            let change = if at % 50 == 49 {
                Change::Removed
            } else {
                Change::Set(chain(key, fragments, &archives))
            };
            writer.push(key, change).await.expect("a push");
        }
        writer.finish(footer).await.expect("a finish").expect("a run")
    }

    /// Hold a run opened from its file to the one its writer built, field for field
    ///
    /// # Arguments
    ///
    /// * `opened` - The run as an open read it
    /// * `built` - The run its writer built
    fn assert_same(opened: &Run, built: &Run) {
        // everything it keeps in memory
        assert_eq!(opened.id, built.id);
        assert_eq!(opened.first_keys, built.first_keys, "the directories differ");
        assert_eq!(opened.last_key, built.last_key);
        assert_eq!(opened.archives, built.archives);
        assert_eq!(opened.filter, built.filter, "the filters differ");
        assert_eq!(opened.entries, built.entries);
        assert_eq!(opened.removed, built.removed);
    }

    /// The trailer of a run's file: its footer's offset, length and checksum, and its magic
    ///
    /// # Arguments
    ///
    /// * `bytes` - The file
    fn trailer(bytes: &[u8]) -> (u64, u64, u64, u64) {
        // the last 32 bytes, four words
        let trailer = &bytes[bytes.len() - TRAILER_LEN..];
        let word = |at: usize| u64::from_le_bytes(trailer[at..at + 8].try_into().expect("a word"));
        (word(0), word(8), word(16), word(24))
    }

    /// Hold an open to a refusal as the map's corruption
    ///
    /// # Arguments
    ///
    /// * `opened` - What the open returned
    /// * `what` - What was wrong with the run
    fn refused(opened: Result<Run, ServerError>, what: &str) {
        // corruption, never a panic nor a run
        match opened {
            Err(ServerError::Shoal(ShoalError::MapCorruption { .. })) => (),
            other => panic!("{what} opened as {other:?}"),
        }
    }

    /// A paged run whose directory and filter are each several blocks opens to the run its writer built, field for
    /// field, though the commit that wrote it read nothing back
    /// ([O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
    #[test]
    fn a_paged_run_opens_to_the_run_its_writer_built() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            // a page an entry, past a block of first keys, and a filter of four blocks
            let built = written(temp_dir.path(), 1, 8_600, 250, 200_000, RunFooter::Paged).await;
            assert!(built.first_keys.len() > STEP / 8, "{} pages is one block of keys", built.first_keys.len());
            assert!(built.filter.words().len() * 8 > 2 * STEP, "the filter is under three blocks");
            // its file ends in the paged magic
            let bytes = std::fs::read(&built.path).expect("the run");
            assert_eq!(trailer(&bytes).3, PAGED_MAGIC);
            // opened, it is what its writer built
            let opened = Run::open(built.path.clone(), 1).await.expect("an open");
            assert_same(&opened, &built);
            // and every page reads as the writer laid it
            for page in [0, opened.pages() / 2, opened.pages() - 1] {
                opened.read_page(page).await.expect("a page");
            }
            opened.close().await.expect("a close");
            built.close().await.expect("a close");
        });
    }

    /// A whole run is the bytes every run was before O214: its footer is `rkyv::to_bytes` of the footer, padded with
    /// zeros, its trailer naming it, and it opens to the run its writer built (O214)
    #[test]
    fn a_whole_run_is_the_bytes_it_always_was() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let built = written(temp_dir.path(), 1, 3_000, 2, 3_000, RunFooter::Whole).await;
            let bytes = std::fs::read(&built.path).expect("the run");
            let (offset, len, checksum, magic) = trailer(&bytes);
            assert_eq!(magic, RUN_MAGIC);
            assert_eq!(offset, u64::from(built.pages()) * PAGE_SIZE as u64);
            // the footer as rkyv serializes what the run keeps
            let footer = WholeFooter {
                first_keys: built.first_keys.clone(),
                last_key: built.last_key,
                archives: built.archives.clone(),
                filter: built.filter.clone(),
                entries: built.entries,
                removed: built.removed,
            };
            let expected = rkyv::to_bytes::<rkyv::rancor::Error>(&footer).expect("a footer");
            let start = usize::try_from(offset).expect("an offset");
            let end = start + usize::try_from(len).expect("a length");
            assert_eq!(&bytes[start..end], &expected[..], "the footer's bytes moved");
            // its checksum, then zeros to the trailer, which ends the file's last page
            let mut hasher = gxhash::GxHasher::default();
            std::hash::Hasher::write(&mut hasher, &expected);
            assert_eq!(checksum, std::hash::Hasher::finish(&hasher));
            assert!(bytes[end..bytes.len() - TRAILER_LEN].iter().all(|byte| *byte == 0));
            assert_eq!(bytes.len(), (end + TRAILER_LEN).next_multiple_of(PAGE_SIZE));
            // and it opens to what its writer built
            let opened = Run::open(built.path.clone(), 1).await.expect("an open");
            assert_same(&opened, &built);
            opened.close().await.expect("a close");
            built.close().await.expect("a close");
        });
    }

    /// A paged run with a byte flipped in either section, or in its footer, is refused as the map's corruption at
    /// its open (O214)
    #[test]
    fn a_paged_runs_flipped_block_is_refused() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let built = written(temp_dir.path(), 1, 3_000, 2, 100_000, RunFooter::Paged).await;
            let path = built.path.clone();
            let keys_at = usize::try_from(built.pages()).expect("pages") * PAGE_SIZE;
            let filter_at = keys_at + (built.first_keys.len() * 8).next_multiple_of(PAGE_SIZE);
            built.close().await.expect("a close");
            let whole = std::fs::read(&path).expect("the run");
            let footer_at = usize::try_from(trailer(&whole).0).expect("an offset");
            // a byte of the directory, of the filter's second block, and of the footer, each flipped alone
            for (at, what) in [
                (keys_at + 3, "a flipped first key"),
                (filter_at + STEP + 5, "a flipped word of the filter's second block"),
                (footer_at + 1, "a flipped byte of the footer"),
            ] {
                let mut bytes = whole.clone();
                bytes[at] ^= 0x10;
                std::fs::write(&path, &bytes).expect("the run");
                refused(Run::open(path.clone(), 1).await, what);
            }
        });
    }

    /// A paged footer whose sections lie past it, overflow, or miscount their blocks, its checksum right, is refused
    /// as the map's corruption, never a panic nor an allocation its words would size (O214, Resolved #433)
    #[test]
    fn a_paged_section_past_its_footer_is_refused() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let built = written(temp_dir.path(), 1, 500, 2, 500, RunFooter::Paged).await;
            let path = built.path.clone();
            built.close().await.expect("a close");
            let whole = std::fs::read(&path).expect("the run");
            let (offset, len, _, _) = trailer(&whole);
            let start = usize::try_from(offset).expect("an offset");
            let end = start + usize::try_from(len).expect("a length");
            let mut aligned = rkyv::util::AlignedVec::<16>::new();
            aligned.extend_from_slice(&whole[start..end]);
            // each doctored footer written over the real one, with a checksum that matches it
            let doctored: [(&str, fn(&mut PagedFooter)); 6] = [
                ("first keys past the file", |footer| footer.keys.words = 1 << 40),
                ("a directory whose bytes overflow", |footer| footer.keys.words = u64::MAX / 4),
                ("a filter past its footer", |footer| footer.filter.words += 1 << 20),
                ("a filter whose bytes overflow", |footer| footer.filter.words = u64::MAX - 3),
                ("a filter moved off its place", |footer| footer.filter.offset += PAGE_SIZE as u64),
                ("a directory short a block's sum", |footer| footer.keys.sums.clear()),
            ];
            for (what, doctor) in doctored {
                let mut footer =
                    rkyv::from_bytes::<PagedFooter, rkyv::rancor::Error>(&aligned).expect("the real footer");
                doctor(&mut footer);
                let mut tail = rkyv::to_bytes::<rkyv::rancor::Error>(&footer).expect("a footer");
                let tail_len = tail.len();
                let mut hasher = gxhash::GxHasher::default();
                std::hash::Hasher::write(&mut hasher, &tail);
                close_tail(&mut tail, offset, tail_len, std::hash::Hasher::finish(&hasher), PAGED_MAGIC);
                let mut bytes = whole[..start].to_vec();
                bytes.extend_from_slice(&tail);
                std::fs::write(&path, &bytes).expect("the run");
                refused(Run::open(path.clone(), 1).await, what);
            }
        });
    }
}
