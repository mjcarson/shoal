//! A run of the paged archive map: an immutable file of index pages in key order
//!
//! A run is written once, by a flush of the delta or a merge of two runs, and never changed. What
//! a run keeps in memory is its directory - the first key of every page - its filter and its
//! archive table, which its footer holds; its pages are read when a lookup needs them
//! ([F76](../../../../../../../docs/src/features/paged-archive-map.md)).
//!
//! ```text
//! [page 0][page 1]...[page n-1][footer, padded to a page, its last 32 bytes the trailer]
//! trailer [footer offset u64][footer length u64][footer checksum u64][magic u64]
//! ```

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
use tracing::{event, Level};
use uuid::Uuid;

use crate::server::errors::ShoalError;
use crate::server::ServerError;
use crate::shared::placement::tablet_range;

use super::bloom::Bloom;
use super::cache::PageCache;
use super::page::{ArchiveTable, Change, Page, PageBuilder, PageView, PAGE_SIZE};

/// The magic a run's trailer ends with
const RUN_MAGIC: u64 = u64::from_le_bytes(*b"SHOALRUN");

/// The length of a run's trailer
const TRAILER_LEN: usize = 32;

/// How many pages a scan or a merge reads at once, 64 KiB
const SCAN_PAGES: u32 = 16;

/// The buffer a run is written through
const WRITE_BUFFER: usize = 128 << 10;

/// What a run's footer holds: everything about the run that is kept in memory
#[derive(Debug, Archive, Serialize, Deserialize)]
struct RunFooter {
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
    /// Open a run that was written whole, reading its footer
    ///
    /// # Arguments
    ///
    /// * `path` - The run's file
    /// * `id` - The run's id
    pub async fn open(path: PathBuf, id: u64) -> Result<Self, ServerError> {
        // the file, read only: a run never changes once it is written
        let file = OpenOptions::new().read(true).dma_open(&path).await?;
        // a run is whole pages, its trailer in the last 32 bytes of the last
        let size = file.file_size().await?;
        let page = PAGE_SIZE as u64;
        if size < page || size % page != 0 {
            file.close().await?;
            return Err(Self::corrupt(&path, "it is not whole pages"));
        }
        let last = file.read_at_aligned(size - page, PAGE_SIZE).await?;
        let trailer = &last[PAGE_SIZE - TRAILER_LEN..];
        let word = |at: usize| u64::from_le_bytes(trailer[at..at + 8].try_into().unwrap_or([0; 8]));
        let (offset, len, checksum, magic) = (word(0), word(8), word(16), word(24));
        // the footer within the file, summed without overflow: a trailer whose sum wrapped once read a
        // footer at an offset past the file, or one sized by the wrap, which no allocation holds
        // ([Resolved #433](../../../../../../../docs/src/appendix/resolved/run-trailer-overflow.md))
        if magic != RUN_MAGIC || offset.checked_add(len).is_none_or(|end| end > size) {
            file.close().await?;
            return Err(Self::corrupt(&path, "its trailer is not a run's"));
        }
        // the footer, checked against its checksum before it is read as one
        // truncation cannot happen: a footer is bounded far below usize by the file it is in
        #[allow(clippy::cast_possible_truncation)]
        let read = file.read_at(offset, len as usize).await?;
        let mut hasher = GxHasher::default();
        hasher.write(&read);
        if hasher.finish() != checksum {
            file.close().await?;
            return Err(Self::corrupt(
                &path,
                "its footer does not match its checksum",
            ));
        }
        // copied to an aligned buffer, since rkyv reads it in place
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(read.len());
        aligned.extend_from_slice(&read);
        let archived = rkyv::access::<ArchivedRunFooter, rkyv::rancor::Error>(&aligned)?;
        let footer = rkyv::deserialize::<RunFooter, rkyv::rancor::Error>(archived)?;
        Ok(Run {
            id,
            path,
            file,
            first_keys: footer.first_keys,
            last_key: footer.last_key,
            archives: footer.archives,
            filter: footer.filter,
            entries: footer.entries,
            removed: footer.removed,
            cursor_reads: Cell::new(0),
        })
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
        let writer = DmaStreamWriterBuilder::new(file)
            .with_buffer_size(WRITE_BUFFER)
            .build();
        Ok(RunWriter {
            id,
            path,
            writer,
            page: PageBuilder::default(),
            first_keys: Vec::new(),
            last_key: None,
            archives: ArchiveTable::default(),
            filter: Bloom::new(keys, bits_per_key),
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
        Ok(())
    }

    /// Write the last page and the footer, make the file durable, and open it as a run
    ///
    /// A run nothing was pushed to is no run: its file is removed and nothing is returned.
    pub async fn finish(mut self) -> Result<Option<Run>, ServerError> {
        // an empty run is not kept
        let Some(last_key) = self.last_key else {
            self.writer.close().await?;
            glommio::io::remove(&self.path).await?;
            return Ok(None);
        };
        self.write_page().await?;
        // the footer after the last page, padded so the trailer ends the last page of the file
        let offset = self.first_keys.len() as u64 * PAGE_SIZE as u64;
        let footer = RunFooter {
            first_keys: std::mem::take(&mut self.first_keys),
            last_key,
            archives: std::mem::take(&mut self.archives.ids),
            filter: std::mem::take(&mut self.filter),
            entries: self.entries,
            removed: self.removed,
        };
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
        // durable before any manifest names it
        self.writer.sync().await?;
        self.writer.close().await?;
        // and opened for reads, its footer read back as any open reads it
        Ok(Some(Run::open(self.path, self.id).await?))
    }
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
