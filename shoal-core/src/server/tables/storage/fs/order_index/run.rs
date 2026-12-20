//! A run of an order index: a sorted file of slotted pages, written once and read where it lies
//! ([F162](../../../../../../../docs/src/features/order-index-storage.md))
//!
//! ```text
//! run       [data page]...[directory page]...[filter page]...[trailer page]
//! directory every data page's first key, in page order, as a slotted page's keys
//! filter    [head][word u64]... at most 504 words a page, 63 of the filter's 512-bit blocks
//! trailer   [head][magic u64][format u8][level u8][probes u8][reserved 5][data pages u32]
//!           [directory pages u32][filter pages u32][reserved u32][entries u64][removed u64]
//!           [filter blocks u64][last key length u16][last key]
//! ```
//!
//! Every page carries its own checksum, so a run is read back a page at a time with nothing sized
//! by a count its trailer gives until that count is held to the file's own pages. The writer keeps
//! what it wrote, the directory and the filter, and hands them to the run it opens: a run is never
//! read back after it is written, which X21's spike did with its whole footer in one poll.

use futures::AsyncWriteExt;
use glommio::io::{DmaFile, DmaStreamWriter, DmaStreamWriterBuilder, OpenOptions, ReadResult};
use glommio::GlommioError;
use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use tracing::{event, Level};

use super::filter::{key_hash, ChunkPool, Filter, BLOCK_WORDS, MAX_PROBES, POOLED_CHUNKS};
use super::key::{admit, EntryRef, MAX_KEY};
use super::merge::{Budget, Unit};
use super::page::{check_head, seal, PageBuilder, PageView, HEAD, KIND_DATA, KIND_DIRECTORY, KIND_FILTER, KIND_TRAILER, PAGE};
use crate::server::errors::ShoalError;
use crate::server::ServerError;

/// The magic a run's trailer carries after its head
const RUN_MAGIC: u64 = u64::from_le_bytes(*b"SHOALORX");

/// The format this build writes and reads
const RUN_FORMAT: u8 = 1;

/// The trailer's fixed fields after the head, before its last key
const TRAILER_FIXED: usize = 8 + 8 + 16 + 24 + 2;

/// The filter's blocks a filter page holds: 504 words, under a page with its head
pub const FILTER_PAGE_BLOCKS: usize = 63;

/// The pages a read of a run's pages asks of its device at once, 64 KiB
pub const READ_PAGES: u32 = 16;

/// The buffer a run is written through: each one full is a direct write handed on in the poll that filled
/// it, and the page that fills it a [`Unit::Write`] of its own, 0.4 to 2 µs at the median on europa and titan
/// and up to 5 µs at the 99th percentile in O196's diagnostic
const WRITE_BUFFER: usize = 128 << 10;

/// The pages a stream buffer holds
const PAGES_A_BUFFER: u64 = (WRITE_BUFFER / PAGE) as u64;

/// The kind of unit a page written into a run's stream is: one whose copy fills the stream's buffer hands
/// its write on, which costs more than a page alone
///
/// # Arguments
///
/// * `pages_written` - The pages the stream has taken so far
/// * `kind` - What the page is otherwise
fn page_unit(pages_written: u64, kind: Unit) -> Unit {
    // the page that completes a buffer is a write
    if (pages_written + 1).is_multiple_of(PAGES_A_BUFFER) {
        Unit::Write
    } else {
        kind
    }
}

/// The most entries a data page holds: one of an empty key and no body, with its offset
const MOST_ENTRIES_A_PAGE: u64 = ((PAGE - HEAD) / 6) as u64;

/// The error a run that cannot be read is reported as, logged with what was wrong
///
/// # Arguments
///
/// * `path` - The run's file
/// * `why` - What was wrong with it
pub fn corrupt(path: &Path, why: &str) -> ServerError {
    // the error carries no path, so the event names the file
    event!(Level::ERROR, msg = "an order index file cannot be read", path = %path.display(), why);
    ServerError::Shoal(ShoalError::MapCorruption { found: 0, expected: 0 })
}

/// A run, open for reads
#[derive(Debug)]
pub struct OrderRun {
    /// Its id, which names its file and its pages in the cache
    pub id: u64,
    /// Its level: 0 for a commit's run, one more than its inputs' for a merge's
    pub level: u8,
    /// Its file
    pub path: PathBuf,
    /// The handle every read of its pages goes through, closed by whoever holds it last
    file: Rc<DmaFile>,
    /// Every data page's first key, back to back
    keys: Vec<u8>,
    /// Where each page's first key ends in `keys`
    ends: Vec<u32>,
    /// The last key it holds
    last: Box<[u8]>,
    /// The filter of every key it holds
    filter: Filter,
    /// How many entries it holds, removals included
    pub entries: u64,
    /// How many data pages it has
    pub pages: u32,
    /// Its file's bytes
    pub bytes: u64,
}

impl OrderRun {
    /// A page's first key
    ///
    /// # Arguments
    ///
    /// * `page` - The page, below the run's pages
    #[must_use]
    pub fn first_key(&self, page: u32) -> &[u8] {
        // from the end of the one before it to its own end
        let page = page as usize;
        let start = if page == 0 { 0 } else { self.ends[page - 1] as usize };
        &self.keys[start..self.ends[page] as usize]
    }

    /// The last key it holds
    #[must_use]
    pub fn last_key(&self) -> &[u8] {
        &self.last
    }

    /// The last page whose first key is at or below a key, or the first page
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn seek(&self, key: &[u8]) -> u32 {
        // a binary search over the directory, comparing keys where they lie
        let (mut low, mut high) = (0u32, self.pages);
        while low < high {
            let middle = low + (high - low) / 2;
            if self.first_key(middle) <= key {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low.saturating_sub(1)
    }

    /// The page a key would be on, if the run's keys span it
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn page_for(&self, key: &[u8]) -> Option<u32> {
        // a key outside the run's span is on none of its pages
        if self.pages == 0 || key < self.first_key(0) || key > self.last_key() {
            return None;
        }
        Some(self.seek(key))
    }

    /// Whether the run may hold a key whose hash this is: false means it certainly does not
    ///
    /// # Arguments
    ///
    /// * `hash` - The key's [`key_hash`]
    #[must_use]
    pub fn may_contain(&self, hash: u64) -> bool {
        self.filter.may_contain(hash)
    }

    /// The handle every read of its pages goes through, for a read that runs on a task of its own
    #[must_use]
    pub fn file(&self) -> Rc<DmaFile> {
        self.file.clone()
    }

    /// Some of its data pages in one read of the device, unchecked: each is checked as it is read
    ///
    /// # Arguments
    ///
    /// * `file` - The run's file
    /// * `first` - The first page
    /// * `count` - How many, already cut to the run's data pages
    pub async fn read_pages(file: Rc<DmaFile>, first: u32, count: u32) -> Result<ReadResult, GlommioError<()>> {
        // whole pages at their offset, read directly
        file.read_at_aligned(u64::from(first) * PAGE as u64, count as usize * PAGE).await
    }

    /// One data page, read from the device and checked, in the device's buffer, which its caller copies out of on its
    /// executor ([item 487](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
    ///
    /// # Arguments
    ///
    /// * `page` - The page, below the run's pages
    pub async fn read_page(&self, page: u32) -> Result<ReadResult, ServerError> {
        // a whole page at its offset, checked before anything is read of it
        let read = self.file.read_at_aligned(u64::from(page) * PAGE as u64, PAGE).await?;
        if let Err(why) = PageView::check(&read, KIND_DATA) {
            return Err(corrupt(&self.path, why));
        }
        Ok(read)
    }

    /// Open a run that was written whole, reading its trailer, directory and filter back, every count
    /// held to the file's own pages before anything is sized by it
    ///
    /// # Arguments
    ///
    /// * `path` - Its file
    /// * `id` - Its id
    /// * `budget` - The budget its steps yield by
    pub async fn open(path: PathBuf, id: u64, budget: &mut Budget) -> Result<Self, ServerError> {
        // read only: a run never changes once it is written
        let file = Rc::new(OpenOptions::new().read(true).dma_open(&path).await?);
        match Self::read_back(&path, &file, budget).await {
            Ok(parts) => Ok(OrderRun {
                id,
                level: parts.level,
                path,
                file,
                keys: parts.keys,
                ends: parts.ends,
                last: parts.last,
                filter: parts.filter,
                entries: parts.entries,
                pages: parts.pages,
                bytes: parts.bytes,
            }),
            Err(error) => {
                // a run that cannot be read is closed before it is reported
                let _ = file.close_rc().await;
                Err(error)
            }
        }
    }

    /// Read a run's trailer, directory and filter back
    ///
    /// # Arguments
    ///
    /// * `path` - Its file
    /// * `file` - Its handle
    /// * `budget` - The budget its steps yield by
    async fn read_back(path: &Path, file: &Rc<DmaFile>, budget: &mut Budget) -> Result<ReadParts, ServerError> {
        // whole pages, the trailer the last
        let size = file.file_size().await?;
        let page = PAGE as u64;
        if size < page || size % page != 0 {
            return Err(corrupt(path, "it is not whole pages"));
        }
        let total = size / page;
        let trailer = file.read_at_aligned(size - page, PAGE).await?;
        let shape = Trailer::read(&trailer).map_err(|why| corrupt(path, why))?;
        // every region's pages, summed without overflow, are the file's pages
        let regions = u64::from(shape.data_pages)
            .checked_add(u64::from(shape.directory_pages))
            .and_then(|pages| pages.checked_add(u64::from(shape.filter_pages)))
            .and_then(|pages| pages.checked_add(1));
        if regions != Some(total) {
            return Err(corrupt(path, "its regions do not add up to its pages"));
        }
        // entries a data page could hold, and a filter exactly as many pages as its blocks need
        if shape.data_pages == 0
            || shape.entries == 0
            || shape.removed > shape.entries
            || shape.entries > u64::from(shape.data_pages) * MOST_ENTRIES_A_PAGE
            || shape.blocks.div_ceil(FILTER_PAGE_BLOCKS as u64) != u64::from(shape.filter_pages)
            || !(1..=MAX_PROBES).contains(&shape.probes)
        {
            return Err(corrupt(path, "its trailer's counts do not fit its pages"));
        }
        // the directory: one key a data page, strictly ascending across its pages
        // truncation cannot happen: a run's pages and bytes are bounded far below usize by a 64-bit host's memory
        #[allow(clippy::cast_possible_truncation)]
        let mut keys = Vec::with_capacity((shape.data_pages as usize).saturating_mul(16).min(size as usize));
        let mut ends: Vec<u32> = Vec::with_capacity(shape.data_pages as usize);
        let mut at = shape.data_pages;
        let directory_end = shape.data_pages + shape.directory_pages;
        while at < directory_end {
            let count = (directory_end - at).min(READ_PAGES);
            let read = Self::read_pages(file.clone(), at, count).await?;
            for page in read.chunks(PAGE) {
                // each page checked and taken in where its step has room for it
                budget.make_room(Unit::Meta).await;
                let view = PageView::check(page, KIND_DIRECTORY).map_err(|why| corrupt(path, why))?;
                for index in 0..view.len() {
                    let key = view.key(index);
                    // no more keys than pages, each above the last, across the directory's pages too
                    if ends.len() >= shape.data_pages as usize {
                        return Err(corrupt(path, "its directory names more keys than it has pages"));
                    }
                    if let Some(&end) = ends.last() {
                        if &keys[start_of(&ends, ends.len() - 1)..end as usize] >= key {
                            return Err(corrupt(path, "its directory's keys are not in order"));
                        }
                    }
                    keys.extend_from_slice(key);
                    // truncation cannot happen: a directory is bounded by its file's pages
                    #[allow(clippy::cast_possible_truncation)]
                    ends.push(keys.len() as u32);
                }
            }
            at += count;
        }
        if ends.len() != shape.data_pages as usize {
            return Err(corrupt(path, "its directory names fewer keys than it has pages"));
        }
        // its last key at or past its last page's first
        if shape.last.as_ref() < &keys[start_of(&ends, ends.len() - 1)..] {
            return Err(corrupt(path, "its last key is below its last page's first"));
        }
        // the filter, word by word in order into its chunks
        let mut filter = Filter::with_shape(shape.blocks, shape.probes);
        let words = filter.words();
        let mut word = 0usize;
        let filter_end = directory_end + shape.filter_pages;
        while at < filter_end {
            let count = (filter_end - at).min(READ_PAGES);
            let read = Self::read_pages(file.clone(), at, count).await?;
            for page in read.chunks(PAGE) {
                // each page checked and taken in where its step has room for it
                budget.make_room(Unit::Meta).await;
                let (count, used) = check_head(page, KIND_FILTER).map_err(|why| corrupt(path, why))?;
                let expected = (words - word).min(FILTER_PAGE_BLOCKS * BLOCK_WORDS);
                if count != expected || used != HEAD + 8 * count {
                    return Err(corrupt(path, "a filter page that does not hold its share of the words"));
                }
                for bytes in page[HEAD..used].chunks_exact(8) {
                    let mut value = [0u8; 8];
                    value.copy_from_slice(bytes);
                    filter.set_word(word, u64::from_le_bytes(value));
                    word += 1;
                }
            }
            at += count;
        }
        Ok(ReadParts {
            level: shape.level,
            keys,
            ends,
            last: shape.last,
            filter,
            entries: shape.entries,
            pages: shape.data_pages,
            bytes: size,
        })
    }

    /// Close its file, if nothing else holds it, and give its filter's chunks back to its index's pool a
    /// step at a time, letting go of any past the pool's bound
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget its steps yield by
    /// * `chunks` - The index's pool of filter chunks
    pub async fn close(self, budget: &mut Budget, chunks: &RefCell<ChunkPool>) -> Result<(), ServerError> {
        // the last holder closes the file through the ring
        let OrderRun { file, keys, ends, mut filter, .. } = self;
        let closed = file.close_rc().await;
        // its directory, then its filter a chunk at a time: a merged run's filter is megabytes, kept for the
        // next writer rather than freed, since a free of all of it is an allocator's trim and purge in one step
        drop((keys, ends));
        loop {
            // each chunk given back where its step has room for it, the pool's borrow ending with its block
            budget.make_room(Unit::Chunk).await;
            let Some(chunk) = filter.take_chunk() else {
                break;
            };
            let mut pool = chunks.borrow_mut();
            if pool.len() < POOLED_CHUNKS {
                pool.push(chunk);
            }
        }
        closed?;
        Ok(())
    }
}

/// Where a directory's key starts
///
/// # Arguments
///
/// * `ends` - Where each key ends
/// * `index` - The key
fn start_of(ends: &[u32], index: usize) -> usize {
    // the end of the one before it, or the directory's start
    if index == 0 {
        0
    } else {
        ends[index - 1] as usize
    }
}

/// What a run's trailer and its meta pages give back
struct ReadParts {
    /// The run's level
    level: u8,
    /// Every data page's first key
    keys: Vec<u8>,
    /// Where each ends
    ends: Vec<u32>,
    /// The last key
    last: Box<[u8]>,
    /// The filter
    filter: Filter,
    /// Its entries
    entries: u64,
    /// Its data pages
    pages: u32,
    /// Its file's bytes
    bytes: u64,
}

/// A run's trailer: its counts, its level and its last key
#[derive(Debug)]
struct Trailer {
    /// The run's level
    level: u8,
    /// The filter's probes
    probes: u32,
    /// Its data pages
    data_pages: u32,
    /// Its directory pages
    directory_pages: u32,
    /// Its filter pages
    filter_pages: u32,
    /// Its entries
    entries: u64,
    /// Its removals
    removed: u64,
    /// Its filter's blocks
    blocks: u64,
    /// Its last key
    last: Box<[u8]>,
}

impl Trailer {
    /// Write a trailer page
    ///
    /// # Arguments
    ///
    /// * `page` - A page's buffer, filled whole
    fn write(&self, page: &mut [u8]) {
        // the fields after the head, then the last key, then zeros
        page.fill(0);
        let mut at = HEAD;
        let mut put = |bytes: &[u8]| {
            page[at..at + bytes.len()].copy_from_slice(bytes);
            at += bytes.len();
        };
        put(&RUN_MAGIC.to_le_bytes());
        // truncation cannot happen: the probes are at most seven
        #[allow(clippy::cast_possible_truncation)]
        put(&[RUN_FORMAT, self.level, self.probes as u8, 0, 0, 0, 0, 0]);
        put(&self.data_pages.to_le_bytes());
        put(&self.directory_pages.to_le_bytes());
        put(&self.filter_pages.to_le_bytes());
        put(&0u32.to_le_bytes());
        put(&self.entries.to_le_bytes());
        put(&self.removed.to_le_bytes());
        put(&self.blocks.to_le_bytes());
        // truncation cannot happen: a key is at most MAX_KEY
        #[allow(clippy::cast_possible_truncation)]
        put(&(self.last.len() as u16).to_le_bytes());
        put(&self.last);
        let used = HEAD + TRAILER_FIXED + self.last.len();
        // truncation cannot happen: a trailer is within a page
        #[allow(clippy::cast_possible_truncation)]
        seal(page, 0, used as u16, KIND_TRAILER);
    }

    /// Read a trailer page, its checksum, magic, format and lengths checked
    ///
    /// # Arguments
    ///
    /// * `page` - The run's last page
    fn read(page: &[u8]) -> Result<Self, &'static str> {
        // its head, then its fixed fields
        let (_, used) = check_head(page, KIND_TRAILER)?;
        if used < HEAD + TRAILER_FIXED {
            return Err("a trailer shorter than its fields");
        }
        let word = |at: usize| {
            let mut bytes = [0u8; 8];
            bytes.copy_from_slice(&page[at..at + 8]);
            u64::from_le_bytes(bytes)
        };
        let half = |at: usize| u32::from_le_bytes([page[at], page[at + 1], page[at + 2], page[at + 3]]);
        if word(HEAD) != RUN_MAGIC {
            return Err("a trailer that is not an order index run's");
        }
        if page[HEAD + 8] != RUN_FORMAT {
            return Err("a run of a format this build does not read");
        }
        if page[HEAD + 11..HEAD + 16] != [0; 5] || half(HEAD + 28) != 0 {
            return Err("a trailer whose reserved bytes are not zero");
        }
        let key_len = usize::from(u16::from_le_bytes([page[HEAD + TRAILER_FIXED - 2], page[HEAD + TRAILER_FIXED - 1]]));
        if key_len > MAX_KEY || HEAD + TRAILER_FIXED + key_len != used {
            return Err("a trailer whose last key does not fit it");
        }
        Ok(Trailer {
            level: page[HEAD + 9],
            probes: u32::from(page[HEAD + 10]),
            data_pages: half(HEAD + 16),
            directory_pages: half(HEAD + 20),
            filter_pages: half(HEAD + 24),
            entries: word(HEAD + 32),
            removed: word(HEAD + 40),
            blocks: word(HEAD + 48),
            last: page[HEAD + TRAILER_FIXED..used].into(),
        })
    }
}

/// A run being written: its entries pushed in key order a page at a time
pub struct RunWriter {
    /// Its id
    id: u64,
    /// Its level
    level: u8,
    /// Its file
    path: PathBuf,
    /// The writer every page goes through
    writer: Option<DmaStreamWriter>,
    /// The handle its run is read through once it is written, a duplicate of the writer's taken at its
    /// creation, so a finished run is never opened again: an open's checks of its file and device cost a
    /// Zen1 host 24 to 32 µs of one poll
    reads: Option<DmaFile>,
    /// The pages its stream has taken, which says which page fills a buffer
    pages_written: u64,
    /// The page being filled
    page: PageBuilder,
    /// A page's buffer for the meta pages
    meta: Vec<u8>,
    /// Every page's first key written, back to back
    keys: Vec<u8>,
    /// Where each ends
    ends: Vec<u32>,
    /// The last key pushed
    last: Vec<u8>,
    /// The filter of every key pushed
    filter: Filter,
    /// Entries pushed
    entries: u64,
    /// Removals among them
    removed: u64,
}

impl RunWriter {
    /// Start a run's file, its read handle duplicated from it and its filter made a chunk at a time
    ///
    /// # Arguments
    ///
    /// * `path` - Its file, which must not exist
    /// * `id` - Its id
    /// * `level` - Its level
    /// * `keys` - The most keys it will hold, which sizes its filter
    /// * `pages` - About how many pages it will hold, which sizes its directory
    /// * `budget` - The budget its steps yield by
    /// * `chunks` - The index's pool of filter chunks, which the filter takes from first
    pub async fn create(
        path: PathBuf,
        id: u64,
        level: u8,
        keys: u64,
        pages: usize,
        budget: &mut Budget,
        chunks: &RefCell<ChunkPool>,
    ) -> Result<Self, ServerError> {
        // written once: a file already there is somebody else's; open for reads too, so its duplicate reads it
        let file = OpenOptions::new().create_new(true).read(true).write(true).dma_open(&path).await?;
        let reads = match file.dup() {
            Ok(reads) => reads,
            Err(error) => {
                // a file whose duplicate could not be had is closed and removed before it is reported
                let _ = file.close().await;
                let _ = glommio::io::remove(&path).await;
                return Err(error.into());
            }
        };
        let writer = DmaStreamWriterBuilder::new(file).with_buffer_size(WRITE_BUFFER).build();
        // the filter's words made zeroed, each chunk where its step has room for it, the pool's chunks taken
        // before any new one
        let mut filter = Filter::sized(keys);
        while !filter.is_made() {
            budget.make_room(Unit::Chunk).await;
            let spare = chunks.borrow_mut().pop();
            filter.make_chunk(spare);
        }
        // and a step of its own for the writer's buffers made below, so the first page's entries never share
        // one with a chunk of the filter
        budget.make_room(Unit::Turn).await;
        Ok(RunWriter {
            id,
            level,
            path,
            writer: Some(writer),
            reads: Some(reads),
            pages_written: 0,
            page: PageBuilder::new(KIND_DATA),
            meta: vec![0u8; PAGE],
            keys: Vec::with_capacity(pages.saturating_mul(16)),
            ends: Vec::with_capacity(pages),
            last: Vec::with_capacity(MAX_KEY),
            filter,
            entries: 0,
            removed: 0,
        })
    }

    /// Push an entry above every one pushed before it into the page being filled; false, and nothing
    /// pushed, if that page is full and must be written first
    ///
    /// # Arguments
    ///
    /// * `key` - The encoding
    /// * `entry` - What it says
    pub fn try_push(&mut self, key: &[u8], entry: EntryRef<'_>) -> Result<bool, ServerError> {
        // an entry no page holds, or one out of order, is a writer's mistake and refused rather than written
        if let Err(refusal) = admit(key, entry.cover()) {
            return Err(ServerError::GlommioGeneric(format!("an order index run refused an entry: {refusal}")));
        }
        if self.entries > 0 && key <= self.last.as_slice() {
            return Err(ServerError::GlommioGeneric("an order index run was given a key out of order".to_string()));
        }
        // into the page, if it fits
        if !self.page.push(key, entry) {
            return Ok(false);
        }
        self.entries += 1;
        if entry == EntryRef::Removed {
            self.removed += 1;
        }
        self.filter.insert(key_hash(key));
        self.last.clear();
        self.last.extend_from_slice(key);
        Ok(true)
    }

    /// Write the page being filled, where its step has room for it, and start the next; nothing to write is
    /// nothing done
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget its steps yield by
    pub async fn write_page(&mut self, budget: &mut Budget) -> Result<(), ServerError> {
        // a page nothing was pushed to is not written
        if self.page.is_empty() {
            return Ok(());
        }
        // a page, or the one that fills the stream's buffer, begun where its step has room for it
        budget.make_room(page_unit(self.pages_written, Unit::Page)).await;
        // its first key into the directory, then its bytes to the file
        self.keys.extend_from_slice(self.page.first_key());
        // truncation cannot happen: a directory is bounded by its run
        #[allow(clippy::cast_possible_truncation)]
        self.ends.push(self.keys.len() as u32);
        let Some(writer) = self.writer.as_mut() else {
            return Err(ServerError::GlommioGeneric("an order index run was written after it was closed".to_string()));
        };
        writer.write_all(self.page.seal()).await?;
        self.pages_written += 1;
        self.page.reset();
        Ok(())
    }

    /// Write the last page, the directory, the filter and the trailer a page at a time, and make the file
    /// durable; it is read through the handle duplicated at its creation, never opened again. A run nothing
    /// was pushed to is removed and none returned, and a run that fails is removed before the error is
    /// returned
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget its steps yield by
    pub async fn finish(mut self, budget: &mut Budget) -> Result<Option<OrderRun>, ServerError> {
        // nothing pushed is no run
        if self.entries == 0 {
            self.abandon().await;
            return Ok(None);
        }
        let (directory, filter_pages) = match self.write_rest(budget).await {
            Ok(written) => written,
            Err(error) => {
                self.abandon().await;
                return Err(error);
            }
        };
        // durable before any manifest names it, in a step of its own: the writer's close syncs the file first,
        // which a sync of its own would do by copying its last buffer
        budget.make_room(Unit::Turn).await;
        let (Some(mut writer), Some(reads)) = (self.writer.take(), self.reads.take()) else {
            return Err(ServerError::GlommioGeneric("an order index run was finished twice".to_string()));
        };
        if let Err(error) = writer.close().await {
            let _ = reads.close().await;
            let _ = glommio::io::remove(&self.path).await;
            return Err(error.into());
        }
        let file = Rc::new(reads);
        // the run as it was written, every page counted
        let pages = self.ends.len();
        // truncation cannot happen: a run's pages are bounded far below u32 by its entries
        #[allow(clippy::cast_possible_truncation)]
        Ok(Some(OrderRun {
            id: self.id,
            level: self.level,
            path: self.path,
            file,
            last: self.last.as_slice().into(),
            keys: self.keys,
            ends: self.ends,
            filter: self.filter,
            entries: self.entries,
            pages: pages as u32,
            bytes: (pages as u64 + u64::from(directory) + u64::from(filter_pages) + 1) * PAGE as u64,
        }))
    }

    /// Write the last data page and the meta pages, returning how many directory and filter pages
    /// were written
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget its steps yield by
    async fn write_rest(&mut self, budget: &mut Budget) -> Result<(u32, u32), ServerError> {
        // the last data page
        self.write_page(budget).await?;
        let Some(writer) = self.writer.as_mut() else {
            return Err(ServerError::GlommioGeneric("an order index run was written after it was closed".to_string()));
        };
        // the directory, as slotted pages of keys, each page begun where its step has room for it
        let mut directory = PageBuilder::new(KIND_DIRECTORY);
        let mut directory_pages = 0u32;
        budget.make_room(page_unit(self.pages_written, Unit::Meta)).await;
        for index in 0..self.ends.len() {
            let key = &self.keys[start_of(&self.ends, index)..self.ends[index] as usize];
            if !directory.push_key(key) {
                writer.write_all(directory.seal()).await?;
                self.pages_written += 1;
                directory.reset();
                directory_pages += 1;
                budget.make_room(page_unit(self.pages_written, Unit::Meta)).await;
                directory.push_key(key);
            }
        }
        writer.write_all(directory.seal()).await?;
        self.pages_written += 1;
        directory_pages += 1;
        // the filter, its words a page at a time in order, each page begun where its step has room for it
        let words = self.filter.words();
        let mut word = 0usize;
        let mut filter_pages = 0u32;
        while word < words {
            budget.make_room(page_unit(self.pages_written, Unit::Meta)).await;
            let count = (words - word).min(FILTER_PAGE_BLOCKS * BLOCK_WORDS);
            self.meta.fill(0);
            for (at, slot) in self.meta[HEAD..HEAD + 8 * count].chunks_exact_mut(8).enumerate() {
                slot.copy_from_slice(&self.filter.word(word + at).to_le_bytes());
            }
            // truncation cannot happen: a filter page's words and bytes are within a page
            #[allow(clippy::cast_possible_truncation)]
            seal(&mut self.meta, count as u16, (HEAD + 8 * count) as u16, KIND_FILTER);
            writer.write_all(&self.meta).await?;
            self.pages_written += 1;
            word += count;
            filter_pages += 1;
        }
        // the trailer, every count the pages before it hold, where its step has room for it
        budget.make_room(page_unit(self.pages_written, Unit::Meta)).await;
        // truncation cannot happen: a run's pages are bounded far below u32 by its entries
        #[allow(clippy::cast_possible_truncation)]
        let trailer = Trailer {
            level: self.level,
            probes: self.filter.probes(),
            data_pages: self.ends.len() as u32,
            directory_pages,
            filter_pages,
            entries: self.entries,
            removed: self.removed,
            blocks: self.filter.blocks(),
            last: self.last.as_slice().into(),
        };
        trailer.write(&mut self.meta);
        writer.write_all(&self.meta).await?;
        self.pages_written += 1;
        Ok((directory_pages, filter_pages))
    }

    /// Close the file and its read handle and remove it: a run a failure or an empty commit left
    pub async fn abandon(mut self) {
        // whatever was written is nobody's, and neither descriptor is left for glommio to close later
        if let Some(mut writer) = self.writer.take() {
            let _ = writer.close().await;
        }
        if let Some(reads) = self.reads.take() {
            let _ = reads.close().await;
        }
        let _ = glommio::io::remove(&self.path).await;
    }
}

/// Whether a failed open means the file was not there
///
/// # Arguments
///
/// * `error` - The error an open failed with
pub fn is_not_found(error: &GlommioError<()>) -> bool {
    // glommio reports the same errno in two shapes, so both are unwrapped
    match error {
        GlommioError::IoError(source) | GlommioError::EnhancedIoError { source, .. } => {
            source.kind() == std::io::ErrorKind::NotFound
        }
        _ => false,
    }
}
