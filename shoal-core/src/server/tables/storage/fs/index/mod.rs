//! The paged index under a table's archive map: where every partition's records are, on disk
//!
//! Before [F76](../../../../../../../docs/src/features/paged-archive-map.md) a shard held an
//! entry for every partition it had ever archived in memory, about fifty bytes each, and nothing
//! evicted it. The index is now a small log-structured merge of sorted runs:
//!
//! - the **delta**, every change since the last flush, in memory and backed by the map's intent
//!   log, bounded by `delta_entries`;
//! - **runs**, immutable files of 4 KiB pages in key order, newest first, each with its directory
//!   and filter in memory and its pages read as lookups need them, through a cache bounded by
//!   `page_cache_bytes`;
//! - a **manifest**, which names the runs and is the map's commit point.
//!
//! A flush writes the delta as a new run; runs are merged while the newest times `merge_ratio` is
//! at least the run below it, so their sizes grow geometrically and a merge into the oldest drops
//! the removals no older run can need. A lookup answers as of its start: it takes the delta's
//! answer and the runs as they stand before it awaits anything, so a flush or a merge while it
//! reads changes nothing it sees.
//!
//! Since [O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)
//! a flush installs its run first and then takes what it wrote out of the delta a step a batch, so
//! for a while a change is in the delta and in the run both, the same change: a reader sees it in
//! one, in the other or in both, never in neither.

pub mod bloom;
pub mod cache;
pub mod manifest;
pub mod page;
pub mod run;

use futures::stream::{self, StreamExt};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;
use tracing::{event, instrument, Level};

use crate::server::ServerError;

use super::conf::ArchiveMapConf;
use super::map::ChainEntry;
use cache::PageCache;
use manifest::{Manifest, MapState};
pub use page::{chain_fits, Change};
use page::Page;
pub use run::{CursorReads, RunFooter, RunReads, Unpaced};
use run::{run_files, run_path, ReadAhead, Run, RunCursor, RunWriter};

/// How many pages a batch of lookups reads at once
const LOOKUP_READS_IN_FLIGHT: usize = 32;

/// How many keys or entries a batch of lookups, a stage or a merge of runs handles between two steps that offer
/// the core up: a merge's tens of thousands of each held its shard for milliseconds a poll
/// ([O192](../../../../../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
const INDEX_STEP: usize = 64;

/// How many of its scans' delta copies a thread keeps for the scans after them
///
/// A walk page's view copies the delta's entries in its range on its shard's loop, and a buffer
/// kept from an earlier scan takes them without asking the allocator
/// ([O154](../../../../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop)).
/// A capture step that takes a scan page's next tablets ahead of their walks makes a view of each and
/// keeps them all, so a thread keeps one more for each of them
/// ([O174](../../../../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)).
const DELTA_POOL_BUFFERS: usize = 8 + crate::server::shard::walk::AHEAD_TABLETS;

/// The most entries a kept delta copy holds room for; a larger one is let go when its scan ends
const DELTA_POOL_ENTRIES: usize = 256;

/// The entries a delta copy made fresh holds room for, so the copies a thread keeps grow to what
/// its scans take in a few scans rather than one entry at a time
const DELTA_FRESH_ENTRIES: usize = 32;

thread_local! {
    /// The delta copies of this thread's ended scans, empty and kept for the next ones (O154)
    static DELTA_POOL: RefCell<Vec<VecDeque<(u64, Rc<Change>)>>> = const { RefCell::new(Vec::new()) };
}

/// A scan's copy of the delta's entries in its ranges, in a buffer its thread keeps between scans
///
/// The entries are the delta's own `Rc`s, so the copy takes a count each and never clones a
/// chain's pieces or fragments on the loop; a source hands each entry out by value off it (O154).
struct DeltaCopy {
    /// The entries, in key order, the next at the front
    entries: VecDeque<(u64, Rc<Change>)>,
}

impl DeltaCopy {
    /// A copy with room for some entries in a buffer of its own, never one the thread kept for its
    /// loop's captures: a walk's look-on view, made off the loop beside its own view
    /// ([O191](../../../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// # Arguments
    ///
    /// * `count` - The entries it is to hold
    fn fresh(count: usize) -> Self {
        // a buffer of its own, which its drop may still keep for the thread's next scan
        DeltaCopy {
            entries: VecDeque::with_capacity(count),
        }
    }

    /// A copy with room for some entries: a kept buffer if the thread has one, else a fresh one
    ///
    /// # Arguments
    ///
    /// * `count` - The entries it is to hold
    fn with_room(count: usize) -> Self {
        // nothing to copy needs no buffer at all
        if count == 0 {
            return DeltaCopy {
                entries: VecDeque::new(),
            };
        }
        // a copy larger than any buffer the thread keeps is made fresh, and the kept ones are left
        // for the scans they hold
        if count > DELTA_POOL_ENTRIES {
            return DeltaCopy {
                entries: VecDeque::with_capacity(count),
            };
        }
        // the last buffer an ended scan kept, which a thread's scans grow to what they take
        let kept = DELTA_POOL
            .try_with(|pool| pool.borrow_mut().pop())
            .ok()
            .flatten();
        let mut entries = kept.unwrap_or_else(|| VecDeque::with_capacity(count.max(DELTA_FRESH_ENTRIES)));
        // a kept buffer with room already takes them without asking the allocator
        entries.reserve(count);
        DeltaCopy { entries }
    }
}

impl Drop for DeltaCopy {
    /// Empty the buffer and keep it for the thread's next scan, unless the thread keeps enough or
    /// it grew past what a kept buffer holds
    fn drop(&mut self) {
        // its entries go first: they are the delta's counts, or ones its source never handed out
        self.entries.clear();
        let room = self.entries.capacity();
        if room == 0 || room > DELTA_POOL_ENTRIES {
            return;
        }
        let entries = std::mem::take(&mut self.entries);
        // a thread being torn down keeps nothing
        let _ = DELTA_POOL.try_with(|pool| {
            let mut pool = pool.borrow_mut();
            if pool.len() < DELTA_POOL_BUFFERS {
                pool.push(entries);
            }
        });
    }
}

/// The key ranges a scan reads: one held inline, as a walk page's view reads, or several
enum ScanRanges {
    /// One inclusive range
    One(u64, u64),
    /// Several, sorted and disjoint
    Many(Vec<(u64, u64)>),
    /// Single keys, ascending and each once, shared with the walk that names them, as a walk of named
    /// keys' view reads
    /// ([O197](../../../../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    Points(Arc<[u64]>),
}

/// What a scan's start took, from which its first read makes its merge off the loop
///
/// The delta's entries are copied at the start, since a compactor's change to the delta before
/// the first read would otherwise be seen; the runs are taken as they stood then, by their `Rc`,
/// so the cursors made later read them as they were (O154).
struct ScanStart {
    /// The delta's entries in the ranges
    delta: DeltaCopy,
    /// The runs as they stood, newest first
    runs: Rc<Vec<Rc<Run>>>,
    /// The ranges
    ranges: ScanRanges,
    /// A walk page's read ahead: the map's cache of the pages its walks read ahead, none where it
    /// has no room for a page, the last key whose every page it may read ahead to, and the tablets its
    /// page reads past it; none for any other scan. Only an `Rc`'s and an `Arc`'s counts move at the
    /// start, so a capture's view still asks the allocator for nothing (item 392, O154, O181)
    ahead: Option<AheadStart>,
}

/// What a walk page's read ahead is made of at its scan's first read (item 392, O181)
struct AheadStart {
    /// The map's cache of the pages its walks read ahead, none where it has no room for a page
    cache: Option<Rc<RefCell<PageCache>>>,
    /// The last key whose every page it may read ahead to
    to: u64,
    /// The tablets its page reads, ascending, whose pages past `to` alone it may read on through
    then: Option<Arc<[u16]>>,
}

/// The entries a merged run holds from which its merge is logged at info, not debug
///
/// A merge holds the compactor while it runs, and one into the oldest run of a large map is the
/// longest thing it does, so it is worth a line in a node's log.
const LARGE_MERGE: u64 = 1_000_000;

/// What the index can say about a key without reading anything
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Probe {
    /// The key has no records: the delta removed it, or every run rules it out
    Absent,
    /// The key's chain, from the delta or a cached page
    Found(ChainEntry),
    /// A run may hold the key and its page is not cached
    Unknown,
}

/// One source of entries in key order: the delta as it was, or a run
enum Source {
    /// The delta's entries in the scanned ranges, copied when the scan began
    Delta(DeltaCopy),
    /// A run, read a few pages at a time
    Run(RunCursor),
}

impl Source {
    /// The source's next entry in key order, a run's reads of the device admitted by its reader
    /// first ([item 392](../../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    ///
    /// # Arguments
    ///
    /// * `reads` - What each read of the device waits for and holds
    async fn next_with<R: RunReads>(&mut self, reads: &mut R) -> Result<Option<(u64, Change)>, ServerError> {
        match self {
            // handed out by value off the loop, cloned only while the delta still holds it
            Source::Delta(copy) => Ok(copy
                .entries
                .pop_front()
                .map(|(key, change)| (key, Rc::unwrap_or_clone(change)))),
            Source::Run(cursor) => cursor.next_with(reads).await,
        }
    }

    /// Whether the source's next entry is at hand with no read of the device: always the delta's, and a
    /// run's where it read it already or the scans' cache holds its page
    /// ([O189](../../../../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    fn ready(&mut self) -> bool {
        // the delta was copied whole when the scan began
        match self {
            Source::Delta(_) => true,
            Source::Run(cursor) => cursor.ready(),
        }
    }

    /// The next entry of a source [`Source::ready`] said has it at hand, as [`Source::next_with`] hands
    /// it out (O189)
    fn next_ready(&mut self) -> Option<(u64, Change)> {
        // the delta's handed out by value, cloned only while the delta still holds it
        match self {
            Source::Delta(copy) => copy
                .entries
                .pop_front()
                .map(|(key, change)| (key, Rc::unwrap_or_clone(change))),
            Source::Run(cursor) => cursor.next_ready(),
        }
    }
}

/// The source holding the smallest key of some sources' next entries, and the key; a tie goes to the
/// newest source, which comes first
///
/// # Arguments
///
/// * `heads` - Each source's next entry, newest first
fn smallest(heads: &[Option<(u64, Change)>]) -> Option<(usize, u64)> {
    let mut best: Option<(usize, u64)> = None;
    for (at, head) in heads.iter().enumerate() {
        if let Some((key, _)) = head {
            if best.is_none_or(|(_, smallest)| *key < smallest) {
                best = Some((at, *key));
            }
        }
    }
    best
}

/// Several sources' entries merged in key order, the newest source's entry winning a key
pub struct MergeCursor {
    /// The sources, newest first
    sources: Vec<Source>,
    /// Each source's next entry, read ahead
    heads: Vec<Option<(u64, Change)>>,
    /// Whether every source's first entry has been read
    primed: bool,
}

impl MergeCursor {
    /// A merge of sources, newest first
    ///
    /// # Arguments
    ///
    /// * `sources` - The sources, newest first
    fn new(sources: Vec<Source>) -> Self {
        let heads = sources.iter().map(|_| None).collect();
        MergeCursor {
            sources,
            heads,
            primed: false,
        }
    }

    /// The next key and what the newest source holding it says, removals included, its reads
    /// waiting for nothing
    pub async fn next(&mut self) -> Result<Option<(u64, Change)>, ServerError> {
        self.next_with(&mut Unpaced).await
    }

    /// The next key and what the newest source holding it says, removals included, each read of
    /// the device admitted by its reader first (item 392)
    ///
    /// # Arguments
    ///
    /// * `reads` - What each read of the device waits for and holds
    pub async fn next_with<R: RunReads>(&mut self, reads: &mut R) -> Result<Option<(u64, Change)>, ServerError> {
        // every source's first entry, once
        if !self.primed {
            for (head, source) in self.heads.iter_mut().zip(self.sources.iter_mut()) {
                *head = source.next_with(reads).await?;
            }
            self.primed = true;
        }
        // the smallest key; a tie goes to the newest source, which comes first
        let Some((winner, key)) = smallest(&self.heads) else {
            return Ok(None);
        };
        // the winner's entry, and its next read ahead
        let entry = self.heads[winner].take();
        self.heads[winner] = self.sources[winner].next_with(reads).await?;
        // the same key in an older source is shadowed and skipped; a newer one cannot hold it,
        // since the winner was the first with the smallest key
        for at in winner + 1..self.heads.len() {
            if self.heads[at]
                .as_ref()
                .is_some_and(|(older, _)| *older == key)
            {
                self.heads[at] = self.sources[at].next_with(reads).await?;
            }
        }
        Ok(entry)
    }

    /// The next key and what the newest source holding it says, removals included, as
    /// [`MergeCursor::next_with`] hands it out, if every source it moves on has its next entry at hand
    /// with no read of the device; none, having handed out nothing, where one would read, for the
    /// awaited step to take
    /// ([O189](../../../../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    pub fn try_next(&mut self) -> Option<Option<(u64, Change)>> {
        // every source's first entry is read by an awaited step
        if !self.primed {
            return None;
        }
        // the smallest key, or none left
        let Some((winner, key)) = smallest(&self.heads) else {
            return Some(None);
        };
        // the winner moves on, and every older source holding the same key, each only if its next
        // entry is at hand, so nothing is handed out unless all of them are
        if !self.sources[winner].ready() {
            return None;
        }
        for at in winner + 1..self.heads.len() {
            let shadowed = self.heads[at].as_ref().is_some_and(|(older, _)| *older == key);
            if shadowed && !self.sources[at].ready() {
                return None;
            }
        }
        // the winner's entry, its next at hand, and the same key in an older source skipped
        let entry = self.heads[winner].take();
        self.heads[winner] = self.sources[winner].next_ready();
        for at in winner + 1..self.heads.len() {
            if self.heads[at].as_ref().is_some_and(|(older, _)| *older == key) {
                self.heads[at] = self.sources[at].next_ready();
            }
        }
        Some(entry)
    }
}

/// The live chains of some key ranges in key order, as the index stood when the scan began
///
/// Its start copies the delta's entries and takes the runs; its cursors over the runs and their
/// merge are made at its first read, which a walk page's view takes off its shard's loop
/// ([O154](../../../../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop)).
pub struct Scan {
    /// What its start took, until its first read makes its merge of it
    start: Option<ScanStart>,
    /// The merge of the delta and every run, made at the first read
    merge: Option<MergeCursor>,
    /// A walk page's read ahead, shared by its cursors, made with the merge (item 392)
    ahead: Option<Rc<ReadAhead>>,
    /// The delta's entries the scan copied when it began
    delta_entries: usize,
    /// The runs it took when it began, each read by a cursor of its own
    runs: usize,
    /// How long it took to copy the delta's entries, by the wall, in nanoseconds
    delta_ns: u64,
    /// How long it took to take the runs, by the wall, in nanoseconds: since O154 the cursors over
    /// them and their merge are made at the first read, so this is a count and an `Rc`'s
    runs_ns: u64,
}

impl Scan {
    /// The delta's entries the scan copied when it began, which a walk page's capture counts its
    /// view by
    /// ([item 353](../../../../../../../docs/src/appendix/resolved/capture-allocations.md))
    #[must_use]
    pub fn delta_entries(&self) -> usize {
        self.delta_entries
    }

    /// The runs it took when it began, each read by a cursor of its own (item 353)
    #[must_use]
    pub fn runs(&self) -> usize {
        self.runs
    }

    /// How long it took, by the wall, to copy the delta's entries and to take the runs, in
    /// nanoseconds, which a walk page's capture counts its view's parts by
    /// ([item 353](../../../../../../../docs/src/appendix/resolved/capture-allocations.md))
    #[must_use]
    pub fn took_ns(&self) -> (u64, u64) {
        (self.delta_ns, self.runs_ns)
    }

    /// The merge of what the start took, made at the first read (O154)
    fn merge(&mut self) -> &mut MergeCursor {
        if self.merge.is_none() {
            // a scan holds its start until its first read, and its merge from then on
            let ScanStart { delta, runs, ranges, ahead } =
                self.start.take().expect("a scan holds its start until it is merged");
            // every run's cursor over one shared copy of the ranges
            let shared: Rc<[(u64, u64)]> = match ranges {
                ScanRanges::One(low, high) => Rc::from([(low, high)]),
                ScanRanges::Many(ranges) => Rc::from(ranges),
                // a range of each point, made here off the loop (O197)
                ScanRanges::Points(points) => points.iter().map(|key| (*key, *key)).collect(),
            };
            // a walk page's cursors read ahead together, made here off the loop (item 392, O181)
            self.ahead = ahead.map(|AheadStart { cache, to, then }| Rc::new(ReadAhead::new(cache, to, then)));
            let mut sources = Vec::with_capacity(1 + runs.len());
            sources.push(Source::Delta(delta));
            sources.extend(runs.iter().map(|run| {
                let cursor = RunCursor::new(run.clone(), shared.clone());
                Source::Run(match &self.ahead {
                    Some(ahead) => cursor.reading_ahead(ahead.clone()),
                    None => cursor,
                })
            }));
            self.merge = Some(MergeCursor::new(sources));
        }
        self.merge.as_mut().expect("the merge was just made")
    }

    /// What a walk page's cursors read of the device and took from the scans' cache so far, none
    /// for any other scan or before its first read (item 392)
    #[must_use]
    pub fn reads(&self) -> Option<&CursorReads> {
        self.ahead.as_deref().map(|ahead| &ahead.counts)
    }

    /// The next live partition in key order and its chain, its reads waiting for nothing
    pub async fn next(&mut self) -> Result<Option<(u64, ChainEntry)>, ServerError> {
        self.next_with(&mut Unpaced).await
    }

    /// The next live partition in key order and its chain, each read of the device admitted by its
    /// reader first: a scan page's take from its device's pace and its scan budget (item 392)
    ///
    /// # Arguments
    ///
    /// * `reads` - What each read of the device waits for and holds
    pub async fn next_with<R: RunReads>(&mut self, reads: &mut R) -> Result<Option<(u64, ChainEntry)>, ServerError> {
        let merge = self.merge();
        // a removal shadows what an older run holds and is never handed out
        loop {
            match merge.next_with(reads).await? {
                Some((key, Change::Set(chain))) => return Ok(Some((key, chain))),
                Some((_, Change::Removed)) => continue,
                None => return Ok(None),
            }
        }
    }

    /// The next live partition in key order and its chain, as [`Scan::next_with`] hands it out, if its
    /// cursors have it at hand with no read of the device; none where one would read, for the awaited
    /// step to take from where this left off
    /// ([O189](../../../../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    pub fn try_next(&mut self) -> Option<Option<(u64, ChainEntry)>> {
        let merge = self.merge();
        // a removal shadows what an older run holds and is never handed out
        loop {
            match merge.try_next()? {
                Some((key, Change::Set(chain))) => return Some(Some((key, chain))),
                Some((_, Change::Removed)) => continue,
                None => return Some(None),
            }
        }
    }
}

/// The nanoseconds from one instant to a later one, zero if it is not later
///
/// # Arguments
///
/// * `from` - The earlier instant
/// * `to` - The later one
fn nanos_between(from: Instant, to: Instant) -> u64 {
    // a span past u64's nanoseconds cannot be, but say the most rather than wrap
    u64::try_from(to.saturating_duration_since(from).as_nanos()).unwrap_or(u64::MAX)
}

/// The bytes a delta change's chain holds on the heap beside its entry: its pieces and fragments
///
/// A change's chain never grows once it is in the delta, behind its `Rc`, so what it counts when
/// it goes in is what it counts when it leaves
/// ([O199](../../../../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
///
/// # Arguments
///
/// * `change` - The change
fn heap_bytes(change: &Change) -> usize {
    // a removal holds no chain, and a chain's fields record is held inline
    change.chain().map_or(0, |chain| {
        (chain.pieces.capacity() + chain.fragments.capacity())
            * std::mem::size_of::<super::map::ArchiveEntry>()
    })
}

/// Sort some inclusive key ranges and join those that touch
///
/// # Arguments
///
/// * `ranges` - The ranges, each inclusive
#[must_use]
pub fn normalize(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    ranges.retain(|(low, high)| low <= high);
    // one range or none is sorted and joined already, and kept where it is, which a walk page's
    // view of its one range takes on its shard's loop (item 353)
    if ranges.len() <= 1 {
        return ranges;
    }
    ranges.sort_unstable();
    let mut joined: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
    for (low, high) in ranges {
        match joined.last_mut() {
            // a range starting inside or just after the last one extends it
            Some((_, last)) if low <= last.saturating_add(1) => *last = (*last).max(high),
            _ => joined.push((low, high)),
        }
    }
    joined
}

/// A table's index of where every partition's records are, paged to disk
#[derive(Debug)]
pub struct PagedIndex {
    /// The directory the manifest and the runs are in
    dir: PathBuf,
    /// The shard the map is for, which names its files
    shard: String,
    /// The manifest's file
    manifest_path: PathBuf,
    /// Where a manifest is written before it is renamed over the last
    temp_path: PathBuf,
    /// The map's settings
    conf: ArchiveMapConf,
    /// Every change since the last flush, newest per key, each behind an `Rc` a scan's copy
    /// shares rather than clones on the loop
    /// ([O154](../../../../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop))
    delta: RefCell<BTreeMap<u64, Rc<Change>>>,
    /// The bytes the delta's chains hold on the heap beside their entries, each set change's
    /// pieces and fragments, kept by every change to the delta so its size is read without a
    /// walk of it
    /// ([O199](../../../../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    delta_heap: Cell<usize>,
    /// The runs, newest first; a lookup or a scan takes this handle and keeps it
    runs: RefCell<Rc<Vec<Rc<Run>>>>,
    /// The id the next run is written under
    next_run: Cell<u64>,
    /// The pages point lookups have read
    cache: RefCell<PageCache>,
    /// The pages walks' cursors read ahead of their ranges, apart from the point lookups' so a scan
    /// never evicts what they cached, shared by every walk's scan of the map
    /// ([item 392](../../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    scan_cache: Rc<RefCell<PageCache>>,
    /// How many pages lookups have read from disk, for a test of what a lookup costs
    pub page_reads: Cell<u64>,
}

impl PagedIndex {
    /// Open a map's index: its manifest, the runs it names, and nothing else
    ///
    /// Every run file the manifest does not name is one a flush or a merge wrote before a crash
    /// and no committed map points at, and is removed here. Returns the index and what the
    /// manifest counted, which the map's intent log is then replayed over.
    ///
    /// # Arguments
    ///
    /// * `dir` - The directory the manifest and runs are in
    /// * `temp_dir` - The directory a manifest is written to before it is renamed
    /// * `shard` - The shard the map is for
    /// * `conf` - The map's settings
    #[instrument(name = "PagedIndex::open", skip(conf), err(Debug))]
    pub async fn open(
        dir: &Path,
        temp_dir: &Path,
        shard: &str,
        conf: &ArchiveMapConf,
    ) -> Result<(Self, MapState), ServerError> {
        let manifest_path = dir.join(shard);
        let temp_path = temp_dir.join(shard);
        // the committed manifest, or an empty map if none was ever committed
        let manifest = Manifest::load(&manifest_path).await?.unwrap_or_default();
        // every run file the manifest does not name goes, before any new one is written
        let mut highest = manifest.next_run;
        for (id, path) in run_files(dir, shard) {
            highest = highest.max(id + 1);
            if !manifest.runs.contains(&id) {
                event!(Level::WARN, msg = "removed an archive map run no manifest names", path = %path.display());
                std::fs::remove_file(&path)?;
            }
        }
        // the runs it names, newest first
        let mut runs = Vec::with_capacity(manifest.runs.len());
        for id in &manifest.runs {
            runs.push(Rc::new(Run::open(run_path(dir, shard, *id), *id).await?));
        }
        let index = PagedIndex {
            dir: dir.to_path_buf(),
            shard: shard.to_owned(),
            manifest_path,
            temp_path,
            conf: conf.clone(),
            delta: RefCell::new(BTreeMap::new()),
            delta_heap: Cell::new(0),
            runs: RefCell::new(Rc::new(runs)),
            next_run: Cell::new(highest),
            cache: RefCell::new(PageCache::new(conf.page_cache_bytes)),
            scan_cache: Rc::new(RefCell::new(PageCache::new(conf.scan_cache_bytes))),
            page_reads: Cell::new(0),
        };
        Ok((index, manifest.state))
    }

    /// Every file a shard's map keeps in a directory: its manifest and its runs
    ///
    /// # Arguments
    ///
    /// * `dir` - The directory the map's files are in
    /// * `shard` - The shard
    #[must_use]
    pub fn files(dir: &Path, shard: &str) -> Vec<PathBuf> {
        let mut files = vec![dir.join(shard)];
        files.extend(run_files(dir, shard).into_iter().map(|(_, path)| path));
        files
    }

    /// What the index can say about a key without reading anything
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    #[must_use]
    pub fn probe(&self, key: u64) -> Probe {
        // the delta is the newest word on a key
        if let Some(change) = self.delta.borrow().get(&key) {
            return match &**change {
                Change::Set(chain) => Probe::Found(chain.clone()),
                Change::Removed => Probe::Absent,
            };
        }
        // then each run, newest first, as far as its filter and the cache can say
        let runs = self.runs.borrow().clone();
        let mut cache = self.cache.borrow_mut();
        for run in runs.iter() {
            if !run.may_contain(key) {
                continue;
            }
            let Some(page) = run.page_for(key) else {
                continue;
            };
            let Some(page) = cache.get(run.id, page) else {
                // this run may hold it and only a read can say
                return Probe::Unknown;
            };
            let view = page.view();
            if let Some(at) = view.find(key) {
                return match view.change(at, run.archives()) {
                    Change::Set(chain) => Probe::Found(chain),
                    Change::Removed => Probe::Absent,
                };
            }
        }
        // every run ruled it out
        Probe::Absent
    }

    /// A run's page, from the cache or read and cached
    ///
    /// # Arguments
    ///
    /// * `run` - The run
    /// * `page` - The page
    async fn page(&self, run: &Run, page: u32) -> Result<Rc<Page>, ServerError> {
        // the borrow ends before the read is awaited
        let cached = self.cache.borrow_mut().get(run.id, page);
        if let Some(cached) = cached {
            return Ok(cached);
        }
        let read = Rc::new(run.read_page(page).await?);
        self.page_reads.set(self.page_reads.get() + 1);
        self.cache.borrow_mut().insert(run.id, page, read.clone());
        Ok(read)
    }

    /// A partition's chain, reading the pages it needs, as the index stood when this was called
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    pub async fn lookup(&self, key: u64) -> Result<Option<ChainEntry>, ServerError> {
        // the delta's answer and the runs, both taken before anything is awaited
        if let Some(change) = self.delta.borrow().get(&key) {
            return Ok(change.chain().cloned());
        }
        let runs = self.runs.borrow().clone();
        // each run newest first, the first that holds the key answering for it
        for run in runs.iter() {
            if !run.may_contain(key) {
                continue;
            }
            let Some(number) = run.page_for(key) else {
                continue;
            };
            let page = self.page(run, number).await?;
            let view = page.view();
            if let Some(at) = view.find(key) {
                return Ok(view.change(at, run.archives()).into_chain());
            }
        }
        Ok(None)
    }

    /// Many partitions' chains at once, each page read once and several in flight
    ///
    /// Returns the chain of every key that has one; a key with none is left out.
    ///
    /// # Arguments
    ///
    /// * `keys` - The partition keys
    pub async fn lookup_many(&self, keys: &[u64]) -> Result<HashMap<u64, ChainEntry>, ServerError> {
        let mut found = HashMap::with_capacity(keys.len());
        // the delta answers first, and the keys it says nothing about are pending, a step a batch of them with the
        // delta's borrow let go before each (O192)
        let mut pending: Vec<u64> = Vec::new();
        for batch in keys.chunks(INDEX_STEP) {
            {
                let delta = self.delta.borrow();
                for key in batch {
                    match delta.get(key).map(|change| &**change) {
                        Some(Change::Set(chain)) => {
                            found.insert(*key, chain.clone());
                        }
                        Some(Change::Removed) => (),
                        None => pending.push(*key),
                    }
                }
            }
            crate::server::steps::merge_step().await;
        }
        // the runs as they stand now, newest first
        let runs = self.runs.borrow().clone();
        for run in runs.iter() {
            if pending.is_empty() {
                break;
            }
            // the pages this run needs for the keys still pending, and the keys it rules out
            let mut wanted: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
            let mut rest = Vec::new();
            for (at, key) in pending.drain(..).enumerate() {
                match run.page_for(key) {
                    Some(page) if run.may_contain(key) => wanted.entry(page).or_default().push(key),
                    _ => rest.push(key),
                }
                // a step a batch of keys judged by the run's directory and filter (O192)
                if at % INDEX_STEP == INDEX_STEP - 1 {
                    crate::server::steps::merge_step().await;
                }
            }
            // every page read once, several at a time
            let reads: Vec<(u32, Result<Rc<Page>, ServerError>)> =
                stream::iter(wanted.keys().copied())
                    .map(|number| async move { (number, self.page(run, number).await) })
                    .buffer_unordered(LOOKUP_READS_IN_FLIGHT)
                    .collect()
                    .await;
            for (number, page) in reads {
                // a step a page's keys found (O192)
                crate::server::steps::merge_step().await;
                let page = page?;
                let view = page.view();
                for key in wanted.remove(&number).unwrap_or_default() {
                    match view.find(key) {
                        Some(at) => {
                            if let Change::Set(chain) = view.change(at, run.archives()) {
                                found.insert(key, chain);
                            }
                        }
                        // not in this run, so an older one may hold it
                        None => rest.push(key),
                    }
                }
            }
            pending = rest;
        }
        Ok(found)
    }

    /// Record a change to a partition, in the delta
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    /// * `change` - Its chain, or that it was removed
    pub fn apply(&self, key: u64, change: Change) {
        // behind an `Rc` of its own, which a scan's copy shares (O154)
        let change = Rc::new(change);
        let added = heap_bytes(&change);
        let replaced = self.delta.borrow_mut().insert(key, change);
        // the heap the delta holds moves by the change less what it replaced (O199)
        let taken = replaced.as_deref().map_or(0, heap_bytes);
        self.delta_heap
            .set((self.delta_heap.get() + added).saturating_sub(taken));
    }

    /// What the delta holds for a key, if anything
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    #[must_use]
    pub fn in_delta(&self, key: u64) -> Option<Change> {
        self.delta.borrow().get(&key).map(|change| (**change).clone())
    }

    /// How many partitions the delta holds
    #[must_use]
    pub fn delta_len(&self) -> usize {
        self.delta.borrow().len()
    }

    /// How many runs make up the index
    #[must_use]
    pub fn run_count(&self) -> usize {
        self.runs.borrow().len()
    }

    /// How many pages the runs hold together
    #[must_use]
    pub fn run_pages(&self) -> u64 {
        self.runs.borrow().iter().map(|run| u64::from(run.pages())).sum()
    }

    /// How many reads of the runs' pages their cursors have made of the device, which a test of what
    /// a walk costs its map counts
    /// ([item 392](../../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    #[must_use]
    pub fn run_reads(&self) -> u64 {
        self.runs.borrow().iter().map(|run| run.cursor_reads.get()).sum()
    }

    /// How many entries the runs hold, removals and entries an older run still holds included
    #[must_use]
    pub fn run_entries(&self) -> u64 {
        self.runs.borrow().iter().map(|run| run.entries).sum()
    }

    /// The live chains of some key ranges in key order, as the index stands now
    ///
    /// The delta's entries in the ranges are copied and the runs are taken before this returns,
    /// so what the scan hands out is the index at this moment however long it takes.
    ///
    /// # Arguments
    ///
    /// * `ranges` - The key ranges, each inclusive
    #[must_use]
    pub fn scan(&self, ranges: Vec<(u64, u64)>) -> Scan {
        let began = Instant::now();
        self.scan_from(began, ScanRanges::Many(normalize(ranges)))
    }

    /// A walk page's view of its range, whose cursors may read ahead every page up to `to`, and past it
    /// only through the pages of the tablets its page reads after it
    /// ([item 392](../../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md),
    /// [O181](../../../../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
    ///
    /// # Arguments
    ///
    /// * `low` - The range's first key
    /// * `high` - Its last key, inclusive
    /// * `to` - The last key whose every page the walk may read ahead to, at or past `high`
    /// * `then` - The tablets the walk's page reads, ascending, none for a walk of no other tablet
    #[must_use]
    pub fn scan_walk(&self, low: u64, high: u64, to: u64, then: Option<Arc<[u16]>>) -> Scan {
        let began = Instant::now();
        // a range that holds no key is no range, as `normalize` has it
        let ranges = if low <= high {
            ScanRanges::One(low, high)
        } else {
            ScanRanges::Many(Vec::new())
        };
        // read ahead no further than the walk will ask, and never behind its own range
        self.scan_ahead_from(began, ranges, Some((to.max(high), then)), true)
    }

    /// A walk page's view of some named keys, its cursors reading through the scans' cache the page of
    /// each run that holds each key and nothing ahead of it, since the keys lie scattered over their
    /// tablet's: a page read is kept for a later key it holds
    /// ([O197](../../../../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    ///
    /// # Arguments
    ///
    /// * `points` - The keys, ascending and each once
    #[must_use]
    pub fn scan_points(&self, points: Arc<[u64]>) -> Scan {
        let began = Instant::now();
        // a read ahead to the least key reads nothing past each key's own page, and keeps that page
        self.scan_ahead_from(began, ScanRanges::Points(points), Some((0, None)), true)
    }

    /// A walk's look-on view of the tablets its page reads after its own: their ranges, its cursors
    /// taking the pages the scans' cache holds, and a delta buffer of its own, never one its thread
    /// keeps for its loop's captures
    /// ([O191](../../../../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// A walk reads it with `try_next` alone, so a page the cache does not hold ends it, and it reads
    /// nothing of the device.
    ///
    /// # Arguments
    ///
    /// * `ranges` - The tablets' ranges, each inclusive
    #[must_use]
    pub fn scan_look_on(&self, ranges: Vec<(u64, u64)>) -> Scan {
        let began = Instant::now();
        // its cursors read through the scans' cache, as far as its last key at most
        let ranges = normalize(ranges);
        let to = ranges.last().map_or(0, |(_, high)| *high);
        self.scan_ahead_from(began, ScanRanges::Many(ranges), Some((to, None)), false)
    }

    /// The live chains of one key range in key order, as the index stands now
    ///
    /// A walk page's view of its range, taken on its shard's loop: the range is held inline and,
    /// once its thread has a delta copy kept from an earlier scan with room, the start asks the
    /// allocator for nothing
    /// ([O154](../../../../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop)).
    ///
    /// # Arguments
    ///
    /// * `low` - The range's first key
    /// * `high` - Its last key, inclusive
    #[must_use]
    pub fn scan_one(&self, low: u64, high: u64) -> Scan {
        let began = Instant::now();
        // a range that holds no key is no range, as `normalize` has it
        let ranges = if low <= high {
            ScanRanges::One(low, high)
        } else {
            ScanRanges::Many(Vec::new())
        };
        self.scan_from(began, ranges)
    }

    /// A scan's start: the delta's entries in its ranges copied and the runs taken
    ///
    /// # Arguments
    ///
    /// * `began` - When the scan was asked for
    /// * `ranges` - Its ranges, each inclusive, sorted and disjoint
    fn scan_from(&self, began: Instant, ranges: ScanRanges) -> Scan {
        self.scan_ahead_from(began, ranges, None, true)
    }

    /// A scan of some ranges as the index stands now, its cursors reading ahead through the scans'
    /// cache up to a last key, and past it through some tablets' pages, if one is given (item 392,
    /// O181)
    ///
    /// # Arguments
    ///
    /// * `began` - When the scan began, which its parts are timed from
    /// * `ranges` - The ranges
    /// * `ahead` - The last key whose every page a walk's cursors may read ahead to, and the tablets
    ///   whose pages alone they may read on through past it; none for no read ahead
    /// * `pooled` - Whether its copy of the delta may take a buffer its thread kept, which only a scan
    ///   its loop takes does (O191)
    fn scan_ahead_from(
        &self,
        began: Instant,
        ranges: ScanRanges,
        ahead: Option<(u64, Option<Arc<[u16]>>)>,
        pooled: bool,
    ) -> Scan {
        // a buffer its thread kept, or one of its own
        let room = |count: usize| {
            if pooled {
                DeltaCopy::with_room(count)
            } else {
                DeltaCopy::fresh(count)
            }
        };
        // each part of the scan's start timed by the wall, so a walk page's capture can say which
        // held its view (item 353): a read through the vDSO a part
        let delta = self.delta.borrow();
        let parts: &[(u64, u64)] = match &ranges {
            ScanRanges::One(low, high) => &[(*low, *high)][..],
            ScanRanges::Many(ranges) => ranges,
            ScanRanges::Points(_) => &[],
        };
        // counted first, so the copy has room for all of them before it fills: a walk page's view
        // takes it on its shard's loop, where every allocation is a draw on the allocator's slow
        // paths ([item 353](../../../../../../../docs/src/appendix/resolved/capture-allocations.md)),
        // and since O154 a buffer its thread kept takes them without one
        let copy = match &ranges {
            // a walk of named keys' points, each looked up alone (O197)
            ScanRanges::Points(points) => {
                let count = points.iter().filter(|key| delta.contains_key(key)).count();
                let mut copy = room(count);
                copy.entries.extend(
                    points
                        .iter()
                        .filter_map(|key| delta.get(key).map(|change| (*key, change.clone()))),
                );
                copy
            }
            ScanRanges::One(..) | ScanRanges::Many(_) => {
                let count: usize = parts.iter().map(|(low, high)| delta.range(*low..=*high).count()).sum();
                let mut copy = room(count);
                copy.entries.extend(
                    parts
                        .iter()
                        .flat_map(|(low, high)| delta.range(*low..=*high))
                        .map(|(key, change)| (*key, change.clone())),
                );
                copy
            }
        };
        drop(delta);
        let delta_entries = copy.entries.len();
        let copied = Instant::now();
        // then the runs as they stand, newest first, whose cursors its first read makes (O154)
        let runs = self.runs.borrow().clone();
        let run_count = runs.len();
        let taken = Instant::now();
        // a walk counts what it reads of the runs, and reads ahead only where the scans' cache holds
        // a page, since a read ahead it could not keep would be a read thrown away (item 392)
        let ahead = ahead.map(|(to, then)| {
            let cache = self.scan_cache.borrow().holds_a_page().then(|| self.scan_cache.clone());
            AheadStart { cache, to, then }
        });
        Scan {
            start: Some(ScanStart {
                delta: copy,
                runs,
                ranges,
                ahead,
            }),
            merge: None,
            ahead: None,
            delta_entries,
            runs: run_count,
            delta_ns: nanos_between(began, copied),
            runs_ns: nanos_between(copied, taken),
        }
    }

    /// The path the next run is written to, and its id
    fn next_run(&self) -> (u64, PathBuf) {
        let id = self.next_run.get();
        self.next_run.set(id + 1);
        (id, run_path(&self.dir, &self.shard, id))
    }

    /// Write the delta as a new run and take it out of the delta, naming the run in no manifest
    ///
    /// The run is part of the index in memory at once and of the map on disk only once a commit
    /// names it, so a crash before that leaves the intent log to replay what it holds. A rehome
    /// stages runs this way so its destination's map is committed once, at the step's end
    /// ([F47](../../../../../../../docs/src/features/local-rehome.md)).
    ///
    /// Since [O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)
    /// the run is installed first and what it holds taken out of the delta after, a step a batch.
    ///
    /// # Arguments
    ///
    /// * `footer` - The format the run's footer is written in
    #[instrument(name = "PagedIndex::stage", skip_all, err(Debug))]
    pub async fn stage(&self, footer: RunFooter) -> Result<(), ServerError> {
        // the delta as it is now, in key order, each change shared with the delta, taken a step a batch with its
        // borrow let go before each: a change made meanwhile behind the batches taken stays for the next stage, as
        // one made while the run is written does (O192)
        let mut changes: Vec<(u64, Rc<Change>)> = Vec::with_capacity(self.delta.borrow().len());
        loop {
            let from = changes.last().map_or(std::ops::Bound::Unbounded, |(key, _)| std::ops::Bound::Excluded(*key));
            let before = changes.len();
            changes.extend(
                self.delta
                    .borrow()
                    .range((from, std::ops::Bound::Unbounded))
                    .take(INDEX_STEP * 16)
                    .map(|(key, change)| (*key, change.clone())),
            );
            if changes.len() == before {
                break;
            }
            crate::server::steps::merge_step().await;
        }
        if changes.is_empty() {
            return Ok(());
        }
        // a removal shadows only an older run, and with none there is nothing for it to shadow
        let drop_removed = self.runs.borrow().is_empty();
        let (id, path) = self.next_run();
        let mut writer = RunWriter::create(path, id, changes.len(), self.conf.filter_bits).await?;
        // its writer created, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        for (at, (key, change)) in changes.iter().enumerate() {
            // a step a batch of entries written (O192)
            if at % INDEX_STEP == INDEX_STEP - 1 {
                crate::server::steps::merge_step().await;
            }
            if drop_removed && **change == Change::Removed {
                continue;
            }
            writer.push(*key, (**change).clone()).await?;
        }
        let run = writer.finish(footer).await?;
        // its run finished, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // installed first: from here a reader finds each change in the run, in the delta until it is taken out
        // below, or in both, the same change, and never in neither (O214)
        let mut runs: Vec<Rc<Run>> = Vec::with_capacity(self.runs.borrow().len() + 1);
        if let Some(run) = run {
            runs.push(Rc::new(run));
        }
        runs.extend(self.runs.borrow().iter().cloned());
        *self.runs.borrow_mut() = Rc::new(runs);
        // then taken out of the delta, in one loop where a measurement holds the commit as it was before O214
        if crate::server::faults::map_commit_steps_held() {
            let mut delta = self.delta.borrow_mut();
            for (key, change) in changes {
                self.take_out(&mut delta, key, &change);
            }
            return Ok(());
        }
        // and otherwise a step a batch, the delta's borrow let go before each and each entry's count dropped inside
        // its batch, where the 16,384 of a flush once held its shard for milliseconds a poll (O214)
        let mut changes = changes.into_iter();
        loop {
            let mut taken = 0;
            {
                let mut delta = self.delta.borrow_mut();
                for (key, change) in changes.by_ref().take(INDEX_STEP) {
                    self.take_out(&mut delta, key, &change);
                    taken += 1;
                }
            }
            if taken == 0 {
                break;
            }
            crate::server::steps::merge_step().await;
        }
        Ok(())
    }

    /// Take a change a run now holds out of the delta, if the delta still holds that change
    ///
    /// Only what was written leaves the delta: a change made since it was written, while the run was or between
    /// the steps that take it out, stays for the next flush (O214).
    ///
    /// # Arguments
    ///
    /// * `delta` - The delta, borrowed for this step
    /// * `key` - The partition key
    /// * `change` - The change the run holds for it
    fn take_out(&self, delta: &mut BTreeMap<u64, Rc<Change>>, key: u64, change: &Rc<Change>) {
        // a change the delta no longer holds was replaced, and stays
        if delta.get(&key) != Some(change) {
            return;
        }
        delta.remove(&key);
        // and its heap with it (O199)
        self.delta_heap
            .set(self.delta_heap.get().saturating_sub(heap_bytes(change)));
    }

    /// Merge two adjacent runs into one, the newer one's entry winning a key
    ///
    /// # Arguments
    ///
    /// * `newer` - The newer run
    /// * `older` - The run below it
    /// * `drop_removed` - Whether the merged run is the oldest, so its removals shadow nothing
    /// * `footer` - The format the merged run's footer is written in (O214)
    #[instrument(name = "PagedIndex::merge", skip_all, fields(newer = newer.entries, older = older.entries), err(Debug))]
    async fn merge(
        &self,
        newer: &Rc<Run>,
        older: &Rc<Run>,
        drop_removed: bool,
        footer: RunFooter,
    ) -> Result<Option<Run>, ServerError> {
        let (id, path) = self.next_run();
        // sized for every key of both, which is at most what it holds
        let keys = usize::try_from(newer.entries + older.entries).unwrap_or(usize::MAX);
        let mut writer = RunWriter::create(path, id, keys, self.conf.filter_bits).await?;
        // its writer created, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        let whole: Rc<[(u64, u64)]> = Rc::from([(0, u64::MAX)]);
        let mut merge = MergeCursor::new(vec![
            Source::Run(RunCursor::new(newer.clone(), whole.clone())),
            Source::Run(RunCursor::new(older.clone(), whole)),
        ]);
        let mut merged = 0usize;
        while let Some((key, change)) = merge.next().await? {
            // a step a batch of entries merged, a run of millions of them otherwise held its shard for milliseconds
            // a poll (O192)
            merged += 1;
            if merged % INDEX_STEP == 0 {
                crate::server::steps::merge_step().await;
            }
            if drop_removed && change == Change::Removed {
                continue;
            }
            writer.push(key, change).await?;
        }
        let merged = writer.finish(footer).await?;
        // its run finished and its writer let go, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // the cursors let go, and their buffers with them
        drop(merge);
        // its cursors let go, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        Ok(merged)
    }

    /// Flush the delta and merge the runs that are due, then commit a manifest naming them
    ///
    /// Merges run while the newest run times `merge_ratio` is at least the run below it. Each
    /// merged run replaces its two in memory at once; their files go only once a durable manifest
    /// no longer names them, so a crash anywhere in here leaves the last manifest's runs whole.
    ///
    /// # Arguments
    ///
    /// * `state` - What the map counts, as it stands, for the manifest
    /// * `footer` - The format every run it writes has its footer in (O214)
    #[instrument(name = "PagedIndex::commit", skip_all, err(Debug))]
    pub async fn commit(&self, state: MapState, footer: RunFooter) -> Result<(), ServerError> {
        // the delta first, as the newest run
        self.stage(footer).await?;
        // the delta staged, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // then merges, until the sizes are geometric again
        let ratio = self.conf.merge_ratio.max(2);
        let mut retired: Vec<Rc<Run>> = Vec::new();
        loop {
            let runs = self.runs.borrow().clone();
            if runs.len() < 2 || runs[0].entries.saturating_mul(ratio) < runs[1].entries {
                break;
            }
            let oldest = runs.len() == 2;
            let started = std::time::Instant::now();
            let merged = self.merge(&runs[0], &runs[1], oldest, footer).await?;
            // two runs merged, a mark for a measurement's timed poll (O214)
            crate::server::steps::mark_step();
            // a merge holds the compactor for as long as it takes, so a large one says so
            let entries = merged.as_ref().map_or(0, |run| run.entries);
            let removed = merged.as_ref().map_or(0, |run| run.removed);
            let millis = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            if entries >= LARGE_MERGE {
                event!(Level::INFO, msg = "merged two archive map runs", shard = %self.shard, newer = runs[0].entries, older = runs[1].entries, entries, removed, millis);
            } else {
                event!(Level::DEBUG, msg = "merged two archive map runs", shard = %self.shard, newer = runs[0].entries, older = runs[1].entries, entries, removed, millis);
            }
            // the merged run in place of the two, with nothing awaited between
            let mut next: Vec<Rc<Run>> = Vec::with_capacity(runs.len() - 1);
            if let Some(merged) = merged {
                next.push(Rc::new(merged));
            }
            next.extend(runs[2..].iter().cloned());
            *self.runs.borrow_mut() = Rc::new(next);
            retired.push(runs[0].clone());
            retired.push(runs[1].clone());
        }
        // the manifest naming the runs as they stand
        let manifest = Manifest {
            runs: self.runs.borrow().iter().map(|run| run.id).collect(),
            next_run: self.next_run.get(),
            state,
        };
        manifest.save(&self.manifest_path, &self.temp_path).await?;
        // the manifest saved, a mark for a measurement's timed poll (O214)
        crate::server::steps::mark_step();
        // no durable manifest names a retired run now, so its file goes; a lookup still reading
        // it holds its handle, which outlives the unlink
        for run in retired {
            self.cache.borrow_mut().forget(run.id);
            self.scan_cache.borrow_mut().forget(run.id);
            // its pages forgotten, a mark for a measurement's timed poll (O214)
            crate::server::steps::mark_step();
            glommio::io::remove(&run.path).await?;
            // its file removed, a mark for a measurement's timed poll (O214)
            crate::server::steps::mark_step();
            if let Ok(run) = Rc::try_unwrap(run) {
                run.close().await?;
                // it closed and let go, a mark for a measurement's timed poll (O214)
                crate::server::steps::mark_step();
            }
        }
        Ok(())
    }

    /// The bytes the index holds in memory: the delta, every run's directory and filter, the cache
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        // a delta entry is its key and change in a B-tree node, and its pieces and fragments on
        // the heap, which every change to the delta keeps a count of (O199)
        let delta = self.delta.borrow();
        // and since O154 the change behind its `Rc`, with the `Rc`'s two counts
        let per_entry = std::mem::size_of::<(u64, Rc<Change>)>()
            + 16
            + std::mem::size_of::<Change>()
            + 2 * std::mem::size_of::<usize>();
        let fragments = self.delta_heap.get();
        let runs: usize = self
            .runs
            .borrow()
            .iter()
            .map(|run| run.resident_bytes())
            .sum();
        delta.len() * per_entry + fragments + runs + self.cache.borrow().bytes() + self.scan_cache.borrow().bytes()
    }

    /// The heap the delta's chains hold, counted by one pass over the delta
    ///
    /// What the count every change keeps has to equal, for a test that it never drifts.
    #[cfg(test)]
    fn delta_heap_by_pass(&self) -> usize {
        self.delta.borrow().values().map(|change| heap_bytes(change)).sum()
    }

    /// How many pages are cached
    #[must_use]
    pub fn cached_pages(&self) -> usize {
        self.cache.borrow().len()
    }

    /// How many pages the walks' read ahead keeps in the scans' cache (item 392)
    #[must_use]
    pub fn scan_cached_pages(&self) -> usize {
        self.scan_cache.borrow().len()
    }

    /// Close every run's handle
    pub async fn close(&self) -> Result<(), ServerError> {
        // the runs are let go, each closed if nothing else still holds it
        let runs = std::mem::take(&mut *self.runs.borrow_mut());
        if let Ok(runs) = Rc::try_unwrap(runs) {
            for run in runs {
                if let Ok(run) = Rc::try_unwrap(run) {
                    run.close().await?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use glommio::LocalExecutor;
    use std::collections::{BTreeMap, HashMap};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use tempfile::TempDir;
    use uuid::Uuid;

    use super::manifest::MapState;
    use super::{Change, PagedIndex, Probe, RunFooter};
    use crate::server::errors::ShoalError;
    use crate::server::tables::storage::fs::conf::ArchiveMapConf;
    use crate::server::tables::storage::fs::map::{ArchiveEntry, ChainEntry};
    use crate::server::ServerError;
    use crate::shared::placement::tablet_range;

    /// Create a temp dir on a filesystem that supports direct IO
    ///
    /// `TempDir::new` uses `/tmp`, which is usually tmpfs, and glommio silently
    /// disables O_DIRECT there.
    fn test_dir() -> TempDir {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/shoal-test-tmp");
        std::fs::create_dir_all(&base).expect("Failed to create test tmp dir");
        TempDir::new_in(&base).expect("Failed to create temp dir")
    }

    /// Open an index under a directory, its maps and temp directories made
    ///
    /// # Arguments
    ///
    /// * `dir` - The directory
    /// * `conf` - The map's settings
    async fn open(dir: &Path, conf: &ArchiveMapConf) -> PagedIndex {
        let maps = dir.join("maps");
        let temp = maps.join("temp");
        std::fs::create_dir_all(&temp).expect("dirs");
        PagedIndex::open(&maps, &temp, "Shard-0", conf)
            .await
            .expect("an index")
            .0
    }

    /// A chain of one record for a key, somewhere in an archive
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `archive` - The archive
    /// * `offset` - Where its record is
    fn chain(key: u64, archive: Uuid, offset: u64) -> ChainEntry {
        ChainEntry::single(ArchiveEntry {
            key,
            archive,
            offset,
            size: 100,
        })
    }

    /// Spread a counter over the key space the way partition keys are
    ///
    /// # Arguments
    ///
    /// * `at` - The counter
    fn key(at: u64) -> u64 {
        super::bloom::mix(at)
    }

    /// Commit one run of partitions to an index, and return their keys in key order
    ///
    /// # Arguments
    ///
    /// * `index` - The index
    /// * `counters` - The counters the partitions' keys are spread from
    async fn one_run(index: &PagedIndex, counters: std::ops::Range<u64>) -> Vec<u64> {
        let archive = Uuid::new_v4();
        for at in counters.clone() {
            index.apply(key(at), Change::Set(chain(key(at), archive, at)));
        }
        index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
        let mut keys: Vec<u64> = counters.map(key).collect();
        keys.sort_unstable();
        keys
    }

    /// Walk some keys in pages of fifty, each page's view ending where it ends and the next beginning
    /// after it, its cursors reading ahead to `to`, through a reader of the map's runs
    ///
    /// Returns how many partitions the pages handed out, and what their cursors read of the device
    /// and took from the scans' cache: reads, bytes, pages.
    ///
    /// # Arguments
    ///
    /// * `index` - The index
    /// * `keys` - The keys, in key order
    /// * `to` - The last key the walk will ask for
    /// * `reads` - What each read of the device waits for and holds
    async fn walk<R: super::RunReads>(index: &PagedIndex, keys: &[u64], to: u64, reads: &mut R) -> (usize, u64, u64, u64) {
        let (mut walked, mut device, mut bytes, mut cached) = (0usize, 0u64, 0u64, 0u64);
        for page in keys.chunks(50) {
            let (low, high) = (page[0], page[page.len() - 1]);
            let mut scan = index.scan_walk(low, high, to, None);
            while let Some((found, _)) = scan.next_with(reads).await.expect("a read") {
                assert!(found >= low && found <= high, "{found} outside {low}..={high}");
                walked += 1;
            }
            if let Some(counts) = scan.reads() {
                device += counts.reads.get();
                bytes += counts.bytes.get();
                cached += counts.cached.get();
            }
        }
        (walked, device, bytes, cached)
    }

    /// A reader of the map's runs that counts what it admits, or refuses every read
    #[derive(Default)]
    struct Counting {
        /// The bytes of each read admitted
        admitted: Vec<u64>,
        /// How many reads were done
        done: u64,
        /// Whether every read is refused
        refuse: bool,
    }

    impl super::RunReads for Counting {
        /// Count a read, or refuse it
        ///
        /// # Arguments
        ///
        /// * `bytes` - What the read reads
        async fn admit(&mut self, bytes: u64) -> Result<(), ServerError> {
            if self.refuse {
                return Err(ServerError::GlommioGeneric("the read was refused".into()));
            }
            self.admitted.push(bytes);
            Ok(())
        }

        /// Count a read done
        ///
        /// # Arguments
        ///
        /// * `_bytes` - What it read
        fn done(&mut self, _bytes: u64) {
            self.done += 1;
        }
    }

    /// The heap the delta's chains hold, kept by every change to the delta, equals a pass over it
    /// ([O199](../../../../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop))
    ///
    /// A tick's replication report walked every delta entry for its pieces' and fragments'
    /// capacities, up to 16,384 a table; the count is now kept as the delta changes. It holds
    /// through sets of chains of every length, a longer chain set over a shorter, a removal over a
    /// chain and a chain over a removal, a commit that takes everything it wrote off, and sets
    /// after it.
    #[test]
    fn the_delta_heap_kept_by_every_change_equals_a_pass() {
        LocalExecutor::default().run(async {
            let dir = test_dir();
            let index = open(dir.path(), &ArchiveMapConf::builder()).await;
            let archive = Uuid::new_v4();
            // a chain with so many pieces and fragments, its fragments' room larger than they are
            let long = |at: u64, pieces: u64, fragments: u64| {
                let mut long = chain(key(at), archive, at);
                long.pieces = (0..pieces).map(|n| chain(key(at), archive, n * 128).base).collect();
                long.fragments = Vec::with_capacity(usize::try_from(fragments).unwrap() + 3);
                long.fragments
                    .extend((0..fragments).map(|n| chain(key(at), archive, 9_000 + n * 128).base));
                long
            };
            let check = |what: &str| {
                assert_eq!(index.delta_heap.get(), index.delta_heap_by_pass(), "after {what}");
            };
            assert_eq!(index.delta_heap.get(), 0, "an empty delta holds nothing");
            // chains of every length, a single record's among them
            for at in 0..200u64 {
                index.apply(key(at), Change::Set(long(at, at % 4, at % 3)));
            }
            check("sets");
            assert!(index.delta_heap.get() > 0, "no chain held a piece");
            // a longer chain over one, a removal over a chain, and a chain over the removal
            index.apply(key(5), Change::Set(long(5, 9, 9)));
            index.apply(key(6), Change::Removed);
            check("a removal over a chain");
            index.apply(key(6), Change::Set(long(6, 2, 7)));
            index.apply(key(7), Change::Removed);
            check("replacements");
            // a commit writes the delta to a run and takes what it wrote off
            index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            check("a commit");
            assert_eq!(index.delta_heap.get(), 0, "a committed delta still held its chains");
            // and a change after it is counted again
            index.apply(key(1), Change::Set(long(1, 3, 3)));
            index.apply(key(2), Change::Set(long(2, 0, 0)));
            check("sets after the commit");
        });
    }

    /// A walk's view stepped with no await where its cursors have the next entry at hand hands out what
    /// the awaited view does, in the same order, across runs and a delta that overwrite and remove each
    /// other's keys, and never reads the device itself: every read is the awaited step's
    /// ([O189](../../../../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    #[test]
    fn a_view_stepped_with_no_await_hands_out_what_the_awaited_one_does() {
        LocalExecutor::default().run(async {
            let dir = test_dir();
            let index = open(dir.path(), &ArchiveMapConf::builder()).await;
            // an older run of 6,000 keys, a newer one moving every third and removing every fifth, and
            // a delta over both moving every seventh and removing every eleventh
            let keys = one_run(&index, 0..6_000).await;
            let newer = Uuid::new_v4();
            for at in (0..6_000u64).step_by(3) {
                index.apply(key(at), Change::Set(chain(key(at), newer, at)));
            }
            for at in (0..6_000u64).step_by(5) {
                index.apply(key(at), Change::Removed);
            }
            index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            let delta = Uuid::new_v4();
            for at in (0..6_000u64).step_by(7) {
                index.apply(key(at), Change::Set(chain(key(at), delta, at)));
            }
            for at in (0..6_000u64).step_by(11) {
                index.apply(key(at), Change::Removed);
            }
            // what the awaited view hands out of the whole range
            let (low, high) = (keys[0], keys[keys.len() - 1]);
            let mut awaited = index.scan(vec![(low, high)]);
            let mut expected = Vec::new();
            while let Some(found) = awaited.next_with(&mut super::Unpaced).await.expect("a read") {
                expected.push(found);
            }
            // a walk of the same keys in pages of fifty, each page's view reading ahead to the last
            // key and stepped with no await wherever it can be
            let (mut handed, mut at_hand, mut awaited_steps) = (Vec::new(), 0usize, 0usize);
            for page in keys.chunks(50) {
                let mut scan = index.scan_walk(page[0], page[page.len() - 1], high, None);
                loop {
                    // a step with no await reads nothing of the device
                    let reads_before = scan.reads().map(|counts| counts.reads.get());
                    let next = match scan.try_next() {
                        Some(next) => {
                            assert_eq!(scan.reads().map(|counts| counts.reads.get()), reads_before);
                            at_hand += 1;
                            next
                        }
                        None => {
                            awaited_steps += 1;
                            scan.next_with(&mut super::Unpaced).await.expect("a read")
                        }
                    };
                    match next {
                        Some(found) => handed.push(found),
                        None => break,
                    }
                }
            }
            // the same partitions and chains in the same order, most of them taken with no await
            assert_eq!(handed.len(), expected.len());
            assert!(handed == expected, "the walk's partitions differ from the awaited view's");
            assert!(at_hand > awaited_steps * 4, "{at_hand} steps with no await, {awaited_steps} awaited");
            index.close().await.expect("a close");
        });
    }

    /// A walk's cursors read ahead no further than the last key its walk goes to, and keep nothing
    /// past it: a walk over the first quarter of a run reads about a quarter of its pages
    /// ([item 392](../../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    #[test]
    fn a_walks_read_ahead_reads_no_further_than_its_walk_goes() {
        LocalExecutor::default().run(async {
            let dir = test_dir();
            let index = open(dir.path(), &ArchiveMapConf::builder()).await;
            let keys = one_run(&index, 0..6_000).await;
            let pages = index.run_pages();
            // a walk of the first 1,500 keys, its last the last it will ask for
            let to = keys[1_499];
            let (walked, reads, bytes, cached) = walk(&index, &keys[..1_500], to, &mut super::Unpaced).await;
            assert_eq!(walked, 1_500);
            // no more read than the pages its keys lie on, and two at its ends
            let bound = (pages * 1_500 / 6_000 + 2) * super::page::PAGE_SIZE as u64;
            assert!(bytes <= bound, "{bytes} bytes read in {reads} reads of a run of {pages} pages, at most {bound}");
            assert!(index.scan_cached_pages() as u64 * super::page::PAGE_SIZE as u64 <= bound);
            assert!(cached > 0, "no page was taken from the scans' cache");
            index.close().await.expect("a close");
        });
    }

    /// Commit one run of keys in each of some tablets, and return how many it holds
    ///
    /// # Arguments
    ///
    /// * `index` - The index
    /// * `tablets` - The tablets
    /// * `each` - How many keys each holds
    async fn tablets_run(index: &PagedIndex, tablets: std::ops::Range<u16>, each: u64) -> usize {
        let archive = Uuid::new_v4();
        let mut keys = std::collections::BTreeSet::new();
        for tablet in tablets {
            // spread below the tablet's own bits
            let (low, _) = tablet_range(tablet);
            for at in 0..each {
                let found = low | (key(u64::from(tablet) * each + at) >> 12);
                index.apply(found, Change::Set(chain(found, archive, at)));
                keys.insert(found);
            }
        }
        index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
        keys.len()
    }

    /// Walk some tablets one walk page each, a scan's: each page's view its tablet's whole range, its
    /// cursors reading ahead to its last key and on through the tablets its page names
    ///
    /// Returns how many partitions the pages handed out, and what their cursors read of the device: reads
    /// and bytes.
    ///
    /// # Arguments
    ///
    /// * `index` - The index
    /// * `tablets` - The tablets, ascending, as a page reads them
    /// * `then` - The tablets their page names, none for walks of one tablet each
    async fn walk_tablets(index: &PagedIndex, tablets: &[u16], then: Option<Arc<[u16]>>) -> (usize, u64, u64) {
        let (mut walked, mut device, mut bytes) = (0usize, 0u64, 0u64);
        for tablet in tablets {
            // a view of its whole range, reading ahead to its last key
            let (low, high) = tablet_range(*tablet);
            let mut scan = index.scan_walk(low, high, high, then.clone());
            while let Some((found, _)) = scan.next_with(&mut super::Unpaced).await.expect("a read") {
                assert!(found >= low && found <= high, "{found:016x} outside tablet {tablet}");
                walked += 1;
            }
            if let Some(counts) = scan.reads() {
                device += counts.reads.get();
                bytes += counts.bytes.get();
            }
        }
        (walked, device, bytes)
    }

    /// A scan's walk reads its map ahead past its own tablet only through the pages of the tablets its page
    /// names: alone where they lie past one read, through the few between them where they lie within one,
    /// never past the last of them, and sixteen pages a read where its page names every tablet
    /// ([O181](../../../../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
    #[test]
    fn a_walks_read_ahead_reads_only_its_own_tablets_pages() {
        LocalExecutor::default().run(async {
            let page = super::page::PAGE_SIZE as u64;
            // a fresh index of sixty four tablets of 300 keys each, about two pages a tablet
            let indexes = || async {
                let dir = test_dir();
                let index = open(dir.path(), &ArchiveMapConf::builder()).await;
                assert_eq!(tablets_run(&index, 0..64, 300).await, 64 * 300);
                (dir, index)
            };
            // the first and one past the last page a tablet's keys lie on in an index's one run
            let pages_of = |index: &PagedIndex, tablet: u16| {
                let run = index.runs.borrow()[0].clone();
                let (low, high) = tablet_range(tablet);
                let first = run.page_for(low).unwrap_or(0);
                let end = run.page_for(high).map_or(run.pages(), |at| at + 1);
                (u64::from(first), u64::from(end))
            };
            // every sixteenth tablet, each more than one read's sixteen pages past the one before: each read
            // alone, of its own pages and no more
            let (_dir, index) = indexes().await;
            let far: Vec<u16> = (0..64).step_by(16).collect();
            let (walked, reads, bytes) = walk_tablets(&index, &far, Some(far.clone().into())).await;
            assert_eq!(walked, far.len() * 300);
            let own: u64 = far.iter().map(|tablet| pages_of(&index, *tablet)).map(|(first, end)| end - first).sum();
            assert!(bytes <= own * page, "{bytes} bytes in {reads} reads, where its tablets lie on {own} pages");
            index.close().await.expect("a close");
            // every fourth tablet, within a read of each other: a read runs on through the few pages between
            // them, never past the last
            let (_dir, index) = indexes().await;
            let near: Vec<u16> = (0..64).step_by(4).collect();
            let (walked, reads, bytes) = walk_tablets(&index, &near, Some(near.clone().into())).await;
            assert_eq!(walked, near.len() * 300);
            let (_, last) = pages_of(&index, 60);
            assert!(bytes <= last * page, "{bytes} bytes in {reads} reads, past the last tablet's page {last}");
            assert!((reads as usize) < near.len(), "{reads} reads for {} tablets within a read of each other", near.len());
            index.close().await.expect("a close");
            // the same tablets walked one alone each, as an admin walk asks: each its own pages alone
            let (_dir, index) = indexes().await;
            let (walked, reads, bytes) = walk_tablets(&index, &near, None).await;
            assert_eq!(walked, near.len() * 300);
            let own: u64 = near.iter().map(|tablet| pages_of(&index, *tablet)).map(|(first, end)| end - first).sum();
            assert!(bytes <= own * page, "{bytes} bytes in {reads} reads, where its tablets lie on {own} pages");
            index.close().await.expect("a close");
            // every tablet, as a page over all of an executor's: sixteen pages a read, each page read once
            let (_dir, index) = indexes().await;
            let every: Vec<u16> = (0..64).collect();
            let (walked, reads, bytes) = walk_tablets(&index, &every, Some(every.clone().into())).await;
            assert_eq!(walked, every.len() * 300);
            let pages = index.run_pages();
            assert!(bytes <= pages * page, "{bytes} bytes in {reads} reads of a run of {pages} pages");
            assert!(reads <= pages.div_ceil(16) + 1, "{reads} reads of a run of {pages} pages");
            index.close().await.expect("a close");
        });
    }

    /// A walk's read ahead keeps its pages apart from the point lookups' cache, which holds what it
    /// held and answers its lookups without a read after a walk of the whole map (item 392)
    #[test]
    fn a_walks_read_ahead_leaves_the_point_lookups_cache() {
        LocalExecutor::default().run(async {
            let dir = test_dir();
            let index = open(dir.path(), &ArchiveMapConf::builder()).await;
            let keys = one_run(&index, 0..6_000).await;
            // some lookups, whose pages the lookups' cache keeps
            for found in keys.iter().step_by(300) {
                assert!(index.lookup(*found).await.expect("a lookup").is_some());
            }
            let (cached_before, read_before) = (index.cached_pages(), index.page_reads.get());
            assert!(cached_before > 0);
            // a walk of the whole map
            let (walked, _, _, _) = walk(&index, &keys, u64::MAX, &mut super::Unpaced).await;
            assert_eq!(walked, 6_000);
            assert!(index.scan_cached_pages() > 0);
            // the lookups' cache is as it was, and its lookups read nothing again
            assert_eq!(index.cached_pages(), cached_before);
            for found in keys.iter().step_by(300) {
                assert!(index.lookup(*found).await.expect("a lookup").is_some());
            }
            assert_eq!(index.page_reads.get(), read_before);
            index.close().await.expect("a close");
        });
    }

    /// A run a merge retires leaves the scans' cache with it, so its pages are never kept past it
    /// (item 392)
    #[test]
    fn a_merged_away_run_leaves_the_scans_cache() {
        LocalExecutor::default().run(async {
            let dir = test_dir();
            let index = open(dir.path(), &ArchiveMapConf::builder().merge_ratio(2)).await;
            let keys = one_run(&index, 0..3_000).await;
            let (walked, _, _, _) = walk(&index, &keys, u64::MAX, &mut super::Unpaced).await;
            assert_eq!(walked, 3_000);
            assert!(index.scan_cached_pages() > 0);
            // a second run as large, which a ratio of two merges into the first
            one_run(&index, 3_000..6_000).await;
            assert_eq!(index.run_count(), 1);
            assert_eq!(index.scan_cached_pages(), 0, "a retired run's pages were kept");
            index.close().await.expect("a close");
        });
    }

    /// Every read a walk's cursors make of the device is admitted by its reader first and let go
    /// once done, a page taken from the scans' cache asks nothing, and a read its reader refuses is
    /// never made (item 392)
    #[test]
    fn a_walks_reads_of_the_device_are_admitted_by_its_reader() {
        LocalExecutor::default().run(async {
            let dir = test_dir();
            let index = open(dir.path(), &ArchiveMapConf::builder()).await;
            let keys = one_run(&index, 0..6_000).await;
            let mut counting = Counting::default();
            let (walked, reads, bytes, cached) = walk(&index, &keys, u64::MAX, &mut counting).await;
            assert_eq!(walked, 6_000);
            // a read admitted and done for each read made, its bytes the reads' bytes
            assert_eq!(counting.admitted.len() as u64, reads);
            assert_eq!(counting.done, reads);
            assert_eq!(counting.admitted.iter().sum::<u64>(), bytes);
            assert!(cached > reads, "{cached} pages from the cache beside {reads} reads");
            // and a reader that refuses has its walk refused, the device read not at all
            let other_dir = test_dir();
            let other = open(other_dir.path(), &ArchiveMapConf::builder()).await;
            let other_keys = one_run(&other, 0..6_000).await;
            let mut refusing = Counting {
                refuse: true,
                ..Counting::default()
            };
            let mut scan = other.scan_walk(other_keys[0], other_keys[49], u64::MAX, None);
            assert!(scan.next_with(&mut refusing).await.is_err());
            assert_eq!((other.run_reads(), refusing.done), (0, 0));
            index.close().await.expect("a close");
            other.close().await.expect("a close");
        });
    }

    /// With no room for a page in the scans' cache there is no read ahead, and every page of a walk
    /// reads its own range, as before item 392, its reads still counted
    #[test]
    fn no_room_for_the_scans_cache_reads_nothing_ahead() {
        LocalExecutor::default().run(async {
            let dir = test_dir();
            let index = open(dir.path(), &ArchiveMapConf::builder().scan_cache_bytes(0)).await;
            let keys = one_run(&index, 0..6_000).await;
            let before = index.run_reads();
            let (walked, counted, _, cached) = walk(&index, &keys, u64::MAX, &mut super::Unpaced).await;
            assert_eq!(walked, 6_000);
            // a read a page, every one counted, and nothing kept
            let reads = index.run_reads() - before;
            assert!(reads >= 120, "{reads} reads");
            assert_eq!((counted, cached, index.scan_cached_pages()), (reads, 0, 0));
            index.close().await.expect("a close");
        });
    }

    /// A walk's pages read each page of the map's runs from the device once, sixteen at a time, however
    /// many walk pages each index page holds the keys of: every page read its range's index pages and
    /// the next read its boundary page again, a few hundred small reads a second beside a scan of
    /// resident rows that lengthened the intent logs' fdatasyncs
    /// ([item 392](../../../../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    #[test]
    fn a_walks_pages_read_each_index_page_once() {
        LocalExecutor::default().run(async {
            let conf = ArchiveMapConf::builder();
            let dir = test_dir();
            let index = open(dir.path(), &conf).await;
            let archive = Uuid::new_v4();
            // one run of 6,000 partitions, about forty index pages
            for at in 0..6_000 {
                index.apply(key(at), Change::Set(chain(key(at), archive, at)));
            }
            index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            assert_eq!(index.run_count(), 1);
            let pages = index.run_pages();
            // a walk of the whole key space in pages of fifty partitions, each page's view ending
            // where the page ends and the next beginning after it, as a scan's stream asks them
            let mut keys: Vec<u64> = (0..6_000).map(key).collect();
            keys.sort_unstable();
            let before = index.run_reads();
            let mut walked = 0usize;
            for page in keys.chunks(50) {
                let (low, high) = (page[0], page[page.len() - 1]);
                let mut scan = index.scan_walk(low, high, u64::MAX, None);
                while let Some((found, _)) = scan.next().await.expect("a read") {
                    assert!(found >= low && found <= high, "{found} outside {low}..={high}");
                    walked += 1;
                }
            }
            assert_eq!(walked, 6_000);
            // each of the run's pages read once, sixteen at a time, and the first page's read once more
            let reads = index.run_reads() - before;
            let bound = pages.div_ceil(16) + 2;
            assert!(
                reads <= bound,
                "{reads} reads of the run's {pages} pages by {} walk pages, at most {bound}",
                keys.len() / 50
            );
            index.close().await.expect("a close");
        });
    }

    /// A scan of named points hands out exactly the live chains of those keys, ascending, the delta's over
    /// the runs', and reads only the pages of a run that hold them, a page a read and nothing ahead of it,
    /// each read admitted by its reader
    /// ([O197](../../../../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    #[test]
    fn a_scan_of_points_hands_out_exactly_their_chains() {
        LocalExecutor::default().run(async {
            let dir = test_dir();
            let index = open(dir.path(), &ArchiveMapConf::builder()).await;
            let keys = one_run(&index, 0..6_000).await;
            let pages = index.run_pages();
            // in the delta: one of the run's keys removed, another set anew, and a key the run never held
            let archive = Uuid::new_v4();
            let (removed, changed, added) = (keys[100], keys[200], key(10_000));
            index.apply(removed, Change::Removed);
            index.apply(changed, Change::Set(chain(changed, archive, 1)));
            index.apply(added, Change::Set(chain(added, archive, 2)));
            // ten of the run's keys spread over it, the delta's three, and two keys nothing holds
            let mut points: Vec<u64> = keys.iter().step_by(600).copied().collect();
            points.extend([removed, changed, added, key(20_000), key(20_001)]);
            points.sort_unstable();
            points.dedup();
            let before = index.run_reads();
            let mut counting = Counting::default();
            let mut scan = index.scan_points(points.clone().into());
            let mut found = Vec::new();
            while let Some((at, chain)) = scan.next_with(&mut counting).await.expect("a read") {
                // the delta's chain over the run's
                if at == changed {
                    assert_eq!(chain.base.offset, 1);
                }
                found.push(at);
            }
            let held = |at: &u64| *at == added || (*at != removed && keys.binary_search(at).is_ok());
            let want: Vec<u64> = points.iter().copied().filter(held).collect();
            assert_eq!(found, want);
            // a read a page holding a point at most, each admitted and a page long, and none read ahead
            let reads = index.run_reads() - before;
            assert!(reads <= points.len() as u64 && reads < pages, "{reads} reads for {} points of {pages} pages", points.len());
            assert_eq!(counting.admitted.len() as u64, reads);
            assert!(counting.admitted.iter().all(|bytes| *bytes == super::page::PAGE_SIZE as u64), "{:?}", counting.admitted);
            // and a points scan's start, which a capture's view takes on its shard's loop, asks the allocator for
            // nothing once its thread has scanned before, its points shared with the walk that names them
            let points: std::sync::Arc<[u64]> = points.into();
            drop(crate::server::alloc_count::allocations_of(|| index.scan_points(points.clone())));
            let (scan, made) = crate::server::alloc_count::allocations_of(|| index.scan_points(points.clone()));
            drop(scan);
            assert_eq!(made, 0, "a points scan's start made {made} allocations");
            index.close().await.expect("a close");
        });
    }

    /// A scan's start asks the allocator for nothing once its thread has scanned before, whatever the
    /// runs it takes and the delta entries it copies, chains of pieces and fragments among them, so a
    /// capture's view on its shard's loop draws on it not at all
    /// ([item 353](../../../../../../../docs/src/appendix/resolved/capture-allocations.md),
    /// [O154](../../../../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop))
    #[test]
    fn a_scans_start_allocates_alike_whatever_its_runs_and_entries() {
        LocalExecutor::default().run(async {
            let conf = ArchiveMapConf::builder().merge_ratio(2);
            let archive = Uuid::new_v4();
            // an index of one run and two delta entries
            let small_dir = test_dir();
            let small = open(small_dir.path(), &conf).await;
            for at in 0..100 {
                small.apply(key(at), Change::Set(chain(key(at), archive, at)));
            }
            small.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            for at in 1_000..1_002 {
                small.apply(key(at), Change::Set(chain(key(at), archive, at)));
            }
            // and one of four runs, each a fifth of the one before so a ratio of two keeps them
            // apart, and 200 delta entries, each a chain of a piece and a fragment
            let large_dir = test_dir();
            let large = open(large_dir.path(), &conf).await;
            for (first, last) in [(0u64, 2_000u64), (2_000, 2_400), (2_400, 2_480), (2_480, 2_496)] {
                for at in first..last {
                    large.apply(key(at), Change::Set(chain(key(at), archive, at)));
                }
                large.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            }
            for at in 10_000..10_200 {
                let mut chained = chain(key(at), archive, at);
                chained.pieces.push(ArchiveEntry { key: key(at), archive, offset: at + 1, size: 100 });
                chained.fragments.push(ArchiveEntry { key: key(at), archive, offset: at + 2, size: 100 });
                large.apply(key(at), Change::Set(chained));
            }
            assert_eq!((small.run_count(), large.run_count()), (1, 4));
            // a thread's first scans make the copies it then keeps, one for each scan it holds at
            // once, which is two here as a shard holds a page or two of each class at once
            let (first, first_made) = crate::server::alloc_count::allocations_of(|| large.scan_one(0, u64::MAX));
            let (second, second_made) = crate::server::alloc_count::allocations_of(|| large.scan_one(0, u64::MAX));
            assert!(first_made <= 1 && second_made <= 1, "a first scan's start made {first_made} allocations");
            drop((first, second));
            // a scan of the whole key space of each
            let (small_scan, small_made) = crate::server::alloc_count::allocations_of(|| small.scan_one(0, u64::MAX));
            let (large_scan, large_made) = crate::server::alloc_count::allocations_of(|| large.scan_one(0, u64::MAX));
            assert_eq!((small_scan.runs(), small_scan.delta_entries()), (1, 2));
            assert_eq!((large_scan.runs(), large_scan.delta_entries()), (4, 200));
            assert_eq!(
                (small_made, large_made),
                (0, 0),
                "a scan of 1 run and 2 entries made {small_made} allocations, of 4 runs and 200 chains {large_made}"
            );
            // and what each hands out is what each holds, its cursors made at its first read
            let mut large_scan = large_scan;
            let mut handed = 0usize;
            let mut chained = 0usize;
            while let Some((_, chain)) = large_scan.next().await.expect("a read") {
                handed += 1;
                chained += usize::from(!chain.pieces.is_empty() && !chain.fragments.is_empty());
            }
            assert_eq!((handed, chained), (2_696, 200));
            drop((small_scan, large_scan));
            small.close().await.expect("a close");
            large.close().await.expect("a close");
        });
    }

    /// An ended scan's delta copy is kept by its thread, emptied, up to a few and only while it holds
    /// room for no more than a kept copy does; a copy larger than that is made fresh and leaves the
    /// kept ones (O154)
    #[test]
    fn an_ended_scans_delta_copy_is_kept_within_its_bounds() {
        use super::{DeltaCopy, DELTA_POOL, DELTA_POOL_BUFFERS, DELTA_POOL_ENTRIES};
        let kept = || DELTA_POOL.with(|pool| pool.borrow().len());
        assert_eq!(kept(), 0, "a fresh thread keeps nothing");
        // a copy of nothing takes no buffer and keeps none
        drop(DeltaCopy::with_room(0));
        assert_eq!(kept(), 0);
        // a copy holding an entry when its scan ends is kept, emptied
        let mut one = DeltaCopy::with_room(4);
        one.entries.push_back((1, std::rc::Rc::new(Change::Removed)));
        drop(one);
        assert_eq!(kept(), 1);
        assert!(DELTA_POOL.with(|pool| pool.borrow().iter().all(std::collections::VecDeque::is_empty)));
        // one larger than a kept copy is made fresh and let go, the kept one left where it is
        let large = DeltaCopy::with_room(DELTA_POOL_ENTRIES + 1);
        assert_eq!(kept(), 1, "a large copy took a kept one");
        drop(large);
        assert_eq!(kept(), 1, "a copy past its bound was kept");
        // and no more than a few are kept
        let many: Vec<DeltaCopy> = (0..DELTA_POOL_BUFFERS + 2).map(|_| DeltaCopy::with_room(8)).collect();
        drop(many);
        assert_eq!(kept(), DELTA_POOL_BUFFERS);
    }

    /// A scan counts the delta's entries it copied in its ranges and the runs it took a cursor over,
    /// and times each by the wall, the copy of a delta of many entries taking longer than the copy of
    /// none ([item 353](../../../../../../../docs/src/appendix/resolved/capture-allocations.md))
    #[test]
    fn a_scan_counts_and_times_what_its_view_took() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = ArchiveMapConf::builder().merge_ratio(2);
            let index = open(temp_dir.path(), &conf).await;
            let archive = Uuid::new_v4();
            // nothing yet: a scan copies nothing and takes no run
            let empty = index.scan(vec![(0, u64::MAX)]);
            assert_eq!((empty.delta_entries(), empty.runs()), (0, 0));
            // two runs, each committed alone, the second a tenth of the first so a ratio of two
            // leaves them apart, then a delta of 10,000 entries
            for (first, last) in [(0u64, 1_000u64), (1_000, 1_100)] {
                for at in first..last {
                    index.apply(key(at), Change::Set(chain(key(at), archive, at)));
                }
                index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            }
            assert_eq!(index.run_count(), 2);
            for at in 10_000..20_000 {
                index.apply(key(at), Change::Set(chain(key(at), archive, at)));
            }
            // the whole key space copies every delta entry and takes both runs; an empty range none
            let whole = index.scan(vec![(0, u64::MAX)]);
            assert_eq!((whole.delta_entries(), whole.runs()), (10_000, 2));
            let low = key(10_000).min(key(10_001));
            let none = index.scan(vec![(low, low)]);
            assert_eq!(none.runs(), 2);
            assert!(none.delta_entries() <= 1, "{} entries in a range of one key", none.delta_entries());
            // and the copy of 10,000 entries took longer than the copy of at most one
            let (whole_delta, whole_runs) = whole.took_ns();
            let (none_delta, _) = none.took_ns();
            assert!(whole_delta > none_delta, "{whole_delta} ns for 10,000 entries, {none_delta} for one");
            // the runs are taken by their `Rc` and their cursors made at the first read (O154), so
            // only the copy is sure to take a measurable time
            assert!(whole_delta > 0, "{whole_delta} and {whole_runs} ns");
            drop((empty, whole, none));
            index.close().await.expect("a close");
        });
    }

    /// The newest word on a key wins: the delta over every run, a newer run over an older, and a
    /// removal over whatever an older run still holds
    #[test]
    fn a_lookup_finds_the_newest_value_across_the_delta_and_runs() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            // a run five times the one above it is not merged at a ratio of two, so each commit
            // leaves a run of its own
            let conf = ArchiveMapConf::builder().merge_ratio(2);
            let index = open(temp_dir.path(), &conf).await;
            let (old, new) = (Uuid::new_v4(), Uuid::new_v4());
            // the oldest run: keys 0..1000, all in the old archive
            for at in 0..1000 {
                index.apply(key(at), Change::Set(chain(key(at), old, at)));
            }
            index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            // a newer run: the first hundred moved, the next hundred removed
            for at in 0..100 {
                index.apply(key(at), Change::Set(chain(key(at), new, at)));
            }
            for at in 100..200 {
                index.apply(key(at), Change::Removed);
            }
            index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            assert_eq!(index.run_count(), 2, "the commits were merged");
            // and the delta: the first ten removed, and one key brought back
            for at in 0..10 {
                index.apply(key(at), Change::Removed);
            }
            index.apply(key(150), Change::Set(chain(key(150), new, 1)));
            // every key as its newest word has it, one at a time and all at once
            let keys: Vec<u64> = (0..1020).map(key).collect();
            let many = index.lookup_many(&keys).await.expect("lookups");
            for at in 0..1020 {
                let expected = match at {
                    0..10 => None,
                    150 => Some(chain(key(150), new, 1)),
                    10..100 => Some(chain(key(at), new, at)),
                    100..200 => None,
                    200..1000 => Some(chain(key(at), old, at)),
                    _ => None,
                };
                let found = index.lookup(key(at)).await.expect("a lookup");
                assert_eq!(found, expected, "key {at}");
                assert_eq!(many.get(&key(at)).cloned(), expected, "key {at} in a batch");
            }
            // a key the delta removed probes absent without a read
            assert_eq!(index.probe(key(3)), Probe::Absent);
            index.close().await.expect("a close");
        });
    }

    /// A scan of some tablets' ranges is the whole index filtered to them, in key order, across
    /// the delta, runs, merges and removals
    #[test]
    fn a_tablet_scan_equals_the_whole_index_filtered() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = ArchiveMapConf::builder().merge_ratio(2);
            let index = open(temp_dir.path(), &conf).await;
            let archive = Uuid::new_v4();
            // what the index should hold, by key
            let mut model: BTreeMap<u64, ChainEntry> = BTreeMap::new();
            for round in 0..3000u64 {
                let at = key(round % 1100);
                if round % 5 == 4 {
                    index.apply(at, Change::Removed);
                    model.remove(&at);
                } else {
                    let held = chain(at, archive, round);
                    index.apply(at, Change::Set(held.clone()));
                    model.insert(at, held);
                }
                if round % 400 == 399 {
                    index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
                }
            }
            // ranges over a few tablets: a tablet is a key's top twelve bits
            let ranges = vec![
                (0x0000_0000_0000_0000, 0x00FF_FFFF_FFFF_FFFF),
                (0x7000_0000_0000_0000, 0x7FFF_FFFF_FFFF_FFFF),
                (0xFFF0_0000_0000_0000, u64::MAX),
            ];
            let mut scan = index.scan(ranges.clone());
            let mut scanned = Vec::new();
            while let Some(held) = scan.next().await.expect("a scan") {
                scanned.push(held);
            }
            let expected: Vec<(u64, ChainEntry)> = model
                .iter()
                .filter(|(key, _)| ranges.iter().any(|(low, high)| low <= *key && *key <= high))
                .map(|(key, held)| (*key, held.clone()))
                .collect();
            assert!(!expected.is_empty());
            assert_eq!(scanned, expected);
            // and the whole of it is the model
            let mut scan = index.scan(vec![(0, u64::MAX)]);
            let mut whole = Vec::new();
            while let Some(held) = scan.next().await.expect("a scan") {
                whole.push(held);
            }
            assert_eq!(whole, model.into_iter().collect::<Vec<_>>());
            index.close().await.expect("a close");
        });
    }

    /// A lookup that started before a flush and a merge answers as the index stood when it
    /// started, though the merge removed the run file it was reading
    ///
    /// The same window the loader always allowed between a lookup and its read: what it finds is
    /// what the map named at some moment, never a mix.
    #[test]
    fn a_lookup_across_a_flush_and_a_merge_answers_as_of_its_start() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = ArchiveMapConf::builder().merge_ratio(2);
            let (old, new) = (Uuid::new_v4(), Uuid::new_v4());
            // a committed run holding the key, opened again so no page is cached
            {
                let index = open(temp_dir.path(), &conf).await;
                for at in 0..500 {
                    index.apply(key(at), Change::Set(chain(key(at), old, at)));
                }
                index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
                index.close().await.expect("a close");
            }
            let index = open(temp_dir.path(), &conf).await;
            assert_eq!(index.probe(key(7)), Probe::Unknown);
            // the lookup starts, and is waiting on its page read
            let mut lookup = Box::pin(index.lookup(key(7)));
            assert!(futures::poll!(&mut lookup).is_pending());
            // meanwhile the key moves, and a commit flushes it and merges the old run away
            for at in 0..500 {
                index.apply(key(at), Change::Set(chain(key(at), new, at)));
            }
            index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            assert_eq!(index.run_count(), 1, "the runs were not merged");
            // the started lookup answers as of its start, and a new one as of now
            assert_eq!(lookup.await.expect("a lookup"), Some(chain(key(7), old, 7)));
            assert_eq!(
                index.lookup(key(7)).await.expect("a lookup"),
                Some(chain(key(7), new, 7))
            );
            index.close().await.expect("a close");
        });
    }

    /// A run written but never named by a manifest is removed when the index is opened
    ///
    /// What a crash between a flush's run and its manifest leaves: the intent log still holds
    /// what the run did, and replays it.
    #[test]
    fn a_run_no_manifest_names_is_removed_at_open() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = ArchiveMapConf::default();
            let archive = Uuid::new_v4();
            let maps = temp_dir.path().join("maps");
            {
                let index = open(temp_dir.path(), &conf).await;
                // one committed run, then one staged and never committed
                index.apply(key(1), Change::Set(chain(key(1), archive, 1)));
                index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
                index.apply(key(2), Change::Set(chain(key(2), archive, 2)));
                index.stage(RunFooter::Paged).await.expect("a stage");
                assert_eq!(index.run_count(), 2);
                index.close().await.expect("a close");
            }
            assert_eq!(super::run::run_files(&maps, "Shard-0").len(), 2);
            // opened again, the staged run is gone and what it held with it
            let index = open(temp_dir.path(), &conf).await;
            assert_eq!(super::run::run_files(&maps, "Shard-0").len(), 1);
            assert_eq!(index.run_count(), 1);
            assert!(index.lookup(key(1)).await.expect("a lookup").is_some());
            assert_eq!(index.lookup(key(2)).await.expect("a lookup"), None);
            index.close().await.expect("a close");
        });
    }

    /// A page that does not match its checksum is refused as the map's corruption
    #[test]
    fn a_torn_page_is_refused() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = ArchiveMapConf::default();
            let archive = Uuid::new_v4();
            let maps = temp_dir.path().join("maps");
            {
                let index = open(temp_dir.path(), &conf).await;
                for at in 0..1000 {
                    index.apply(key(at), Change::Set(chain(key(at), archive, at)));
                }
                index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
                index.close().await.expect("a close");
            }
            // a flipped byte in the first page's entries
            let (_, path) = super::run::run_files(&maps, "Shard-0").remove(0);
            let mut bytes = std::fs::read(&path).expect("the run");
            bytes[100] ^= 0x10;
            std::fs::write(&path, &bytes).expect("the run");
            // the lowest key is on the first page
            let lowest = (0..1000).map(key).min().expect("a key");
            let index = open(temp_dir.path(), &conf).await;
            match index.lookup(lowest).await {
                Err(ServerError::Shoal(ShoalError::MapCorruption { .. })) => (),
                other => panic!("a torn page read as {other:?}"),
            }
            index.close().await.expect("a close");
        });
    }

    /// A run whose trailer names a footer by an offset and a length whose sum overflows is refused as
    /// corrupt, never a panic, nor a read sized by what the overflow left
    /// ([Resolved #433](../../../../../../../docs/src/appendix/resolved/run-trailer-overflow.md))
    #[test]
    fn a_trailer_whose_footer_overflows_is_refused() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            // one page, its trailer's footer offset eight bytes short of the end of the offsets
            for (offset, len) in [(u64::MAX - (1 << 40) + 8, 1u64 << 40), (u64::MAX - 7, 16u64)] {
                let path = temp_dir.path().join(format!("Shard-0.run-{len}"));
                let mut page = vec![0u8; 4096];
                let trailer = &mut page[4096 - 32..];
                trailer[0..8].copy_from_slice(&offset.to_le_bytes());
                trailer[8..16].copy_from_slice(&len.to_le_bytes());
                trailer[24..32].copy_from_slice(b"SHOALRUN");
                std::fs::write(&path, &page).expect("a run");
                match super::run::Run::open(path, 1).await {
                    Err(ServerError::Shoal(ShoalError::MapCorruption { .. })) => (),
                    other => panic!("a trailer naming a footer past the file opened as {other:?}"),
                }
            }
        });
    }

    /// The magic each of an index's run files ends with, by run id
    ///
    /// # Arguments
    ///
    /// * `maps` - The directory its files are in
    fn run_magics(maps: &Path) -> BTreeMap<u64, [u8; 8]> {
        // the last eight bytes of every run of the shard's map
        super::run::run_files(maps, "Shard-0")
            .into_iter()
            .map(|(id, path)| {
                let bytes = std::fs::read(path).expect("a run");
                let magic: [u8; 8] = bytes[bytes.len() - 8..].try_into().expect("a magic");
                (id, magic)
            })
            .collect()
    }

    /// Hold every key's lookup, batch lookup and scan to what it was last given
    ///
    /// # Arguments
    ///
    /// * `index` - The index
    /// * `expected` - Each key's chain, none for a key removed
    async fn answers_every_key(index: &PagedIndex, expected: &BTreeMap<u64, Option<ChainEntry>>) {
        // one at a time
        for (key, chain) in expected {
            assert_eq!(&index.lookup(*key).await.expect("a lookup"), chain, "key {key:016x}");
        }
        // all at once
        let keys: Vec<u64> = expected.keys().copied().collect();
        let found = index.lookup_many(&keys).await.expect("lookups");
        let live: HashMap<u64, ChainEntry> =
            expected.iter().filter_map(|(key, chain)| chain.clone().map(|chain| (*key, chain))).collect();
        assert_eq!(found, live);
        // and in key order
        let mut scan = index.scan(vec![(0, u64::MAX)]);
        let mut scanned = Vec::new();
        while let Some(entry) = scan.next().await.expect("a scan") {
            scanned.push(entry);
        }
        let ordered: Vec<(u64, ChainEntry)> = live.into_iter().collect::<BTreeMap<_, _>>().into_iter().collect();
        assert_eq!(scanned, ordered);
    }

    /// A map of runs in both formats answers every key: a whole run beside a paged one, the two merged into a paged
    /// one, and each reopened
    /// ([O214](../../../../../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
    #[test]
    fn a_map_of_whole_and_paged_runs_answers_every_key() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = ArchiveMapConf::builder().merge_ratio(4);
            let maps = temp_dir.path().join("maps");
            let archive = Uuid::new_v4();
            let mut expected: BTreeMap<u64, Option<ChainEntry>> = BTreeMap::new();
            {
                let index = open(temp_dir.path(), &conf).await;
                // a whole run of 4,000 keys
                for at in 0..4_000 {
                    index.apply(key(at), Change::Set(chain(key(at), archive, at)));
                    expected.insert(key(at), Some(chain(key(at), archive, at)));
                }
                index.commit(MapState::default(), RunFooter::Whole).await.expect("a commit");
                // then a paged one of 100 more, some of the first moved and some removed, too small to merge
                for at in 4_000..4_100 {
                    index.apply(key(at), Change::Set(chain(key(at), archive, at)));
                    expected.insert(key(at), Some(chain(key(at), archive, at)));
                }
                for at in (0..4_000).step_by(97) {
                    index.apply(key(at), Change::Set(chain(key(at), archive, at + 1_000_000)));
                    expected.insert(key(at), Some(chain(key(at), archive, at + 1_000_000)));
                }
                for at in (1..4_000).step_by(131) {
                    index.apply(key(at), Change::Removed);
                    expected.insert(key(at), None);
                }
                index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
                assert_eq!(index.run_count(), 2);
                answers_every_key(&index, &expected).await;
                index.close().await.expect("a close");
            }
            // one run of each format, read back at the open
            let magics: Vec<[u8; 8]> = run_magics(&maps).into_values().collect();
            assert_eq!(magics, vec![*b"SHOALRUN", *b"SHOALRN2"]);
            {
                let index = open(temp_dir.path(), &conf).await;
                answers_every_key(&index, &expected).await;
                // 4,000 more, which merge all three into one paged run
                for at in 4_100..8_100 {
                    index.apply(key(at), Change::Set(chain(key(at), archive, at)));
                    expected.insert(key(at), Some(chain(key(at), archive, at)));
                }
                index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
                assert_eq!(index.run_count(), 1);
                answers_every_key(&index, &expected).await;
                index.close().await.expect("a close");
            }
            // the merged run is paged, and reads back the same
            let magics: Vec<[u8; 8]> = run_magics(&maps).into_values().collect();
            assert_eq!(magics, vec![*b"SHOALRN2"]);
            let index = open(temp_dir.path(), &conf).await;
            answers_every_key(&index, &expected).await;
            index.close().await.expect("a close");
        });
    }

    /// A stage that takes its run's entries out of the delta in steps loses no change made between them and hides
    /// none: every key answers its newest chain throughout, a removal included, whatever the steps let in
    /// (O214)
    #[test]
    fn a_stage_in_steps_loses_no_change_and_hides_none() {
        LocalExecutor::default().run(async {
            // every step yields, so the task beside the stage runs between each two of its steps
            crate::server::steps::always_yield(true);
            let temp_dir = test_dir();
            let conf = ArchiveMapConf::default();
            let index = std::rc::Rc::new(open(temp_dir.path(), &conf).await);
            let archive = Uuid::new_v4();
            // an older run, so a removal is written and shadows it
            let mut expected: BTreeMap<u64, Option<ChainEntry>> = BTreeMap::new();
            for at in 0..5_000 {
                index.apply(key(at), Change::Set(chain(key(at), archive, at)));
                expected.insert(key(at), Some(chain(key(at), archive, at)));
            }
            index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            // a delta of 5,000 changes, some removals among them
            for at in 0..5_000 {
                let change = if at % 11 == 0 {
                    Change::Removed
                } else {
                    Change::Set(chain(key(at), archive, at + 10_000))
                };
                expected.insert(key(at), change.chain().cloned());
                index.apply(key(at), change);
            }
            // the stage, its own task
            let done = std::rc::Rc::new(std::cell::Cell::new(false));
            let stage = glommio::spawn_local({
                let (index, done) = (index.clone(), done.clone());
                async move {
                    index.stage(RunFooter::Paged).await.expect("a stage");
                    done.set(true);
                }
            });
            // beside it, between its steps: a few keys changed, then every key looked up
            let mut rounds = 0u64;
            while !done.get() {
                for at in (rounds * 37 % 5_000..5_000).step_by(1_201).take(3) {
                    let change = if rounds % 5 == 0 {
                        Change::Removed
                    } else {
                        Change::Set(chain(key(at), archive, rounds * 100_000 + at))
                    };
                    expected.insert(key(at), change.chain().cloned());
                    index.apply(key(at), change);
                }
                for (key, chain) in &expected {
                    assert_eq!(&index.lookup(*key).await.expect("a lookup"), chain, "key {key:016x}, round {rounds}");
                }
                rounds += 1;
                glommio::executor().yield_now().await;
            }
            stage.await;
            // the stage ran in many steps, each change made between them still answers, and the delta's heap is
            // what a pass over it counts
            assert!(rounds > 50, "the stage took {rounds} steps");
            answers_every_key(&index, &expected).await;
            assert_eq!(index.delta_heap.get(), index.delta_heap_by_pass());
            // and a commit after it leaves nothing behind
            index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            assert_eq!(index.delta_len(), 0);
            answers_every_key(&index, &expected).await;
            crate::server::steps::always_yield(false);
            index.close().await.expect("a close");
        });
    }

    /// What the index holds in memory is bounded by its settings, not by how many partitions it
    /// names, apart from a filter of about a byte and a quarter a key; and every key is found
    ///
    /// The whole point of paging the map: before F76 each of these 200,000 partitions held about
    /// fifty bytes of index in memory for as long as the shard ran.
    #[test]
    fn resident_bytes_stay_bounded_as_partitions_grow() {
        LocalExecutor::default().run(async {
            let temp_dir = test_dir();
            let conf = ArchiveMapConf::builder()
                .delta_entries(1024)
                .page_cache_bytes(64 << 10);
            let index = open(temp_dir.path(), &conf).await;
            let archive = Uuid::new_v4();
            let partitions = 200_000u64;
            for at in 0..partitions {
                index.apply(key(at), Change::Set(chain(key(at), archive, at)));
                if index.delta_len() >= 1024 {
                    index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
                }
            }
            index.commit(MapState::default(), RunFooter::Paged).await.expect("a commit");
            // a delta of at most 1024, 64 KiB of pages, the directories, and the filters
            let resident = index.resident_bytes();
            let filters = partitions as usize * 10 / 8;
            assert!(
                resident < filters + (64 << 10) + 1024 * 128 + (256 << 10),
                "{resident} bytes resident for {partitions} partitions"
            );
            // well under what the in-memory index held for them
            assert!(resident * 10 < partitions as usize * 50, "{resident} bytes");
            // every key is found, a page read at most a few keys
            let keys: Vec<u64> = (0..partitions).map(key).collect();
            let found: HashMap<u64, ChainEntry> = index.lookup_many(&keys).await.expect("lookups");
            assert_eq!(found.len(), partitions as usize);
            // and keys never written are ruled out by the filters, so few pages are read
            let before = index.page_reads.get();
            for at in partitions..partitions + 10_000 {
                assert_eq!(index.lookup(key(at)).await.expect("a lookup"), None);
            }
            let reads = index.page_reads.get() - before;
            assert!(reads < 500, "10,000 absent keys read {reads} pages");
            index.close().await.expect("a close");
        });
    }
}
