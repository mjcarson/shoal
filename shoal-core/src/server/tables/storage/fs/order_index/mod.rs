//! A table's order index on one shard: its partitions by their declared order's encoding, kept at apply
//! and committed with each compaction job ([F162](../../../../../../../docs/src/features/order-index-storage.md))
//!
//! [W8](../../../../../../../docs/src/future-work/scans/declared-order.md#the-order-index) keeps a
//! declared order in an index in each tablet: a delta in memory changed by the same apply as its row,
//! and runs on disk keyed by bytes, committed by a compaction job from the delta's entries at or below
//! the job's generation so its runs never hold a write its archives do not.
//! [X21](../../../../../../../docs/src/future-work/scans/declared-order-priced.md) priced it on a spike
//! and missed W12's declared-order line, and this is M27's first step, the index redesigned:
//!
//! - **The delta is a map a generation**, sought by bytes, its entries held inline: a put of a declared
//!   order's encoding allocates nothing beyond the tree's own nodes. A put takes any generation at any
//!   time, since a repair's install applies a group's log again under its frames' old generations.
//! - **A commit never skips one under way**, which the spike's did, leaving a job's entries in memory
//!   alone while its segment could be purged. It seals the maps at or below the generation it is
//!   given, writes them a step at a time, saves the manifest, and only then installs the run and takes
//!   the maps, nothing awaited between; it drains them a step at a time after.
//! - **Pages are slotted and walked where they lie** ([`page`]), and a merge reads each input's next
//!   64 KiB while it walks the last ([`merge`]): no entry is ever parsed into an owned value.
//! - **Runs merge by tiering**, four of a level into one of the next, so an entry is rewritten once a
//!   level, about log4 of its commits, rather than the map's 4.7 to 6.2 times in X21's 40 s, and an
//!   index holds about three runs a level; **and the oldest run takes in the stretch of four right above it** once
//!   they hold a quarter of it, so an index whose live entries stop growing stops gaining levels
//!   ([O193](../../../../../../../docs/src/appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)).
//! - **Every step holds its shard 20 µs of the wall at most** ([`merge::STEP`]): it plans each unit of its work
//!   by what that kind has cost and gives the shard up before one that would carry it past
//!   ([O196](../../../../../../../docs/src/appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)).
//!
//! Nothing calls it yet: the rest of M27 wires it to a table's apply, its compactions and every path
//! that moves a tablet's data. Its lab branch, never merged, wires it into X21's harness to judge it.

mod delta;
mod filter;
mod key;
mod manifest;
mod merge;
mod page;
mod pending;
mod run;
#[cfg(test)]
mod tests;

pub use key::{OrderRefusal, MAX_COVER, MAX_KEY};
pub use merge::{FAN_IN, STEP};

use glommio::sync::Semaphore;
use lru::LruCache;
use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::ops::{Bound, Deref};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{event, instrument, Level};

use delta::{Cursor, DeltaTree, LeafPool};
use filter::{key_hash, ChunkPool};
use key::{admit, Cover, EntryRef, OrderKey, OrderValue};
use manifest::{Manifest, MOST_RUNS};
use merge::{merge_runs, plan, Budget, MergePlan, StepCosts, Unit, ABSORB_RATIO, MOST_INPUTS};
use page::{PageView, PAGE};
use run::{corrupt, is_not_found, OrderRun, RunWriter};

use crate::server::scans::{PageWatch, ReadAt, TablePace};
use crate::server::ServerError;

/// What an entry of the delta is charged beyond any bytes it allocates: its key's and value's slots
/// and a share of its tree's node
const ENTRY_CHARGE: u64 = 64 + 16;

/// The pages a range's lookups keep, the map's 2 MiB
const CACHE_PAGES: usize = 512;

/// The removals a range passes over before it stops and says where to resume
const REMOVALS_A_RANGE: usize = 1024;

/// The keys a range held to a time takes between its reads of the clock: sixteen of a Zen1 host's keys are about
/// 4 µs, and a read of the clock about 25 ns
/// ([item 487](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
const TIMED_EVERY: usize = 16;

#[cfg(test)]
thread_local! {
    /// How many times this thread's ranges searched a run's page for their lower bound, for the test that holds a
    /// range's merge to one search a page it takes
    /// ([item 468](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
    static LOWER_BOUNDS: Cell<u64> = const { Cell::new(0) };
}

/// How many times this thread's ranges have searched a run's page for their lower bound
#[cfg(test)]
pub(crate) fn lower_bounds() -> u64 {
    LOWER_BOUNDS.with(Cell::get)
}

#[cfg(test)]
thread_local! {
    /// How many buffers this thread's reads of a run's page made for the page they read, for the test that holds a
    /// read into a full cache to none
    /// ([item 487](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
    static PAGE_BUFFERS: Cell<u64> = const { Cell::new(0) };
}

/// How many buffers this thread's reads of a run's page have made for the page they read
#[cfg(test)]
pub(crate) fn page_buffers() -> u64 {
    PAGE_BUFFERS.with(Cell::get)
}

/// The generations a delta holds open past which it warns that its compactions are behind (F164)
const OPEN_GENERATIONS_WARN: u64 = 64;

/// The merges an index runs at once, each a task of its own: one a level, and an index reaches sixteen levels only
/// past 4^16 commits ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
const MERGE_TASKS: u64 = 16;

/// The runs past which an index warns that its merges are behind its commits: about three a level is its rest
const RUNS_WARN: u64 = 64;

/// How long a commit waiting for room in a manifest waits for a merge under way before it looks again
const HOLD_POLL: Duration = Duration::from_millis(1);

/// How long a commit waits for room before it warns of it
const HOLD_WARN: Duration = Duration::from_secs(1);

/// The least time between two warnings of an index's runs
const RUNS_WARN_EVERY: Duration = Duration::from_secs(10);

/// The most entries a step of a commit walks of its sealed maps, whether or not they fill a page
const STEP_ENTRIES: usize = 4096;

/// The leaves a step of a commit's drain gives back between reads of its clock: 64 entries at most each
const DRAIN_LEAVES: usize = 4;

/// The pages ranges and probes read, checked, kept by run and page: a run's id is never taken again, so a
/// page of a retired run is never asked for again and ages out
type PageCache = LruCache<(u64, u32), Rc<[u8]>>;

/// The bytes of one of an index's pages, which a read of it off its device reads (F166)
pub const INDEX_PAGE_BYTES: u64 = page::PAGE as u64;

/// How far a commit reaches
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Through {
    /// Every map of a generation at or below this one: a segment's merge, by its segment's generation
    Generation(u64),
    /// Every map: a fold of intent logs, whose generations are their positions, or a node stopping
    All,
}

impl Through {
    /// Whether a map of a generation is committed by this
    ///
    /// # Arguments
    ///
    /// * `generation` - The map's generation
    fn covers(self, generation: u64) -> bool {
        // a generation at or below, or anything
        match self {
            Through::Generation(through) => generation <= through,
            Through::All => true,
        }
    }
}

/// What a lookup in memory alone found for an encoding
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    /// A live partition, its identity
    Live(u64),
    /// The partition was removed
    Removed,
    /// No source holds the encoding
    Absent,
    /// A run may hold it on a page not cached, which a lookup in memory cannot read
    Unknown,
}

/// What a commit wrote
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommitReport {
    /// The entries its run holds
    pub entries: u64,
    /// Its run's bytes
    pub bytes: u64,
    /// The delta's maps it took
    pub maps: usize,
    /// How long it took by the wall, nanoseconds
    pub wall_ns: u64,
}

/// What a merge wrote
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergeReport {
    /// The runs it merged
    pub inputs: usize,
    /// The entries its run holds
    pub entries: u64,
    /// The entries its inputs held, each rewritten once
    pub merged: u64,
    /// Its run's bytes
    pub bytes: u64,
    /// Its run's level
    pub level: u8,
    /// Whether it made the oldest run, dropping removals
    pub into_oldest: bool,
    /// How long it took by the wall, nanoseconds
    pub wall_ns: u64,
}

/// An index's figures, counted since it was opened
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OrderFigures {
    /// Commits that wrote a run
    pub commits: u64,
    /// Entries those runs held
    pub committed_entries: u64,
    /// Bytes those runs held
    pub committed_bytes: u64,
    /// Merges that wrote a run or retired their inputs
    pub merges: u64,
    /// Entries merges read, each a rewrite
    pub merged_entries: u64,
    /// Bytes merges wrote
    pub merged_bytes: u64,
    /// Runs held now
    pub runs: u64,
    /// The most runs held at once
    pub runs_max: u64,
    /// Generations with an open map now
    pub open_generations: u64,
    /// The most generations with an open map at once
    pub open_generations_peak: u64,
    /// Bytes the delta is charged now
    pub delta_bytes: u64,
    /// The most it was charged at once
    pub delta_peak: u64,
    /// Index pages a range read from a device
    pub page_reads: u64,
    /// Index pages a range found cached
    pub page_hits: u64,
    /// Times a commit or a merge gave its shard up
    pub yields: u64,
    /// Leaves the pool holds for the next maps
    pub pooled_leaves: u64,
    /// Filter chunks the pool holds for the next runs
    pub pooled_chunks: u64,
    /// Commits that waited for a merge before they could add a run a manifest names
    /// ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
    pub holds: u64,
    /// How long those commits waited, nanoseconds
    pub held_ns: u64,
    /// Merges under way now, one a level at most
    pub merging: u64,
    /// The most merges under way at once
    pub merging_max: u64,
}

/// One generation's entries not yet in a run
#[derive(Debug)]
struct DeltaMap {
    /// The generation its writes lie in
    generation: u64,
    /// When it was made among the index's maps, which orders maps of one generation
    seq: u64,
    /// Whether a commit has taken it to write: a put of its generation makes another map
    sealed: bool,
    /// Its entries by encoding
    entries: DeltaTree,
    /// The bytes its entries are charged
    bytes: u64,
}

/// The delta: its maps in the order a read gives them precedence, oldest first
#[derive(Debug, Default)]
struct Deltas {
    /// Every map, ascending by generation and then by when it was made
    maps: Vec<DeltaMap>,
    /// The order the next map takes
    next_seq: u64,
    /// The bytes every map is charged
    bytes: u64,
}

impl Deltas {
    /// How many generations have an open map
    fn open(&self) -> u64 {
        // the maps a put may still land in
        self.maps.iter().filter(|map| !map.sealed).count() as u64
    }
}

/// The runs a range's first step pinned, which its second reads whatever a merge or a commit does
/// between them ([F165](../../../../../../docs/src/features/order-index-carried.md))
#[derive(Debug, Clone)]
pub struct PinnedRuns(Rc<Vec<Rc<OrderRun>>>);

/// What a range of the index came to, in buffers its caller keeps from range to range
#[derive(Debug, Default)]
pub struct RangeRead {
    /// The live entries' encodings, back to back
    keys: Vec<u8>,
    /// Where each ends
    key_ends: Vec<u32>,
    /// Their covers, back to back
    covers: Vec<u8>,
    /// Where each ends
    cover_ends: Vec<u32>,
    /// Their partitions' identities
    ids: Vec<u64>,
    /// The removals passed over
    pub removed: u64,
    /// The index pages read from a device
    pub page_reads: u64,
    /// The index pages found cached
    pub page_hits: u64,
    /// The lower bound to ask from next, if the range stopped before its upper bound
    resume: Vec<u8>,
    /// Whether it did
    resumes: bool,
    /// The delta's entries copied, their encodings back to back
    copied_keys: Vec<u8>,
    /// Their covers
    copied_covers: Vec<u8>,
    /// Each copied entry, in key order, the newest map's of each key alone
    copied: Vec<Copied>,
    /// The maps' cursors the copy merges, a heap least first, kept for the next range so a copy over many maps
    /// allocates none
    /// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md))
    heads: Vec<MapHead>,
    /// The last encoding copied, when the copy stopped with more of the range in a map
    horizon: Vec<u8>,
    /// Whether the copy stopped short of the range, so the horizon bounds what is answered
    horizon_set: bool,
    /// The encoding being taken, copied so the run cursors can move past it
    taken: Vec<u8>,
    /// The runs' cursors, emptied after each range and kept for the next, so a range over runs allocates none
    /// ([item 462](../../../../../../../docs/src/appendix/resolved/ordered-range-copy-held-to-its-answer.md))
    cursors: Vec<RangeCursor>,
    /// The device whose scan reads a read of a page takes its place among, what waits for the page that
    /// reads, and the page's level and shard, set by a scan's page and kept from range to range; none for a
    /// range nothing paces
    /// ([item 449](../../../../../../../docs/src/appendix/resolved/scan-cost-taught-by-device-bytes.md),
    /// [F175](../../../../../../../docs/src/features/latency-levels-at-a-device.md))
    places: Option<(Arc<TablePace>, Option<Arc<PageWatch>>, ReadAt)>,
    /// How long a range may hold its thread, and the fewest keys it takes before it stops for it, set by a scan's page
    /// and kept from range to range; none for a range read to its limit however long it takes
    /// ([item 487](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
    held_to: Option<(Duration, usize)>,
    /// When the range being read stops for its time, if it is held to one
    until: Option<RangeUntil>,
    /// Whether the last range stopped for its time, short of its limit, its share of removals and its end
    pub timed_out: bool,
}

/// When a range held to a time stops: once its time is up, counted from its start or from its last read of a page off
/// a device, which gave its thread up, and once it has taken its fewest keys
/// ([item 487](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
#[derive(Debug, Clone, Copy)]
struct RangeUntil {
    /// When its time is up
    at: Instant,
    /// How long it may hold its thread
    time: Duration,
    /// The fewest keys it takes however long they take
    least: usize,
}

impl RangeUntil {
    /// Its time counted again from now, after a read that gave its thread up
    fn restart(&mut self) {
        self.at = Instant::now() + self.time;
    }
}

/// What a key an ordered page's index step looks at has cost its shard, learned from the steps' own cpu, so a step
/// takes as many entries as its time holds on this host and over this index's runs and maps, rather than a fixed
/// count whatever they cost
/// ([item 468](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct KeyCost {
    /// Nanoseconds a key, once a step has shown it
    nanos: Option<u64>,
}

impl KeyCost {
    /// The fewest keys a hold must have looked at to teach what a key costs: fewer say more about the step's seek of
    /// each run and its copy of each map, paid once a step, than about a key
    pub const LEARNED_KEYS: u64 = 16;

    /// The most a hold may move what a key costs to, as a multiple of what it was: a hold a stall stretched teaches
    /// at most four times, so one stall never holds every step after it at its fewest
    pub const RISE: u64 = 4;

    /// What a key costs, in nanoseconds, if a step has shown it
    #[must_use]
    pub fn nanos(&self) -> Option<u64> {
        self.nanos
    }

    /// The most entries a step takes: as many as its time holds at what a key has cost, a test's cost before the
    /// steps', at least `least` and at most `most`, or `most` before a step has shown it
    ///
    /// # Arguments
    ///
    /// * `time` - How long a step may hold its shard
    /// * `least` - The fewest a step takes however dear its keys
    /// * `most` - The most a step ever takes
    #[must_use]
    pub fn entries(&self, time: Duration, least: u64, most: u64) -> u64 {
        // a test's cost first, then what the steps have shown
        let Some(nanos) = crate::server::faults::index_key_cost().or(self.nanos) else {
            return most;
        };
        let time = u64::try_from(time.as_nanos()).unwrap_or(u64::MAX);
        (time / nanos.max(1)).clamp(least.min(most), most)
    }

    /// Learn what a key costs from a step that read its range: the first such step says it, and each after moves it
    /// a quarter of the way, a slow one counted at most [`KeyCost::RISE`] times what it was
    ///
    /// Its holds' own cpu teaches it, never their wall nor the step's waits for its devices between them: a hold its
    /// thread was preempted in did no more work a key, and a range whose pages were read off a device did no more on
    /// its core for the wait.
    ///
    /// # Arguments
    ///
    /// * `cpu_ns` - How long the step's holds held its shard on its thread's own cpu, together
    /// * `keys` - The keys its range looked at, live and removed
    pub fn learn(&mut self, cpu_ns: u64, keys: u64) {
        // too few keys say more about the step's seeks and copies than about a key
        if keys < Self::LEARNED_KEYS {
            return;
        }
        let shown = (cpu_ns / keys).max(1);
        self.nanos = Some(match self.nanos {
            // a quarter of the way, a slow hold held to a rise
            Some(cost) => {
                let shown = shown.min(cost.saturating_mul(Self::RISE));
                (cost.saturating_mul(3).saturating_add(shown) / 4).max(1)
            }
            None => shown,
        });
    }
}

/// One entry of the delta a range copied before it awaited anything
#[derive(Debug, Clone, Copy)]
struct Copied {
    /// Where its encoding lies among the copied keys
    key: (u32, u32),
    /// Where its cover lies among the copied covers
    cover: (u32, u32),
    /// Its partition's identity, if it is live
    id: u64,
    /// Whether it is a removal
    removed: bool,
}

/// Where a range's copy is in one of the delta's maps: the map, and its cursor at the least of its entries not yet
/// taken, which lies within the range
/// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md))
#[derive(Debug, Clone, Copy)]
struct MapHead {
    /// The map, by its place among the delta's maps: a later place is a newer map
    map: u32,
    /// The entry of the map it is at
    cursor: Cursor,
    /// Whether it is still at the map's first entry, whose encoding the map keeps a copy of, so ordering it reads
    /// none of the map's leaves
    first: bool,
}

impl RangeRead {
    /// How many live entries it holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    /// Whether it holds no live entry
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// A live entry's encoding
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below [`RangeRead::len`]
    #[must_use]
    pub fn key(&self, index: usize) -> &[u8] {
        // from the end of the one before it
        let start = if index == 0 { 0 } else { self.key_ends[index - 1] as usize };
        &self.keys[start..self.key_ends[index] as usize]
    }

    /// A live entry's partition
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below [`RangeRead::len`]
    #[must_use]
    pub fn id(&self, index: usize) -> u64 {
        self.ids[index]
    }

    /// A live entry's cover
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below [`RangeRead::len`]
    #[must_use]
    pub fn cover(&self, index: usize) -> &[u8] {
        // from the end of the one before it
        let start = if index == 0 { 0 } else { self.cover_ends[index - 1] as usize };
        &self.covers[start..self.cover_ends[index] as usize]
    }

    /// Have every read of a page this range's caller makes take its place among a device's scan reads, as every
    /// other read a scan's page makes does, so its time is the scans' busy time on the device and teaches it what a
    /// byte costs ([item 449](../../../../../../../docs/src/appendix/resolved/scan-cost-taught-by-device-bytes.md))
    ///
    /// # Arguments
    ///
    /// * `device` - The device the index lies on
    /// * `watch` - What waits for the page, whose giving up ends a read waiting for its place
    /// * `at` - The page's level and the shard it is read on: a Standard or Critical page's reads take no
    ///   place, counted as the device's I/O instead (F175)
    pub fn read_through(&mut self, device: Arc<TablePace>, watch: Option<Arc<PageWatch>>, at: ReadAt) {
        self.places = Some((device, watch, at));
    }

    /// Have every range this caller reads stop once it has held its thread for a time and taken its fewest keys,
    /// saying where to ask again as a full answer does, so a range whose keys cost more than its step was sized for
    /// holds its shard no longer than that time and sixteen keys
    /// ([item 487](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
    ///
    /// Its time counts from the range's start, and again from each read of a page off a device, which gives its
    /// thread up. A snapshot's read ([`OrderIndex::read_snapshot`]) is never held to it.
    ///
    /// # Arguments
    ///
    /// * `time` - How long a range may hold its thread
    /// * `least` - The fewest keys it takes however long they take
    pub fn hold_to(&mut self, time: Duration, least: usize) {
        self.held_to = Some((time, least));
    }

    /// How many of the delta's entries the last range copied, every map's together, for the tests that hold a
    /// range's copy to what it can answer
    /// ([item 462](../../../../../../../docs/src/appendix/resolved/ordered-range-copy-held-to-its-answer.md))
    #[cfg(test)]
    pub(crate) fn copied_len(&self) -> usize {
        self.copied.len()
    }

    /// The lower bound to ask the same range from next, if it stopped before its upper bound
    #[must_use]
    pub fn resume(&self) -> Option<&[u8]> {
        self.resumes.then_some(self.resume.as_slice())
    }

    /// Empty it for the next range, every buffer kept
    fn clear(&mut self) {
        // the answers and the scratch alike
        self.keys.clear();
        self.key_ends.clear();
        self.covers.clear();
        self.cover_ends.clear();
        self.ids.clear();
        self.removed = 0;
        self.page_reads = 0;
        self.page_hits = 0;
        self.resume.clear();
        self.resumes = false;
        self.copied_keys.clear();
        self.copied_covers.clear();
        self.copied.clear();
        self.heads.clear();
        self.horizon.clear();
        self.horizon_set = false;
        self.taken.clear();
        self.until = None;
        self.timed_out = false;
    }

    /// Empty it of everything a page left in it, the device its reads took their places on among it, so it can be
    /// kept for another page, every buffer kept
    /// ([item 462](../../../../../../../docs/src/appendix/resolved/ordered-range-copy-held-to-its-answer.md))
    pub fn reset(&mut self) {
        // the answers and the scratch, then what this page named
        self.clear();
        self.cursors.clear();
        self.places = None;
        self.held_to = None;
    }

    /// The bytes its buffers hold room for, which a thread keeping it between pages bounds
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        // every buffer's room, its entries' sizes times their counts
        self.keys.capacity()
            + self.key_ends.capacity() * size_of::<u32>()
            + self.covers.capacity()
            + self.cover_ends.capacity() * size_of::<u32>()
            + self.ids.capacity() * size_of::<u64>()
            + self.resume.capacity()
            + self.copied_keys.capacity()
            + self.copied_covers.capacity()
            + self.copied.capacity() * size_of::<Copied>()
            + self.heads.capacity() * size_of::<MapHead>()
            + self.horizon.capacity()
            + self.taken.capacity()
            + self.cursors.capacity() * size_of::<RangeCursor>()
    }

    /// Add a live entry a run held to the answer
    ///
    /// # Arguments
    ///
    /// * `key` - Its encoding
    /// * `id` - Its partition
    /// * `cover` - Its cover
    fn push(&mut self, key: &[u8], id: u64, cover: &[u8]) {
        // its bytes after the last's, and where they end
        self.keys.extend_from_slice(key);
        self.covers.extend_from_slice(cover);
        // truncation cannot happen: a range holds at most its limit of bounded entries
        #[allow(clippy::cast_possible_truncation)]
        {
            self.key_ends.push(self.keys.len() as u32);
            self.cover_ends.push(self.covers.len() as u32);
        }
        self.ids.push(id);
    }

    /// A range holding these live entries in this order, as a read of the index would, for the unit tests of
    /// what hands a range's entries out
    ///
    /// # Arguments
    ///
    /// * `entries` - Each entry's encoding, partition and cover
    #[cfg(test)]
    pub(crate) fn of_entries<'a>(entries: impl IntoIterator<Item = (&'a [u8], u64, &'a [u8])>) -> Self {
        // every entry added as a run's would be
        let mut range = RangeRead::default();
        range.push_entries(entries);
        range
    }

    /// Add these live entries after what it holds, in this order, as a read of the index would, for the unit tests
    /// of what keeps a range's buffers between pages
    ///
    /// # Arguments
    ///
    /// * `entries` - Each entry's encoding, partition and cover
    #[cfg(test)]
    pub(crate) fn push_entries<'a>(&mut self, entries: impl IntoIterator<Item = (&'a [u8], u64, &'a [u8])>) {
        // every entry added as a run's would be
        for (key, id, cover) in entries {
            self.push(key, id, cover);
        }
    }

    /// Add a live entry the range copied from the delta to the answer
    ///
    /// # Arguments
    ///
    /// * `key` - Its encoding
    /// * `entry` - Its copy
    fn push_copied(&mut self, key: &[u8], entry: &Copied) {
        // its cover from where it was copied, the answer's buffers and the copies' apart
        let RangeRead { keys, key_ends, covers, cover_ends, ids, copied_covers, .. } = self;
        keys.extend_from_slice(key);
        covers.extend_from_slice(&copied_covers[entry.cover.0 as usize..entry.cover.1 as usize]);
        // truncation cannot happen: a range holds at most its limit of bounded entries
        #[allow(clippy::cast_possible_truncation)]
        {
            key_ends.push(keys.len() as u32);
            cover_ends.push(covers.len() as u32);
        }
        ids.push(entry.id);
    }

    /// Say the range stopped at an encoding, to be asked again from just above it
    ///
    /// # Arguments
    ///
    /// * `key` - The last encoding it covered
    fn stop_at(&mut self, key: &[u8]) {
        // the least encoding above it is it followed by a zero byte
        self.resume.clear();
        self.resume.extend_from_slice(key);
        self.resume.push(0);
        self.resumes = true;
    }
}

/// A page's bytes written over the buffer of a page the cache let go of, if nothing else holds that buffer and it is a
/// page's size; none if it is held or there is none, the buffer then let go of by its last holder
/// ([item 487](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
///
/// # Arguments
///
/// * `let_go` - The page the cache let go of, if it let one go
/// * `read` - The page read
fn written_over(let_go: Option<Rc<[u8]>>, read: &[u8]) -> Option<Rc<[u8]>> {
    // the buffer, if this is its only holder and it is the read's size
    let mut kept = let_go?;
    let buffer = Rc::get_mut(&mut kept)?;
    if buffer.len() != read.len() {
        return None;
    }
    // the page's bytes over it
    buffer.copy_from_slice(read);
    Some(kept)
}

/// A run being read by a range: the page it is at, through the index's cache
#[derive(Debug)]
struct RangeCursor {
    /// The run
    run: Rc<OrderRun>,
    /// The page it is at
    page: u32,
    /// The entry of that page it is at
    at: usize,
    /// That page, once read
    bytes: Option<Rc<[u8]>>,
    /// Whether it is past the run
    done: bool,
}

impl RangeCursor {
    /// The entry the cursor is at, where it lies in its page
    fn head(&self) -> Option<(&[u8], EntryRef<'_>)> {
        // the page in hand, checked when it was read
        let bytes = self.bytes.as_ref()?;
        let view = PageView::trusted(bytes);
        (!self.done && self.at < view.len()).then(|| view.entry(self.at))
    }
}

/// A merge the rule chose, its inputs held from every other merge until it installs them or gives up
/// ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
struct Reservation<I: Deref<Target = OrderIndex>> {
    /// The index, borrowed by a merge a caller awaits and counted by a merge's task
    index: I,
    /// The stretch it merges and the level it makes
    step: MergePlan,
    /// Its inputs' ids, by which its stretch is given back: up to five, the oldest run's beside a stretch's four
    /// (O193), the slots past them zero, which no run's id is
    ids: [u64; MOST_INPUTS],
    /// Its inputs, newest first, until its merge takes them
    inputs: Vec<Rc<OrderRun>>,
    /// Whether it makes the oldest run, below which a removal hides nothing
    into_oldest: bool,
    /// Whether its stretch is still held
    held: bool,
}

impl<I: Deref<Target = OrderIndex>> Reservation<I> {
    /// Give its stretch back, if it still holds it, and count the merges under way again
    fn release(&mut self) {
        // once, by its inputs' ids
        if !self.held {
            return;
        }
        self.held = false;
        let first = self.ids[0];
        let merging = {
            let mut reserved = self.index.reserved.borrow_mut();
            reserved.retain(|(_, ids)| ids[0] != first);
            reserved.len() as u64
        };
        self.index.figures.borrow_mut().merging = merging;
    }
}

impl<I: Deref<Target = OrderIndex>> Drop for Reservation<I> {
    /// Give its stretch back on any way out, a merge dropped under way or a task never spawned among them
    fn drop(&mut self) {
        self.release();
    }
}

/// One table's order index on one shard
#[derive(Debug)]
pub struct OrderIndex {
    /// The directory its files are in, its table's map directory
    dir: PathBuf,
    /// The shard it is for, which names its files
    shard: String,
    /// The entries no run holds yet
    deltas: RefCell<Deltas>,
    /// The runs, newest first, taken whole by a read so a merge under it changes nothing it reads
    runs: RefCell<Rc<Vec<Rc<OrderRun>>>>,
    /// Runs a merge retired, held until no read holds them and then closed
    retired: RefCell<Vec<Rc<OrderRun>>>,
    /// The id the next run takes
    next_run: Cell<u64>,
    /// The pages ranges and probes read, checked, by run and page
    cache: RefCell<PageCache>,
    /// Leaves drained maps gave back, which a new map's inserts take before allocating any
    leaves: RefCell<LeafPool>,
    /// Chunks of retired runs' filters, which a new run's filter takes before allocating any
    chunks: RefCell<ChunkPool>,
    /// One commit at a time, the next waiting for it rather than skipping
    commits: Semaphore,
    /// One save of the pending tablets at a time, so two never share the temp file or land out of order
    /// ([Resolved #440](../../../../../../docs/src/appendix/resolved/ordered-scan-review-edges.md))
    marks: Semaphore,
    /// One install at a time: the runs computed, saved and installed together
    installs: Semaphore,
    /// The stretches the merges under way hold, each its inputs' level and their ids: one merge a level at once, and
    /// none taking a run another holds
    /// ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
    reserved: RefCell<Vec<(u8, [u64; MOST_INPUTS])>>,
    /// A place for each merge under way, so a close waits for every one
    merge_tasks: Rc<Semaphore>,
    /// Whether the index is closing, after which no merge's task starts
    closing: Cell<bool>,
    /// The runs at which a commit waits for a merge before it adds one: a manifest's most, fewer in a test
    hold_at: Cell<usize>,
    /// When it last warned of its runs, held or past [`RUNS_WARN`]
    warned_runs: Cell<Option<Instant>>,
    /// How long a step of a commit or a merge may run
    step: Cell<Duration>,
    /// What each kind of a step's units has cost, learned by its budgets and kept between them
    costs: Cell<StepCosts>,
    /// What a key its ordered pages' steps look at has cost, learned by those steps and kept between pages (item 468)
    key_cost: Cell<KeyCost>,
    /// Its figures
    figures: RefCell<OrderFigures>,
    /// The shard's memory the delta is charged to, beside its rows, once its table names it
    /// ([F164](../../../../../../docs/src/features/order-index-at-apply.md))
    memory: RefCell<Option<Arc<RefCell<usize>>>>,
    /// The delta's bytes charged to that memory now
    charged: Cell<u64>,
    /// Inserts its table refused `KeyCollision` on this shard
    collisions: Cell<u64>,
    /// The tablets whose entries are being made again from their archives, saved before their archives
    /// change and cleared once their entries are committed
    /// ([F165](../../../../../../docs/src/features/order-index-carried.md))
    pending: RefCell<BTreeSet<u16>>,
    /// Whether the index was opened with no manifest: never committed, or its files lost
    fresh: Cell<bool>,
    /// The tablets made again since it was opened, and the entries that put or removed
    reconciled: Cell<(u64, u64)>,
    /// Entries a scrub found disagreeing with their rows
    mismatches: Cell<u64>,
    /// The archive map it lies beside, whose device's pace an ordered page's reads of it are paced by
    /// ([F166](../../../../../../docs/src/features/ordered-pages.md))
    map: RefCell<Option<std::sync::Weak<super::map::ArchiveMap>>>,
    /// When it last warned of its delta holding many generations open
    warned_open: Cell<Option<Instant>>,
    /// Commits a test has asked to fail once their run is written
    #[cfg(test)]
    fail_commits: Cell<u32>,
    /// Merges a test has asked to fail once their run is written
    #[cfg(test)]
    fail_merges: Cell<u32>,
    /// A gate a test shuts on merges of a level and above, each waiting before its install while it is shut
    #[cfg(test)]
    merge_gate: RefCell<Option<(u8, Rc<Cell<bool>>)>>,
    /// The share of its oldest run a test has this index take a stretch in at, in place of the process's, zero for
    /// tiering alone, so a test of tiering's shapes is not another's process-wide switch (O193)
    #[cfg(test)]
    absorb_ratio: Cell<Option<u64>>,
}

impl OrderIndex {
    /// Open a shard's order index of a table: its manifest's runs read back, and every run file and
    /// temp manifest no manifest names removed, being what a crash cut short
    ///
    /// # Arguments
    ///
    /// * `dir` - The table's map directory
    /// * `shard` - The shard's name
    ///
    /// # Errors
    ///
    /// A manifest or a run it names that cannot be read whole, or a directory that cannot be listed or
    /// cleaned of what a crash left, refuses the index, every run it opened closed first.
    #[instrument(name = "OrderIndex::open", skip_all, err(Debug))]
    pub async fn open(dir: &Path, shard: &str) -> Result<Self, ServerError> {
        let index = OrderIndex {
            dir: dir.to_path_buf(),
            shard: shard.to_string(),
            deltas: RefCell::new(Deltas::default()),
            runs: RefCell::new(Rc::new(Vec::new())),
            retired: RefCell::new(Vec::new()),
            next_run: Cell::new(1),
            cache: RefCell::new(LruCache::new(NonZeroUsize::new(CACHE_PAGES).unwrap_or(NonZeroUsize::MIN))),
            leaves: RefCell::new(LeafPool::new()),
            chunks: RefCell::new(ChunkPool::new()),
            commits: Semaphore::new(1),
            marks: Semaphore::new(1),
            installs: Semaphore::new(1),
            reserved: RefCell::new(Vec::new()),
            merge_tasks: Rc::new(Semaphore::new(MERGE_TASKS)),
            closing: Cell::new(false),
            hold_at: Cell::new(MOST_RUNS),
            warned_runs: Cell::new(None),
            step: Cell::new(STEP),
            costs: Cell::new(StepCosts::SEED),
            key_cost: Cell::new(KeyCost::default()),
            figures: RefCell::new(OrderFigures::default()),
            memory: RefCell::new(None),
            charged: Cell::new(0),
            collisions: Cell::new(0),
            pending: RefCell::new(BTreeSet::new()),
            fresh: Cell::new(false),
            reconciled: Cell::new((0, 0)),
            mismatches: Cell::new(0),
            map: RefCell::new(None),
            warned_open: Cell::new(None),
            #[cfg(test)]
            fail_commits: Cell::new(0),
            #[cfg(test)]
            fail_merges: Cell::new(0),
            #[cfg(test)]
            merge_gate: RefCell::new(None),
            #[cfg(test)]
            absorb_ratio: Cell::new(None),
        };
        // the manifest's runs, each read back whole; one that cannot be read refuses the index
        let loaded = Manifest::load(&index.manifest_path()).await?;
        index.fresh.set(loaded.is_none());
        let manifest = loaded.unwrap_or_default();
        // and the tablets a change of their archives left marked (F165)
        *index.pending.borrow_mut() = pending::load(&index.pending_path()).await?;
        let mut budget = index.budget();
        let mut runs: Vec<Rc<OrderRun>> = Vec::with_capacity(manifest.runs.len());
        for (id, level) in &manifest.runs {
            let path = index.run_path(*id);
            let opened = match OrderRun::open(path.clone(), *id, &mut budget).await {
                Ok(run) if run.level == *level => Ok(run),
                Ok(run) => {
                    let _ = run.close(&mut budget, &index.chunks).await;
                    Err(corrupt(&path, "a run of another level than its manifest names"))
                }
                Err(error) => Err(error),
            };
            match opened {
                Ok(run) => runs.push(Rc::new(run)),
                Err(error) => {
                    // every run opened so far closed before the index is refused
                    for run in runs {
                        if let Ok(run) = Rc::try_unwrap(run) {
                            let _ = run.close(&mut budget, &index.chunks).await;
                        }
                    }
                    return Err(error);
                }
            }
        }
        // a run file the manifest does not name is a commit or a merge a crash cut short
        for (id, path) in index.run_files() {
            if !manifest.runs.iter().any(|(named, _)| *named == id) {
                glommio::io::remove(&path).await?;
            }
        }
        if let Err(error) = glommio::io::remove(index.temp_manifest_path()).await {
            if !is_not_found(&error) {
                return Err(error.into());
            }
        }
        // the runs installed and the next id past every one named
        {
            let mut figures = index.figures.borrow_mut();
            figures.runs = runs.len() as u64;
            figures.runs_max = figures.runs;
        }
        *index.runs.borrow_mut() = Rc::new(runs);
        index.next_run.set(manifest.next_run.max(1));
        index.costs.set(budget.costs());
        Ok(index)
    }

    /// A run's file
    ///
    /// # Arguments
    ///
    /// * `id` - The run's id
    fn run_path(&self, id: u64) -> PathBuf {
        // named for its shard, apart from the map's own runs
        self.dir.join(format!("{}.order-run-{id}", self.shard))
    }

    /// The manifest's file
    fn manifest_path(&self) -> PathBuf {
        // beside its runs
        self.dir.join(format!("{}.order-manifest", self.shard))
    }

    /// Where a manifest is written before it is renamed over the last
    fn temp_manifest_path(&self) -> PathBuf {
        // beside the manifest
        self.dir.join(format!("{}.order-manifest.tmp", self.shard))
    }

    /// The tablets left marked's file (F165)
    fn pending_path(&self) -> PathBuf {
        // beside the manifest
        self.dir.join(format!("{}.order-pending", self.shard))
    }

    /// Where the tablets marked are written before they are renamed over the last (F165)
    fn temp_pending_path(&self) -> PathBuf {
        // beside the file
        self.dir.join(format!("{}.order-pending.tmp", self.shard))
    }

    /// Remove one of an index's files, a file already gone being removed (F165)
    ///
    /// # Arguments
    ///
    /// * `path` - The file
    ///
    /// # Errors
    ///
    /// The removal failed for any reason but the file being gone.
    pub async fn remove_file(path: &Path) -> Result<(), ServerError> {
        match glommio::io::remove(path).await {
            Ok(()) => Ok(()),
            Err(error) if run::is_not_found(&error) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Every file an executor's order index of a table keeps in its directory, for a rehome that removes
    /// them so its start makes the index again from its archives (F165)
    ///
    /// # Arguments
    ///
    /// * `dir` - The table's map directory
    /// * `shard` - The executor's shard name
    #[must_use]
    pub fn files(dir: &Path, shard: &str) -> Vec<PathBuf> {
        // its runs, its manifest and its pending tablets, each with a temp file a save may leave
        let prefix = format!("{shard}.order-");
        let mut files = Vec::new();
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                if entry.file_name().to_string_lossy().starts_with(&prefix) {
                    files.push(entry.path());
                }
            }
        }
        files
    }

    /// Whether the index was opened with no manifest, so its table's archives may hold partitions it
    /// has no entry for: never committed, or its files lost or removed by a rehome (F165)
    #[must_use]
    pub fn opened_fresh(&self) -> bool {
        self.fresh.get()
    }

    /// The tablets whose entries are being made again from their archives (F165)
    #[must_use]
    pub fn pending(&self) -> Vec<u16> {
        self.pending.borrow().iter().copied().collect()
    }

    /// Whether a tablet's entries are being made again, so a read of them is refused for now (F165)
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn is_pending(&self, tablet: u16) -> bool {
        // nothing marked: one borrow and an empty check
        let pending = self.pending.borrow();
        !pending.is_empty() && pending.contains(&tablet)
    }

    /// Mark tablets durably before their archives change without their writes applied, so a crash
    /// before their entries are made again makes them again at the next open (F165)
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    ///
    /// # Errors
    ///
    /// The marks could not be saved, and nothing may change their archives.
    pub async fn mark_pending(&self, tablets: &[u16]) -> Result<(), ServerError> {
        self.pending.borrow_mut().extend(tablets.iter().copied());
        self.save_pending().await
    }

    /// Save the tablets marked as they stand once this save's turn comes, one save at a time, so the last
    /// save is always of the newest set (Resolved #440)
    async fn save_pending(&self) -> Result<(), ServerError> {
        let _turn = self.marks.acquire_permit(1).await?;
        let marked = self.pending.borrow().clone();
        pending::save(&self.dir, &self.pending_path(), &self.temp_pending_path(), &marked).await
    }

    /// Clear tablets' marks durably once their entries are made again and committed (F165)
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    ///
    /// # Errors
    ///
    /// The marks could not be saved; they stay, and the next open makes the tablets again.
    pub async fn clear_pending(&self, tablets: &[u16]) -> Result<(), ServerError> {
        {
            let mut pending = self.pending.borrow_mut();
            for tablet in tablets {
                pending.remove(tablet);
            }
        }
        self.save_pending().await
    }

    /// Make some tablets' entries agree with what their archives hold: every map committed first, each
    /// tablet's live entries read in order and held to the entries its partitions make, and the
    /// difference put and removed at generation zero, below every map a later write makes, then
    /// committed (F165)
    ///
    /// The caller holds every write to the tablets back until this returns: an install or a drop on the
    /// compactor's task before its shard hears of it, a start before its groups start, a scrub inside
    /// its group's apply. A write applied after, at any generation of one and up, outranks what this
    /// put, as the log replayed after an install must.
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    /// * `expected` - Each live partition's entry, its encoding, identity and cover, of those tablets
    ///   alone, in any order
    ///
    /// # Errors
    ///
    /// A commit or an index page that failed; the tablets stay marked for the next try.
    pub async fn reconcile(
        &self,
        tablets: &[u16],
        mut expected: Vec<(Vec<u8>, u64, Vec<u8>)>,
    ) -> Result<(u64, u64), ServerError> {
        // every map's entries committed, so the difference below outranks every run and is
        // outranked by every map a later write opens
        self.commit(Through::All).await?;
        expected.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let (mut put, mut removed) = (0u64, 0u64);
        let mut tablets: Vec<u16> = tablets.to_vec();
        tablets.sort_unstable();
        tablets.dedup();
        let count = tablets.len() as u64;
        let mut read = RangeRead::default();
        for tablet in tablets {
            // the tablet's entries, its encodings beginning with its two bytes
            let lower = tablet.to_be_bytes().to_vec();
            let upper = tablet.saturating_add(1).to_be_bytes().to_vec();
            let mut actual: Vec<(Vec<u8>, u64, Vec<u8>)> = Vec::new();
            let mut from = lower.clone();
            loop {
                self.range(&from, &upper, 4096, &mut read).await?;
                for at in 0..read.len() {
                    actual.push((read.key(at).to_vec(), read.id(at), read.cover(at).to_vec()));
                }
                match read.resume() {
                    Some(resume) => from = resume.to_vec(),
                    None => break,
                }
            }
            // the tablet's expected entries, a slice of the sorted whole
            let start = expected.partition_point(|entry| entry.0.as_slice() < lower.as_slice());
            let end = expected.partition_point(|entry| entry.0.as_slice() < upper.as_slice());
            let wanted = &expected[start..end];
            // both sorted: an entry wanted and missing or different is put, one held and not wanted removed
            let (mut want, mut have) = (wanted.iter().peekable(), actual.iter().peekable());
            loop {
                match (want.peek(), have.peek()) {
                    (Some(w), Some(h)) if w.0 == h.0 => {
                        if w.1 != h.1 || w.2 != h.2 {
                            self.put(&w.0, w.1, &w.2, 0).map_err(|error| ServerError::GlommioGeneric(format!("{error:?}")))?;
                            put += 1;
                        }
                        want.next();
                        have.next();
                    }
                    (Some(w), Some(h)) if w.0 < h.0 => {
                        self.put(&w.0, w.1, &w.2, 0).map_err(|error| ServerError::GlommioGeneric(format!("{error:?}")))?;
                        put += 1;
                        want.next();
                    }
                    (_, Some(h)) => {
                        self.remove(&h.0, 0).map_err(|error| ServerError::GlommioGeneric(format!("{error:?}")))?;
                        removed += 1;
                        have.next();
                    }
                    (Some(w), None) => {
                        self.put(&w.0, w.1, &w.2, 0).map_err(|error| ServerError::GlommioGeneric(format!("{error:?}")))?;
                        put += 1;
                        want.next();
                    }
                    (None, None) => break,
                }
            }
        }
        // and what was put or removed made durable before any mark is cleared
        self.commit(Through::All).await?;
        let (made, changed) = self.reconciled.get();
        self.reconciled.set((made + count, changed + put + removed));
        Ok((put, removed))
    }

    /// Every run file of this index in its directory, with its id
    fn run_files(&self) -> Vec<(u64, PathBuf)> {
        // named for its shard and its id, so another shard's run never matches
        let prefix = format!("{}.order-run-", self.shard);
        let mut runs = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if let Some(id) = name.strip_prefix(&prefix).and_then(|id| id.parse::<u64>().ok()) {
                    runs.push((id, entry.path()));
                }
            }
        }
        runs
    }

    /// Set how long a step of a commit or a merge may run; zero yields at every page
    ///
    /// # Arguments
    ///
    /// * `step` - The step's length by the wall
    pub fn set_step(&self, step: Duration) {
        self.step.set(step);
    }

    /// A budget for a commit's, a merge's or a close's steps, from what this index's units have cost
    fn budget(&self) -> Budget {
        // the step as set, and the costs its budgets have learned
        Budget::new(self.step.get(), self.costs.get())
    }

    /// What each kind of a step's units has cost, as its budgets have learned them
    #[must_use]
    pub fn step_costs(&self) -> StepCosts {
        self.costs.get()
    }

    /// Set what each kind of a step's units costs, for a test that holds the steps to costs of its own
    ///
    /// # Arguments
    ///
    /// * `costs` - Every kind's cost
    #[cfg(test)]
    pub fn set_step_costs(&self, costs: StepCosts) {
        self.costs.set(costs);
    }

    /// What a key its ordered pages' steps look at has cost, as those steps have taught it
    /// ([item 468](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
    #[must_use]
    pub fn key_cost(&self) -> KeyCost {
        self.key_cost.get()
    }

    /// Teach what a key its ordered pages' steps look at costs, from a step that read its range (item 468)
    ///
    /// # Arguments
    ///
    /// * `cpu_ns` - How long the step's holds held its shard on its thread's own cpu, together
    /// * `keys` - The keys its range looked at, live and removed
    pub fn learn_key_cost(&self, cpu_ns: u64, keys: u64) {
        // learned on a copy, then kept
        let mut cost = self.key_cost.get();
        cost.learn(cpu_ns, keys);
        self.key_cost.set(cost);
    }

    /// Charge the delta's bytes to a shard's memory, beside its table's rows, from now on
    ///
    /// The delta cannot be evicted: only a commit frees it, so a shard past its memory sees it as
    /// what eviction cannot free ([F164](../../../../../../docs/src/features/order-index-at-apply.md)).
    ///
    /// # Arguments
    ///
    /// * `memory` - The shard's memory usage
    pub fn charge_to(&self, memory: Arc<RefCell<usize>>) {
        // whatever the delta holds now is charged at once
        *self.memory.borrow_mut() = Some(memory);
        let bytes = self.deltas.borrow().bytes;
        self.settle_charge(bytes);
    }

    /// Move the shard's memory by what the delta's bytes moved since they were last charged
    ///
    /// # Arguments
    ///
    /// * `bytes` - The delta's bytes now
    fn settle_charge(&self, bytes: u64) {
        // nothing charged until a table names its memory
        let memory = self.memory.borrow();
        let Some(memory) = memory.as_ref() else {
            return;
        };
        let charged = self.charged.replace(bytes);
        let mut usage = memory.borrow_mut();
        let (bytes, charged) = (usize::try_from(bytes).unwrap_or(usize::MAX), usize::try_from(charged).unwrap_or(usize::MAX));
        *usage = if bytes >= charged {
            usage.saturating_add(bytes - charged)
        } else {
            usage.saturating_sub(charged - bytes)
        };
    }

    /// Count an insert its table refused `KeyCollision` (F164)
    pub fn note_collision(&self) {
        self.collisions.set(self.collisions.get() + 1);
    }

    /// Its figures as a node's stats carry them (F164)
    #[must_use]
    pub fn stats(&self) -> crate::shared::protocol::stats::OrderStats {
        let figures = self.figures();
        crate::shared::protocol::stats::OrderStats {
            indexes: 1,
            delta_bytes: figures.delta_bytes,
            delta_peak: figures.delta_peak,
            open_generations: figures.open_generations,
            open_generations_peak: figures.open_generations_peak,
            runs: figures.runs,
            commits: figures.commits,
            committed_entries: figures.committed_entries,
            merges: figures.merges,
            merged_entries: figures.merged_entries,
            collisions: self.collisions.get(),
            reconciled_tablets: self.reconciled.get().0,
            reconciled_entries: self.reconciled.get().1,
            mismatches: self.mismatches.get(),
            pending_tablets: self.pending.borrow().len() as u64,
            runs_max: figures.runs_max,
            page_reads: figures.page_reads,
            page_hits: figures.page_hits,
        }
    }

    /// Name the archive map the index lies beside, whose device's pace its ordered pages' reads take (F166)
    ///
    /// # Arguments
    ///
    /// * `map` - The map
    pub fn set_map(&self, map: std::sync::Weak<super::map::ArchiveMap>) {
        *self.map.borrow_mut() = Some(map);
    }

    /// The pace of the device the index lies on, beside its table's maps, if its node paces its scans
    /// (F166): never its archives' device's, which is another where the roots are apart
    /// ([Resolved #443](../../../../../../../docs/src/appendix/resolved/ordered-index-paced-by-its-own-device.md))
    #[must_use]
    pub fn pace(&self) -> Option<std::sync::Arc<crate::server::scans::TablePace>> {
        let map = self.map.borrow().as_ref()?.upgrade()?;
        map.maps_pace().cloned()
    }

    /// Count entries a scrub found disagreeing with their rows (F165)
    ///
    /// # Arguments
    ///
    /// * `wrong` - How many
    pub fn note_mismatches(&self, wrong: u64) {
        self.mismatches.set(self.mismatches.get() + wrong);
    }

    /// Its figures, counted since it was opened, with what its pools hold now
    #[must_use]
    pub fn figures(&self) -> OrderFigures {
        // the counts kept, and the pools read as they stand
        OrderFigures {
            pooled_leaves: self.leaves.borrow().len() as u64,
            pooled_chunks: self.chunks.borrow().len() as u64,
            ..*self.figures.borrow()
        }
    }

    /// Keep a live partition's entry, in the map of its write's generation
    ///
    /// # Arguments
    ///
    /// * `key` - Its encoding
    /// * `id` - Its partition's identity
    /// * `cover` - Its covered fields' bytes
    /// * `generation` - The generation its write lies in, any at any time
    ///
    /// # Errors
    ///
    /// An encoding past [`MAX_KEY`] or a cover past [`MAX_COVER`] is refused by name and nothing is kept.
    pub fn put(&self, key: &[u8], id: u64, cover: &[u8], generation: u64) -> Result<(), OrderRefusal> {
        // held to the bounds a page holds, then kept
        admit(key, cover)?;
        self.keep(
            key,
            OrderValue::Live {
                id,
                cover: Cover::new(cover),
            },
            generation,
        );
        Ok(())
    }

    /// Keep a removed partition's entry, in the map of its write's generation
    ///
    /// # Arguments
    ///
    /// * `key` - Its encoding
    /// * `generation` - The generation its write lies in, any at any time
    ///
    /// # Errors
    ///
    /// An encoding past [`MAX_KEY`] is refused by name and nothing is kept.
    pub fn remove(&self, key: &[u8], generation: u64) -> Result<(), OrderRefusal> {
        // held to the bounds a page holds, then kept
        admit(key, &[])?;
        self.keep(key, OrderValue::Removed, generation);
        Ok(())
    }

    /// Keep an entry in its generation's open map, made if there is none
    ///
    /// # Arguments
    ///
    /// * `key` - Its encoding, within its bound
    /// * `value` - What it says
    /// * `generation` - Its write's generation
    fn keep(&self, key: &[u8], value: OrderValue, generation: u64) {
        let mut deltas = self.deltas.borrow_mut();
        // the open map of this generation, the newest map nearly always
        let found = deltas.maps.iter().rposition(|map| map.generation == generation && !map.sealed);
        let at = if let Some(at) = found {
            at
        } else {
            // a new map, placed by its generation and then by when it was made
            let seq = deltas.next_seq;
            deltas.next_seq += 1;
            let at = deltas.maps.partition_point(|map| (map.generation, map.seq) < (generation, seq));
            deltas.maps.insert(
                at,
                DeltaMap {
                    generation,
                    seq,
                    sealed: false,
                    entries: self.leaves.borrow_mut().take_tree(),
                    bytes: 0,
                },
            );
            at
        };
        // the entry kept, its charge moved by what it replaced
        let added = value.heap_bytes() as u64;
        let key_heap = OrderKey::heap_bytes_of(key) as u64;
        let map = &mut deltas.maps[at];
        let (before, after) = match map.entries.insert(key, value, &mut self.leaves.borrow_mut()) {
            Some(old) => (map.bytes, map.bytes.saturating_sub(old.heap_bytes() as u64) + added),
            None => (map.bytes, map.bytes + ENTRY_CHARGE + key_heap + added),
        };
        map.bytes = after;
        deltas.bytes = deltas.bytes - before + after;
        // the delta's figures
        let (bytes, open) = (deltas.bytes, deltas.open());
        drop(deltas);
        let mut figures = self.figures.borrow_mut();
        figures.delta_bytes = bytes;
        figures.delta_peak = figures.delta_peak.max(bytes);
        figures.open_generations = open;
        figures.open_generations_peak = figures.open_generations_peak.max(open);
        drop(figures);
        // and the shard's memory moved with it
        self.settle_charge(bytes);
        // a delta holding many generations open is a compaction behind its segments, and every
        // probe walks each of its maps: said, at most every ten seconds (F164)
        if open > OPEN_GENERATIONS_WARN {
            let due = self.warned_open.get().is_none_or(|last| last.elapsed() >= Duration::from_secs(10));
            if due {
                self.warned_open.set(Some(Instant::now()));
                event!(Level::WARN, msg = "an order index's delta holds many generations open; its compactions are behind", open, delta_bytes = bytes);
            }
        }
    }

    /// Look an encoding up in memory alone: the delta's maps newest first, then each run whose filter
    /// lets it through and whose page is cached, newest first
    ///
    /// # Arguments
    ///
    /// * `key` - The encoding
    #[must_use]
    pub fn probe(&self, key: &[u8]) -> Probe {
        // the delta is newest, its maps by generation and then by when they were made
        {
            let deltas = self.deltas.borrow();
            for map in deltas.maps.iter().rev() {
                if let Some(value) = map.entries.get(key) {
                    return match value {
                        OrderValue::Live { id, .. } => Probe::Live(*id),
                        OrderValue::Removed => Probe::Removed,
                    };
                }
            }
        }
        // then the runs, each ruled out by its filter before its directory is searched
        let hash = key_hash(key);
        let runs = self.runs.borrow().clone();
        let mut cache = self.cache.borrow_mut();
        for run in runs.iter() {
            if !run.may_contain(hash) {
                continue;
            }
            let Some(page) = run.page_for(key) else {
                continue;
            };
            // a page not cached is a read a lookup in memory cannot make
            let Some(bytes) = cache.get(&(run.id, page)) else {
                return Probe::Unknown;
            };
            let view = PageView::trusted(bytes);
            if let Some(at) = view.find(key) {
                return match view.entry(at).1 {
                    EntryRef::Live { id, .. } => Probe::Live(id),
                    EntryRef::Removed => Probe::Removed,
                };
            }
        }
        Probe::Absent
    }

    /// One page of a run, from the cache or read and checked, counted where it came from
    ///
    /// # Arguments
    ///
    /// * `run` - The run
    /// * `page` - The page
    /// * `out` - The range counting what it read
    async fn page(&self, run: &OrderRun, page: u32, out: &mut RangeRead) -> Result<Rc<[u8]>, ServerError> {
        // cached, or read and kept, no borrow held across the read
        let cached = self.cache.borrow_mut().get(&(run.id, page)).cloned();
        if let Some(bytes) = cached {
            // counted on the range and on the index alike (item 484)
            out.page_hits += 1;
            self.figures.borrow_mut().page_hits += 1;
            return Ok(bytes);
        }
        // a scan's page reads in its place among its device's scan reads, none once its waiter gave it up
        // (item 449)
        let place = match &out.places {
            Some((device, watch, at)) => match device.read_at(INDEX_PAGE_BYTES, watch.as_deref(), *at).await {
                Some(place) => Some(place),
                None => return Err(ServerError::GlommioGeneric("an index read's page was given up by its waiter".to_string())),
            },
            None => None,
        };
        let read = run.read_page(page).await;
        drop(place);
        let read = read?;
        // counted on the range and on the index alike (item 484)
        out.page_reads += 1;
        self.figures.borrow_mut().page_reads += 1;
        // copied into the buffer of the page a full cache lets go of, when nothing else holds it, so a read into a full
        // cache asks the allocator for nothing and gives it nothing back: a Zen1 host's allocator returned memory to
        // its kernel inside those calls, 140 to 220 µs on the shard's own cpu (item 487)
        let mut cache = self.cache.borrow_mut();
        let let_go = match cache.len() >= cache.cap().get() {
            true => cache.pop_lru().map(|(_, bytes)| bytes),
            false => None,
        };
        let bytes = match written_over(let_go, &read) {
            Some(bytes) => bytes,
            None => {
                #[cfg(test)]
                PAGE_BUFFERS.with(|count| count.set(count.get() + 1));
                Rc::from(&read[..])
            }
        };
        cache.put((run.id, page), bytes.clone());
        Ok(bytes)
    }

    /// Bring a range's cursor to its first entry at or above the lower bound, or past its run
    ///
    /// # Arguments
    ///
    /// * `cursor` - The cursor
    /// * `lower` - The range's lower bound
    /// * `out` - The range counting what it read
    async fn fill(&self, cursor: &mut RangeCursor, lower: &[u8], out: &mut RangeRead) -> Result<(), ServerError> {
        loop {
            if cursor.done {
                return Ok(());
            }
            // the page in hand, at an entry at or above the lower bound since it was taken
            if let Some(bytes) = &cursor.bytes {
                if cursor.at < PageView::trusted(bytes).len() {
                    return Ok(());
                }
                cursor.page += 1;
                cursor.bytes = None;
                cursor.at = 0;
            }
            // the next page, or the run is done
            if cursor.page >= cursor.run.pages {
                cursor.done = true;
                return Ok(());
            }
            let run = cursor.run.clone();
            let bytes = self.page(&run, cursor.page, out).await?;
            // searched for its first entry at or above the lower bound once, as it is taken, never again for each
            // entry the range takes: only the run's first page holds any below it (item 468)
            #[cfg(test)]
            LOWER_BOUNDS.with(|count| count.set(count.get() + 1));
            cursor.at = PageView::trusted(&bytes).lower_bound(lower);
            cursor.bytes = Some(bytes);
        }
    }

    /// The live entries from a lower bound to an upper one, in key order, at most some, into buffers
    /// the caller keeps; the delta's maps' and every run's merged, the newest of each key kept and a
    /// removal passed over
    ///
    /// The delta is copied and the runs taken before anything is awaited, so an apply, a commit or a
    /// merge under the range changes nothing it reads. The copy is held to what the range can answer
    /// ([item 462](../../../../../../../docs/src/appendix/resolved/ordered-range-copy-held-to-its-answer.md)):
    /// the maps are copied merged, the newest map's entry of each encoding, until the copy holds as many live
    /// entries as the range answers or as many removals as it passes over, however many maps hold the range
    /// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md)),
    /// and a copy that stopped with more of the range in a map stops the range at the last encoding it copied,
    /// saying where to ask again (`RangeRead::resume`): past it a run's entry could be shadowed by a delta's
    /// entry the range never copied. It stops too once it has passed over its share of removals.
    ///
    /// # Arguments
    ///
    /// * `lower` - The lower bound, inclusive
    /// * `upper` - The upper bound, exclusive
    /// * `limit` - The most live entries to hand back
    /// * `out` - Where they go
    ///
    /// # Errors
    ///
    /// A run's page that cannot be read, or whose checks fail, refuses the range.
    pub async fn range(&self, lower: &[u8], upper: &[u8], limit: usize, out: &mut RangeRead) -> Result<(), ServerError> {
        // the time it may hold its thread counts from now, its copy of the delta's maps within it (item 487)
        let until = out.held_to.map(|(time, least)| RangeUntil { at: Instant::now() + time, time, least });
        // the delta copied and the runs pinned in one step, then the runs read, stopping for its time if it has one
        let Some(pinned) = self.begin_range(lower, upper, limit, REMOVALS_A_RANGE, out) else {
            return Ok(());
        };
        out.until = until;
        self.finish_range(pinned, lower, upper, limit, REMOVALS_A_RANGE as u64, out).await
    }

    /// Every live entry between two encodings as the index holds them now, read whole however many it
    /// passes over: the delta copied and the runs pinned at once, read after
    /// ([F165](../../../../../../docs/src/features/order-index-carried.md))
    ///
    /// What a scrub's check of its tablets takes at its cut, the copy and the pin on the loop where the
    /// cut is, and the read off it. Holds the delta's every entry of the range in the buffers until read.
    ///
    /// # Arguments
    ///
    /// * `lower` - The lower bound, inclusive
    /// * `upper` - The upper bound, exclusive
    /// * `out` - Where the copy, and once read every live entry, go
    #[must_use]
    pub fn snapshot(&self, lower: &[u8], upper: &[u8], out: &mut RangeRead) -> Option<PinnedRuns> {
        // shares no map reaches, so every entry of the range is copied
        self.begin_range(lower, upper, usize::MAX / 2, usize::MAX, out)
    }

    /// Read a snapshot's runs and merge them with its copy, every live entry of its range answered
    /// whatever it passes over (F165)
    ///
    /// # Arguments
    ///
    /// * `pinned` - The runs the snapshot pinned
    /// * `lower` - The lower bound it was taken with
    /// * `upper` - The upper bound it was taken with
    /// * `out` - The buffers it was taken into
    ///
    /// # Errors
    ///
    /// A run's page that cannot be read, or whose checks fail.
    pub async fn read_snapshot(&self, pinned: PinnedRuns, lower: &[u8], upper: &[u8], out: &mut RangeRead) -> Result<(), ServerError> {
        self.finish_range(pinned, lower, upper, usize::MAX / 2, u64::MAX, out).await
    }

    /// A range's first step: the delta's maps' share of it copied, merged, and the runs pinned, with nothing awaited
    ///
    /// The maps are merged by their cursors, the least encoding at their heads taken in turn and the newest map's entry
    /// of it copied, every older map's passed over, until the copy holds as many live entries as the range hands back or
    /// as many removals as it passes over: the range answers or counts every one of them, so it can take no more of the
    /// delta whatever its maps, and the copy comes out in key order, one entry a key, with nothing to sort
    /// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md)). A copy that
    /// stopped with more of the range at a head bounds what the range answers to the last encoding it copied. The copies
    /// each map keeps of its least and greatest encodings rule it in or out, start a map wholly at or above the lower
    /// bound at its first entry and order its head there, so only a map the lower bound falls inside is searched and
    /// only a map the copy takes from has its leaves read.
    ///
    /// Returns none for a range that holds nothing to read.
    ///
    /// # Arguments
    ///
    /// * `lower` - The lower bound, inclusive
    /// * `upper` - The upper bound, exclusive
    /// * `limit` - The most live entries the range will hand back
    /// * `max_removed` - The most removals it passes over
    /// * `out` - Where the copies go
    fn begin_range(
        &self,
        lower: &[u8],
        upper: &[u8],
        limit: usize,
        max_removed: usize,
        out: &mut RangeRead,
    ) -> Option<PinnedRuns> {
        out.clear();
        if lower >= upper || limit == 0 {
            return None;
        }
        // a range passes over one removal at least, so a copy that stops has always copied the encoding it bounds by
        let max_removed = max_removed.max(1);
        // the runs as they stand, and the maps' merged share of the range copied, in one step
        let runs = self.runs.borrow().clone();
        let deltas = self.deltas.borrow();
        let maps = deltas.maps.as_slice();
        // each map's first entry at or above the lower bound that lies below the upper one, a heap of them least first,
        // in the buffer the caller keeps
        let mut heads = std::mem::take(&mut out.heads);
        heads.clear();
        for (place, map) in maps.iter().enumerate() {
            // a map wholly above the range or wholly below its lower bound holds none of it, and one wholly at or above
            // the lower bound begins at its first entry: only a map the lower bound falls inside is searched (item 486)
            let Some(least) = map.entries.first_key().map(OrderKey::as_bytes) else {
                continue;
            };
            if least >= upper {
                continue;
            }
            // truncation cannot happen: an index holds far fewer maps than a u32 counts
            #[allow(clippy::cast_possible_truncation)]
            let place = place as u32;
            if least >= lower {
                // its first entry, which lies below the upper bound
                heads.push(MapHead { map: place, cursor: map.entries.start(), first: true });
            } else if map.entries.last_key().is_some_and(|last| last.as_bytes() >= lower) {
                // the lower bound falls inside it: its first entry at or above the bound, if that is below the upper
                let cursor = map.entries.seek(Bound::Included(lower));
                if map.entries.at(cursor).is_some_and(|(key, _)| key.as_bytes() < upper) {
                    heads.push(MapHead { map: place, cursor, first: false });
                }
            }
        }
        for at in (0..heads.len() / 2).rev() {
            sift_down(maps, &mut heads, at);
        }
        // the least encoding at the heads in turn, until the copy holds what the range can use (item 486)
        let (mut live, mut removed, mut horizon) = (0usize, 0usize, false);
        while let Some(first) = heads.first().copied() {
            // stopped with more of the range at a head, past which the range answers nothing
            if live == limit || removed == max_removed {
                horizon = horizon_at_last(out);
                break;
            }
            // one map left: its entries in order to the range's end, with no other head to order them against
            if heads.len() == 1 {
                let entries = &maps[first.map as usize].entries;
                let mut cursor = first.cursor;
                while let Some((key, value)) = entries.at(cursor) {
                    // the range's end, or what the range can use copied with more of it left
                    let key = key.as_bytes();
                    if key >= upper {
                        break;
                    }
                    if live == limit || removed == max_removed {
                        horizon = horizon_at_last(out);
                        break;
                    }
                    // copied and counted, then the map's next entry
                    copy_entry(out, key, value);
                    match value {
                        OrderValue::Live { .. } => live += 1,
                        OrderValue::Removed => removed += 1,
                    }
                    cursor = entries.next(cursor);
                }
                break;
            }
            // the newest map's entry of the least encoding, copied
            let Some((key, value)) = maps[first.map as usize].entries.at(first.cursor) else {
                break;
            };
            let key = key.as_bytes();
            copy_entry(out, key, value);
            match value {
                OrderValue::Live { .. } => live += 1,
                OrderValue::Removed => removed += 1,
            }
            // and every head at it moved past it, the older maps' entries of it shadowed by the one copied
            while heads.first().is_some_and(|head| head_key(maps, head) == key) {
                advance_first(maps, &mut heads, upper);
            }
        }
        // the heap's buffer kept for the next range
        heads.clear();
        out.heads = heads;
        out.horizon_set = horizon;
        Some(PinnedRuns(runs))
    }

    /// A range's second step: its pinned runs read and merged with its copies, in key order
    ///
    /// # Arguments
    ///
    /// * `pinned` - The runs its first step pinned
    /// * `lower` - The lower bound, inclusive
    /// * `upper` - The upper bound, exclusive
    /// * `limit` - The most live entries to hand back
    /// * `max_removed` - The removals it passes over before it stops and says where to resume
    /// * `out` - Its copies, and where the entries go
    async fn finish_range(
        &self,
        pinned: PinnedRuns,
        lower: &[u8],
        upper: &[u8],
        limit: usize,
        max_removed: u64,
        out: &mut RangeRead,
    ) -> Result<(), ServerError> {
        let PinnedRuns(runs) = pinned;
        let horizon = out.horizon_set;
        // when it stops for its time, if it is held to one: never for a snapshot, whose first step left none (item 487)
        let mut until = out.until;
        // every run from its first entry at or above the lower bound, into the cursors the caller's buffers keep
        // (item 462)
        let mut cursors = std::mem::take(&mut out.cursors);
        cursors.clear();
        cursors.extend(runs.iter().map(|run| RangeCursor {
            run: run.clone(),
            page: run.seek(lower),
            at: 0,
            bytes: None,
            done: run.pages == 0,
        }));
        let reads = out.page_reads;
        for cursor in &mut cursors {
            self.fill(cursor, lower, out).await?;
        }
        // a read of a page off a device gave the thread up, so the range's time counts from its return (item 487)
        if out.page_reads > reads {
            if let Some(until) = until.as_mut() {
                until.restart();
            }
        }
        let mut next_copied = 0usize;
        // the keys it has taken, past its fewest of which it reads the clock every sixteenth (item 487)
        let mut looked = 0usize;
        // the encoding being taken, copied so the cursors can move past it, its buffer the caller's
        let mut taken = std::mem::take(&mut out.taken);
        let answered = loop {
            // the least encoding the delta's next copy and every run's head are at, within the bounds
            let mut least: Option<&[u8]> = None;
            let within = |key: &[u8], horizon_key: &[u8]| key < upper && (!horizon || key <= horizon_key);
            if let Some(entry) = out.copied.get(next_copied) {
                let key = &out.copied_keys[entry.key.0 as usize..entry.key.1 as usize];
                if within(key, &out.horizon) {
                    least = Some(key);
                }
            }
            for cursor in &cursors {
                if let Some((key, _)) = cursor.head() {
                    if within(key, &out.horizon) && least.is_none_or(|least| key < least) {
                        least = Some(key);
                    }
                }
            }
            let Some(least) = least else {
                // the range is answered to its upper bound, or to where every map was copied
                if horizon {
                    taken.clear();
                    taken.extend_from_slice(&out.horizon);
                    out.stop_at(&taken);
                }
                break Ok(());
            };
            taken.clear();
            taken.extend_from_slice(least);
            // a test's stretch of each key the range takes, on its thread's cpu
            crate::server::faults::stretch_index_key();
            // the delta's copy is newer than every run, then the runs newest first
            let mut winner: Option<(u64, bool)> = None;
            if let Some(entry) = out.copied.get(next_copied).copied() {
                if &out.copied_keys[entry.key.0 as usize..entry.key.1 as usize] == taken.as_slice() {
                    winner = Some((entry.id, entry.removed));
                    next_copied += 1;
                    if !entry.removed {
                        out.push_copied(&taken, &entry);
                    }
                }
            }
            // every run whose head is at the encoding moves past it, the newest's entry answered if the delta's was
            // not; only a cursor that moved can have stepped past its page, so only it is filled, never every run's
            // for every entry taken
            // ([item 468](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
            let mut filled = Ok(());
            for cursor in &mut cursors {
                let moved = match cursor.head() {
                    Some((key, entry)) if key == taken.as_slice() => {
                        if winner.is_none() {
                            match entry {
                                EntryRef::Live { id, cover } => {
                                    winner = Some((id, false));
                                    out.push(&taken, id, cover);
                                }
                                EntryRef::Removed => winner = Some((0, true)),
                            }
                        }
                        true
                    }
                    _ => false,
                };
                // a cursor that stepped past its page reads its next
                if moved {
                    cursor.at += 1;
                    let reads = out.page_reads;
                    filled = self.fill(cursor, lower, out).await;
                    if filled.is_err() {
                        break;
                    }
                    // a read of a page off a device gave the thread up, so its time counts from its return (item 487)
                    if out.page_reads > reads {
                        if let Some(until) = until.as_mut() {
                until.restart();
            }
                    }
                }
            }
            if filled.is_err() {
                break filled;
            }
            // the answer full, or its share of removals passed over, stops it here
            if winner.is_some_and(|(_, removed)| removed) {
                out.removed += 1;
            }
            if out.len() >= limit || out.removed >= max_removed {
                out.stop_at(&taken);
                break Ok(());
            }
            // past its time, once it has taken its fewest keys and at every sixteenth, it stops here as a full answer
            // does, to be asked again from just above: its keys cost more than its step was sized for (item 487)
            looked += 1;
            if let Some(until) = until {
                if looked >= until.least && looked % TIMED_EVERY == 0 && Instant::now() >= until.at {
                    out.timed_out = true;
                    out.stop_at(&taken);
                    break Ok(());
                }
            }
        };
        // the buffers kept for the next range, the cursors emptied so no run nor page is held past it
        out.taken = taken;
        cursors.clear();
        out.cursors = cursors;
        answered
    }

    /// Commit every map of the delta at or below a point to a run, durably, before the caller reports
    /// its job done
    ///
    /// A commit waits for one under way and never skips: a skipped job would report done with its
    /// entries in memory alone. It seals every open map the point covers, and takes any a failed commit
    /// left sealed, writes them into one run a step at a time, the newest map's entry of a key kept,
    /// and syncs it; saves a manifest naming it; and only then installs the run and takes the maps,
    /// with nothing awaited between, so a read finds each entry in a map or a run throughout. A failure
    /// removes the run's file and leaves the maps sealed and readable for the commit that retries it.
    ///
    /// A commit whose run would pass the runs a manifest names first waits for a merge to make room, before
    /// it seals anything ([`OrderIndex::hold_for_room`]), so it is never refused for its index's runs.
    ///
    /// # Arguments
    ///
    /// * `through` - The point it commits to
    ///
    /// # Errors
    ///
    /// A run that cannot be written or synced, or a manifest that cannot be saved, refuses the commit with
    /// its maps left sealed and readable and no file of its own left behind: the caller's job fails, and
    /// its retry commits them.
    #[instrument(name = "OrderIndex::commit", skip_all, err(Debug))]
    pub async fn commit(&self, through: Through) -> Result<CommitReport, ServerError> {
        // one at a time, in turn
        let _turn = self.commits.acquire_permit(1).await?;
        let started = Instant::now();
        // its run's writes counted as Standard I/O on the device it lies on, beside its table's maps, until it
        // ends, so a scan's Bulk reads of the device give way to it (F175)
        let map = self.map.borrow().as_ref().and_then(std::sync::Weak::upgrade);
        let _writes = map.as_deref().map(|map| map.standard_writes(false));
        // room for its run in a manifest made first, by a merge, before anything is sealed (Resolved #448)
        self.hold_for_room().await?;
        let mut budget = self.budget();
        // every open map the point covers sealed, and the entries every sealed map holds counted
        let (keys, maps) = {
            let mut deltas = self.deltas.borrow_mut();
            for map in &mut deltas.maps {
                if !map.sealed && through.covers(map.generation) {
                    map.sealed = true;
                }
            }
            let sealed = deltas.maps.iter().filter(|map| map.sealed);
            (sealed.clone().map(|map| map.entries.len() as u64).sum::<u64>(), sealed.count())
        };
        if keys == 0 {
            // sealed maps of no entries are nothing to write, and are dropped
            self.deltas.borrow_mut().maps.retain(|map| !map.sealed);
            return Ok(CommitReport::default());
        }
        // the run, its filter and directory sized by the maps, written a step at a time
        let id = self.take_run_id();
        // truncation cannot happen: a commit's pages are bounded by its entries
        #[allow(clippy::cast_possible_truncation)]
        let pages = (keys as usize).div_ceil(64);
        let mut writer = RunWriter::create(self.run_path(id), id, 0, keys, pages, &mut budget, &self.chunks).await?;
        if let Err(error) = self.write_sealed(&mut writer, &mut budget).await {
            writer.abandon().await;
            return Err(error);
        }
        let Some(run) = writer.finish(&mut budget).await? else {
            return Ok(CommitReport::default());
        };
        let run = Rc::new(run);
        #[cfg(test)]
        if self.fail_commits.get() > 0 {
            self.fail_commits.set(self.fail_commits.get() - 1);
            self.discard(run, &mut budget).await;
            return Err(ServerError::GlommioGeneric("a test failed this commit".to_string()));
        }
        // the runs with this one newest, saved, then installed with the maps taken, in a step of its own
        budget.make_room(Unit::Turn).await;
        let sealed = {
            let _install = self.installs.acquire_permit(1).await?;
            let current = self.runs.borrow().clone();
            let mut next = Vec::with_capacity(current.len() + 1);
            next.push(run.clone());
            next.extend(current.iter().cloned());
            if let Err(error) = self.save_manifest(&next).await {
                drop(next);
                self.discard(run, &mut budget).await;
                return Err(error);
            }
            // nothing awaited from here until the maps are taken
            let runs = next.len() as u64;
            *self.runs.borrow_mut() = Rc::new(next);
            let mut deltas = self.deltas.borrow_mut();
            let (sealed, open): (Vec<DeltaMap>, Vec<DeltaMap>) = std::mem::take(&mut deltas.maps).into_iter().partition(|map| map.sealed);
            deltas.maps = open;
            let freed: u64 = sealed.iter().map(|map| map.bytes).sum();
            deltas.bytes -= freed.min(deltas.bytes);
            let (bytes, open) = (deltas.bytes, deltas.open());
            drop(deltas);
            let mut figures = self.figures.borrow_mut();
            figures.commits += 1;
            figures.committed_entries += run.entries;
            figures.committed_bytes += run.bytes;
            figures.runs = runs;
            figures.runs_max = figures.runs_max.max(runs);
            figures.delta_bytes = bytes;
            figures.open_generations = open;
            drop(figures);
            // the maps taken give their bytes back to the shard's memory
            self.settle_charge(bytes);
            // runs far past a level's three are merges behind the commits: said, at most every ten seconds
            if runs > RUNS_WARN && self.warn_of_runs_due() {
                event!(Level::WARN, msg = "an order index holds many runs; its merges are behind its commits", shard = %self.shard, runs);
            }
            sealed
        };
        let report = CommitReport {
            entries: run.entries,
            bytes: run.bytes,
            maps,
            wall_ns: 0,
        };
        drop(run);
        // the maps taken, dropped a step at a time, and the retired runs reaped in the same steps
        for map in sealed {
            drain(map.entries, &self.leaves, &mut budget).await;
        }
        self.reap(&mut budget).await;
        self.figures.borrow_mut().yields += budget.yields();
        self.costs.set(budget.costs());
        Ok(CommitReport {
            wall_ns: u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            ..report
        })
    }

    /// Write every sealed map's entries into a run in key order, the newest map's of each key kept: each map
    /// walked by a cursor kept from step to step, under one borrow of the maps at a time and none across a
    /// write or a yield, which a sealed map cannot change between, and every run of entries and every page
    /// begun only where its step has room for it
    ///
    /// # Arguments
    ///
    /// * `writer` - The run
    /// * `budget` - The budget its steps yield by
    async fn write_sealed(&self, writer: &mut RunWriter, budget: &mut Budget) -> Result<(), ServerError> {
        // every sealed map by when it was made, newest first, each walked from its first entry
        let mut walks: Vec<(u64, Cursor)> = {
            let deltas = self.deltas.borrow();
            deltas.maps.iter().rev().filter(|map| map.sealed).map(|map| (map.seq, map.entries.start())).collect()
        };
        budget.make_room(Unit::Entries).await;
        loop {
            let (mut full, mut done, mut room) = (false, false, true);
            {
                // the sealed maps this step walks, found again by when each was made, a few maps searched at each
                // look rather than gathered into a vector, so a step allocates nothing
                let deltas = self.deltas.borrow();
                let map_of = |seq: u64| deltas.maps.iter().find(|map| map.seq == seq).map(|map| &map.entries);
                if walks.iter().any(|(seq, _)| map_of(*seq).is_none()) {
                    return Err(ServerError::GlommioGeneric("an order index's sealed map was taken during its commit".to_string()));
                }
                let mut walked = 0usize;
                loop {
                    // the least key any map is at, the newest map's on a tie
                    let mut least: Option<(usize, &OrderKey, &OrderValue)> = None;
                    for (at, (seq, cursor)) in walks.iter().enumerate() {
                        if let Some((key, value)) = map_of(*seq).and_then(|map| map.at(*cursor)) {
                            if least.is_none_or(|(_, held, _)| key < held) {
                                least = Some((at, key, value));
                            }
                        }
                    }
                    let Some((_, key, value)) = least else {
                        done = true;
                        break;
                    };
                    // into the page, or the page is full and is written first
                    if !writer.try_push(key.as_bytes(), value.as_entry())? {
                        full = true;
                        break;
                    }
                    // every map at that key steps past it, older maps' copies shadowed
                    for (seq, cursor) in &mut walks {
                        if let Some(map) = map_of(*seq) {
                            if map.at(*cursor).is_some_and(|(held, _)| held == key) {
                                *cursor = map.next(*cursor);
                            }
                        }
                    }
                    // a run's worth of entries counted, the next begun only where the step has room for it, and the
                    // borrow let go after its most entries whether or not
                    walked += 1;
                    if budget.entry() && !budget.fits(Unit::Entries) {
                        room = false;
                        break;
                    }
                    if walked >= STEP_ENTRIES {
                        break;
                    }
                }
            }
            if done {
                return Ok(());
            }
            if full {
                // the page written where its step has room for it, and the entries begun again after it
                writer.write_page(budget).await?;
                budget.make_room(Unit::Entries).await;
            } else if !room {
                // the next run of entries in the next step, the maps' borrow let go first
                budget.yield_for(Unit::Entries).await;
            }
        }
    }

    /// Merge the runs the rule says are due, if any that no merge under way holds: one merge a call, beside any of
    /// other levels under way
    /// ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
    ///
    /// The merged run replaces its inputs, found again by id wherever commits and other merges since have put
    /// them; it is computed, saved and installed under the same lock as a commit's. A read that holds an input
    /// keeps reading it, and the input is closed once none does and its file removed after: only once the
    /// manifest that drops it is durable, and never while it is open. A merge here takes a place among the merges
    /// under way, as a merge's task does, so a close waits for it too; with no place left, or none due, it merges
    /// nothing.
    ///
    /// # Errors
    ///
    /// An input that cannot be read, a run that cannot be written, or a manifest that cannot be saved
    /// refuses the merge with its inputs installed as they were.
    #[instrument(name = "OrderIndex::merge_due", skip_all, err(Debug))]
    pub async fn merge_due(&self) -> Result<Option<MergeReport>, ServerError> {
        // a place among the merges under way, then a stretch no other merge holds
        let Ok(_place) = self.merge_tasks.try_acquire_permit(1) else {
            return Ok(None);
        };
        let Some(reserved) = Self::reserve_due(self) else {
            return Ok(None);
        };
        self.merge_reserved(reserved).await
    }

    /// Start every merge the rule allows now, each a task of its own in the caller's task queue, so merges of
    /// different levels run at once and a large one never holds a small one (Resolved #448)
    ///
    /// Each task, its merge installed, starts the merges that made due before it gives its place back; one that
    /// fails starts nothing, and the next job's call tries again, so a device that refuses a merge is never asked
    /// to write it over and over. A task is spawned into its queue, never run inside the caller: this glommio polls
    /// a task `spawn_local` makes before the call returns, which would run a merge's first step inside the
    /// caller's. And merges are never polled together in one future, which would hold the shard for a step of
    /// each: tasks of one queue take its turns one step at a time, so the merges under way share its time evenly.
    ///
    /// # Arguments
    ///
    /// * `index` - The index
    pub fn start_merges(index: &Rc<OrderIndex>) {
        // none once the index is closing
        if index.closing.get() {
            return;
        }
        let queue = glommio::executor().current_task_queue();
        loop {
            // a place for the task, then a stretch no merge holds, both made before the task so a spawn that fails
            // gives both back
            let Ok(place) = index.merge_tasks.try_acquire_static_permit(1) else {
                return;
            };
            let Some(reserved) = Self::reserve_due(index.clone()) else {
                return;
            };
            let merge = async move {
                let index = reserved.index.clone();
                match index.merge_reserved(reserved).await {
                    // the merges it made due started while it still holds its place, so a close that waits for every
                    // place never waits for one started after it
                    Ok(Some(_)) => OrderIndex::start_merges(&index),
                    Ok(None) => (),
                    Err(error) => {
                        event!(Level::WARN, msg = "an order index merge failed; the next job's turn tries again", shard = %index.shard, ?error);
                    }
                }
                drop(place);
            };
            match glommio::spawn_local_into(merge, queue) {
                Ok(task) => drop(task.detach()),
                Err(error) => {
                    event!(Level::WARN, msg = "an order index merge could not be spawned", shard = %index.shard, ?error);
                    return;
                }
            }
        }
    }

    /// End the index's merges: none starts from here, and every one under way is waited for to its end
    ///
    /// A merge under way runs on rather than being cancelled, so whatever comes after finds every run installed
    /// or retired. Asked again, it returns at once.
    pub async fn end_merges(&self) {
        // no task starts from here, then every place waited for and the places closed for good
        self.closing.set(true);
        if let Ok(places) = self.merge_tasks.acquire_permit(MERGE_TASKS).await {
            self.merge_tasks.close();
            drop(places);
        }
    }

    /// Reserve the merge the rule allows over the runs as they stand and the stretches merges under way hold, with
    /// nothing awaited between, if it allows one
    ///
    /// # Arguments
    ///
    /// * `index` - The index, as the reservation holds it
    fn reserve_due<I: Deref<Target = OrderIndex>>(index: I) -> Option<Reservation<I>> {
        // the share of its oldest run a stretch is taken in at, none while a measurement holds the rule to tiering
        // alone (O193)
        let ratio = match crate::server::faults::lazy_merges_held() {
            true => 0,
            false => crate::server::faults::absorb_ratio().unwrap_or(ABSORB_RATIO),
        };
        // or the share a test gave this index alone
        #[cfg(test)]
        let ratio = index.absorb_ratio.get().unwrap_or(ratio);
        // the rule over every run, each held or not by a merge under way
        let (inputs, step, into_oldest) = {
            let runs = index.runs.borrow();
            let reserved = index.reserved.borrow();
            let shape: Vec<(u8, u64)> = runs.iter().map(|run| (run.level, run.entries)).collect();
            let held: Vec<bool> = runs.iter().map(|run| reserved.iter().any(|(_, ids)| ids.contains(&run.id))).collect();
            let step = plan(&shape, &held, ratio)?;
            (runs[step.from..step.to].to_vec(), step, step.to == runs.len())
        };
        // its inputs held from every other merge until it installs them or gives up, every one of them, and the
        // merges counted; a run's id is never zero, so the slots past them hold none
        debug_assert!(inputs.len() <= MOST_INPUTS, "a merge of {} runs", inputs.len());
        let mut ids = [0u64; MOST_INPUTS];
        for (id, run) in ids.iter_mut().zip(&inputs) {
            *id = run.id;
        }
        let merging = {
            let mut reserved = index.reserved.borrow_mut();
            reserved.push((step.stretch, ids));
            reserved.len() as u64
        };
        let mut figures = index.figures.borrow_mut();
        figures.merging = merging;
        figures.merging_max = figures.merging_max.max(merging);
        drop(figures);
        Some(Reservation {
            index,
            step,
            ids,
            inputs,
            into_oldest,
            held: true,
        })
    }

    /// Merge a reserved stretch into one run of the next level and install it in the stretch's place, the
    /// stretch given back as it installs, or on whatever other way out it takes
    ///
    /// # Arguments
    ///
    /// * `reserved` - The merge, its inputs held
    async fn merge_reserved<I: Deref<Target = OrderIndex>>(&self, mut reserved: Reservation<I>) -> Result<Option<MergeReport>, ServerError> {
        let started = Instant::now();
        // its merged run's writes counted as Standard I/O on the device the index lies on until it ends (F175)
        let map = self.map.borrow().as_ref().and_then(std::sync::Weak::upgrade);
        let _writes = map.as_deref().map(|map| map.standard_writes(false));
        // the stretch and what it makes, its inputs taken
        let (step, into_oldest) = (reserved.step, reserved.into_oldest);
        let inputs = std::mem::take(&mut reserved.inputs);
        // the merged run, sized by its inputs
        let keys: u64 = inputs.iter().map(|run| run.entries).sum();
        let pages: usize = inputs.iter().map(|run| run.pages as usize).sum::<usize>() + inputs.len();
        let id = self.take_run_id();
        let mut budget = self.budget();
        let mut writer = RunWriter::create(self.run_path(id), id, step.level, keys, pages, &mut budget, &self.chunks).await?;
        if let Err(error) = merge_runs(&inputs, &mut writer, into_oldest, &mut budget).await {
            writer.abandon().await;
            return Err(error);
        }
        let merged = writer.finish(&mut budget).await?.map(Rc::new);
        // a test's merge failed here, its run written and not installed, as one whose manifest is refused is
        #[cfg(test)]
        if self.fail_merges.get() > 0 {
            self.fail_merges.set(self.fail_merges.get() - 1);
            if let Some(merged) = merged {
                self.discard(merged, &mut budget).await;
            }
            return Err(ServerError::GlommioGeneric("a test failed this merge".to_string()));
        }
        // a test's gate on merges of this level holds it here, its run written and not installed
        #[cfg(test)]
        self.wait_at_gate(step.stretch).await;
        // installed in its inputs' place, saved first, in a step of its own
        budget.make_room(Unit::Turn).await;
        {
            let _install = self.installs.acquire_permit(1).await?;
            let current = self.runs.borrow().clone();
            let start = current.iter().position(|run| run.id == inputs[0].id);
            let placed = start.filter(|start| {
                current.len() >= start + inputs.len()
                    && current[*start..start + inputs.len()].iter().zip(&inputs).all(|(held, input)| held.id == input.id)
            });
            let Some(start) = placed else {
                // commits only add the newest run and other merges replace only the stretches they hold, so a held
                // stretch never moves apart: this is a mistake of the index's own, and the merge is let go rather
                // than installed wrong
                event!(Level::ERROR, msg = "an order index merge's inputs moved under it", shard = %self.shard);
                if let Some(merged) = merged {
                    self.discard(merged, &mut budget).await;
                }
                return Ok(None);
            };
            let mut next: Vec<Rc<OrderRun>> = Vec::with_capacity(current.len());
            next.extend(current[..start].iter().cloned());
            next.extend(merged.iter().cloned());
            next.extend(current[start + inputs.len()..].iter().cloned());
            if let Err(error) = self.save_manifest(&next).await {
                drop(next);
                if let Some(merged) = merged {
                    self.discard(merged, &mut budget).await;
                }
                return Err(error);
            }
            // nothing awaited from here until its inputs are retired and its stretch given back, so the merges it
            // makes due and a commit waiting for room see it installed at once
            let runs = next.len() as u64;
            *self.runs.borrow_mut() = Rc::new(next);
            reserved.release();
            self.retired.borrow_mut().extend(inputs.iter().cloned());
            let mut figures = self.figures.borrow_mut();
            figures.merges += 1;
            figures.merged_entries += keys;
            figures.merged_bytes += merged.as_ref().map_or(0, |run| run.bytes);
            figures.runs = runs;
            figures.runs_max = figures.runs_max.max(runs);
        }
        let report = MergeReport {
            inputs: inputs.len(),
            entries: merged.as_ref().map_or(0, |run| run.entries),
            merged: keys,
            bytes: merged.as_ref().map_or(0, |run| run.bytes),
            level: step.level,
            into_oldest,
            wall_ns: u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
        };
        drop(inputs);
        drop(merged);
        self.reap(&mut budget).await;
        self.figures.borrow_mut().yields += budget.yields();
        // a long merge's costs land last, over what its index's other steps learned meanwhile: all of them are
        // learned of the same kinds on the same shard, so the last word is as good as any
        self.costs.set(budget.costs());
        Ok(Some(report))
    }

    /// Make room in a manifest for a commit's run: while the runs fill what one names, a merge no other holds
    /// taken here, or the merges under way waited for, so a commit is never refused for its index's runs
    /// ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
    ///
    /// Only commits add runs and the caller holds the commits' turn, so from here to its install the runs can only
    /// fall. Where no merge is due and none is under way nothing can lower them, and the commit goes on: runs whose
    /// levels never fall come to that only past 86 levels. Every pass merges, waits or ends, so it never spins. It
    /// holds the commit's job, and so the writes behind its checkpoint: the debt of merges too slow for their
    /// commits is pushed back on the writes, where a refused commit ended the table's compactor.
    ///
    /// # Errors
    ///
    /// A merge taken here that failed, once no merge is under way to wait for.
    async fn hold_for_room(&self) -> Result<(), ServerError> {
        let mut held: Option<Instant> = None;
        let mut failed: Option<ServerError> = None;
        let mut warned = false;
        let outcome = loop {
            // room for one more run
            if self.runs.borrow().len() < self.hold_at.get() {
                break Ok(());
            }
            let since = *held.get_or_insert_with(|| {
                self.figures.borrow_mut().holds += 1;
                Instant::now()
            });
            // a merge no other holds taken here, until one fails: boxed, so every chain that commits is not laid out
            // with a merge's whole chain inside it, past the compiler's query depth under `hotpath`
            // ([Resolved #229](../../../../../../../docs/src/appendix/resolved/hotpath-build.md))
            if failed.is_none() {
                match Box::pin(self.merge_due()).await {
                    Ok(Some(_)) => continue,
                    Ok(None) => (),
                    Err(error) => {
                        event!(Level::WARN, msg = "an order index merge a waiting commit took failed", shard = %self.shard, ?error);
                        failed = Some(error);
                    }
                }
            }
            // with none under way nothing lowers the runs: the commit goes on, or fails as its merge did
            if self.reserved.borrow().is_empty() {
                break failed.map_or(Ok(()), Err);
            }
            // or the merges under way waited for, said once a commit has waited a second
            if !warned && since.elapsed() >= HOLD_WARN && self.warn_of_runs_due() {
                warned = true;
                let (runs, merging) = (self.runs.borrow().len(), self.reserved.borrow().len());
                event!(Level::WARN, msg = "an order index commit waits for its merges to make room for its run", shard = %self.shard, runs, merging);
            }
            glommio::timer::sleep(HOLD_POLL).await;
        };
        // how long it waited, counted
        if let Some(since) = held {
            self.figures.borrow_mut().held_ns += u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX);
        }
        outcome
    }

    /// Whether a warning of the index's runs is due, at most every ten seconds, marked as given if it is
    fn warn_of_runs_due(&self) -> bool {
        // due if never given, or not for a while
        let due = self.warned_runs.get().is_none_or(|last| last.elapsed() >= RUNS_WARN_EVERY);
        if due {
            self.warned_runs.set(Some(Instant::now()));
        }
        due
    }

    /// The id the next run takes, never taken again
    fn take_run_id(&self) -> u64 {
        // taken and moved on with nothing awaited between
        let id = self.next_run.get();
        self.next_run.set(id + 1);
        id
    }

    /// Save a manifest naming these runs, under the install lock
    ///
    /// # Arguments
    ///
    /// * `runs` - The runs, newest first
    async fn save_manifest(&self, runs: &[Rc<OrderRun>]) -> Result<(), ServerError> {
        // each run's id and level, and the next id past every one taken
        let manifest = Manifest {
            runs: runs.iter().map(|run| (run.id, run.level)).collect(),
            next_run: self.next_run.get(),
        };
        manifest.save(&self.dir, &self.manifest_path(), &self.temp_manifest_path()).await
    }

    /// Close and remove a run no manifest names: one a failed commit or a let-go merge wrote
    ///
    /// # Arguments
    ///
    /// * `run` - The run
    /// * `budget` - The budget of the commit or merge that wrote it, whose steps this continues
    async fn discard(&self, run: Rc<OrderRun>, budget: &mut Budget) {
        // closed if nothing else holds it, which nothing does before it is installed, in a step of its own
        let path = run.path.clone();
        if let Ok(run) = Rc::try_unwrap(run) {
            budget.make_room(Unit::Turn).await;
            let _ = run.close(budget, &self.chunks).await;
        }
        if let Err(error) = glommio::io::remove(&path).await {
            event!(Level::WARN, msg = "an order index run no manifest names was not removed", path = %path.display(), %error);
        }
    }

    /// Close every retired run no read holds any longer, then remove its file
    ///
    /// Closed first, while it is still linked, and removed after, since the removal of a file nothing has
    /// open frees its extents, and glommio removes a file on its blocking thread but closes one through the
    /// shard's ring: a run unlinked while open freed its extents at its close, 96 µs of the shard's own cpu
    /// a run of 250,000 entries on europa. Each close and each removal is a step of its own.
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget of the commit or merge that reaps, whose steps this continues
    async fn reap(&self, budget: &mut Budget) {
        // those only the retired list holds, taken out of it
        let ready: Vec<Rc<OrderRun>> = {
            let mut retired = self.retired.borrow_mut();
            let (ready, held): (Vec<_>, Vec<_>) = std::mem::take(&mut *retired).into_iter().partition(|run| Rc::strong_count(run) == 1);
            *retired = held;
            ready
        };
        for run in ready {
            if let Ok(run) = Rc::try_unwrap(run) {
                let path = run.path.clone();
                budget.make_room(Unit::Turn).await;
                if let Err(error) = run.close(budget, &self.chunks).await {
                    event!(Level::WARN, msg = "a retired order index run was not closed", %error);
                }
                // no manifest names it, so a crash before this leaves a file the next open removes
                budget.make_room(Unit::Turn).await;
                if let Err(error) = glommio::io::remove(&path).await {
                    event!(Level::WARN, msg = "a retired order index run's file was not removed", path = %path.display(), %error);
                }
            }
        }
    }

    /// Close every run's file once no commit or merge is under way; the delta's maps are let go, so a
    /// caller commits [`Through::All`] first if it means to keep them
    ///
    /// # Errors
    ///
    /// A file that cannot be closed, or a retired run's that cannot be removed.
    #[instrument(name = "OrderIndex::close", skip_all, err(Debug))]
    pub async fn close(&self) -> Result<(), ServerError> {
        // no merge's task starts from here, then no commit under way, every merge ended, and no install under way:
        // the merges waited for before the install's lock is taken, which each of them takes to install
        self.closing.set(true);
        let _turn = self.commits.acquire_permit(1).await?;
        self.end_merges().await;
        let _install = self.installs.acquire_permit(1).await?;
        // the delta goes with the index, so nothing of it stays charged to the shard
        self.settle_charge(0);
        // every run and every retired one, each closed if nothing else holds it
        let runs = std::mem::take(&mut *self.runs.borrow_mut());
        let retired = std::mem::take(&mut *self.retired.borrow_mut());
        let runs = Rc::try_unwrap(runs).unwrap_or_else(|shared| shared.as_ref().clone());
        let mut budget = self.budget();
        for run in runs {
            match Rc::try_unwrap(run) {
                Ok(run) => run.close(&mut budget, &self.chunks).await?,
                Err(run) => {
                    event!(Level::WARN, msg = "an order index run was held past its index's close", id = run.id);
                }
            }
        }
        // a retired run is closed and removed, as a reap would; one still held is left to the next open
        for run in retired {
            match Rc::try_unwrap(run) {
                Ok(run) => {
                    let path = run.path.clone();
                    run.close(&mut budget, &self.chunks).await?;
                    glommio::io::remove(&path).await?;
                }
                Err(run) => {
                    event!(Level::WARN, msg = "a retired order index run was held past its index's close", id = run.id);
                }
            }
        }
        Ok(())
    }

    /// Fail the next commits once their run is written, before the manifest names it
    ///
    /// # Arguments
    ///
    /// * `commits` - How many
    #[cfg(test)]
    pub fn fail_next_commits(&self, commits: u32) {
        self.fail_commits.set(commits);
    }

    /// Fail the next merges once their run is written, before the manifest names it
    ///
    /// # Arguments
    ///
    /// * `merges` - How many
    #[cfg(test)]
    pub fn fail_next_merges(&self, merges: u32) {
        self.fail_merges.set(merges);
    }

    /// Have a commit wait for room at fewer runs than a manifest names
    ///
    /// # Arguments
    ///
    /// * `runs` - The runs at which a commit waits for a merge before it adds one
    #[cfg(test)]
    pub fn hold_commits_at(&self, runs: usize) {
        self.hold_at.set(runs);
    }

    /// Hold every merge of a level and above before its install while a gate is shut
    ///
    /// # Arguments
    ///
    /// * `level` - The least level of the runs a held merge reads
    /// * `shut` - Whether the gate is shut, which the test opens by setting it false
    #[cfg(test)]
    pub fn gate_merges(&self, level: u8, shut: Rc<Cell<bool>>) {
        *self.merge_gate.borrow_mut() = Some((level, shut));
    }

    /// Each run's level and entries, newest first, for a test that holds the rule's shapes (O193)
    #[cfg(test)]
    pub fn run_shape(&self) -> Vec<(u8, u64)> {
        self.runs.borrow().iter().map(|run| (run.level, run.entries)).collect()
    }

    /// Have this index alone take a stretch into its oldest run at a share of it, zero for tiering alone, in place of
    /// the process's (O193)
    ///
    /// # Arguments
    ///
    /// * `ratio` - The share, as `ABSORB_RATIO` is one, zero for tiering alone
    #[cfg(test)]
    pub fn set_absorb_ratio(&self, ratio: u64) {
        self.absorb_ratio.set(Some(ratio));
    }

    /// Wait while a test's gate is shut on merges of a level
    ///
    /// # Arguments
    ///
    /// * `level` - The level of the runs the merge reads
    #[cfg(test)]
    async fn wait_at_gate(&self, level: u8) {
        // the gate read again after every sleep, never held across one
        loop {
            let shut = self.merge_gate.borrow().as_ref().is_some_and(|(from, shut)| level >= *from && shut.get());
            if !shut {
                return;
            }
            glommio::timer::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// Copy one entry of the delta into a range's scratch
///
/// # Arguments
///
/// * `out` - The range
/// * `key` - Its encoding
/// * `value` - What it says
fn copy_entry(out: &mut RangeRead, key: &[u8], value: &OrderValue) {
    // its encoding and cover after the last copy's
    let key_start = out.copied_keys.len();
    out.copied_keys.extend_from_slice(key);
    let cover_start = out.copied_covers.len();
    let (id, removed) = match value {
        OrderValue::Live { id, cover } => {
            out.copied_covers.extend_from_slice(cover.as_bytes());
            (*id, false)
        }
        OrderValue::Removed => (0, true),
    };
    // truncation cannot happen: a range copies what it can answer of bounded entries
    #[allow(clippy::cast_possible_truncation)]
    out.copied.push(Copied {
        key: (key_start as u32, out.copied_keys.len() as u32),
        cover: (cover_start as u32, out.copied_covers.len() as u32),
        id,
        removed,
    });
}

/// Bound what a range answers to the last encoding its copy holds, as a copy stopped with more of the range left does
/// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md))
///
/// # Arguments
///
/// * `out` - The range's buffers, its copy as it stopped
///
/// Returns whether it holds an encoding to bound by: a copy that took nothing bounds nothing.
fn horizon_at_last(out: &mut RangeRead) -> bool {
    // the last copied entry's encoding, kept as the horizon
    let RangeRead { copied, copied_keys, horizon, .. } = out;
    let Some(last) = copied.last() else {
        return false;
    };
    horizon.clear();
    horizon.extend_from_slice(&copied_keys[last.key.0 as usize..last.key.1 as usize]);
    true
}

/// The encoding a range's head in a map is at: a head stays in its heap only while its map has an entry there
///
/// # Arguments
///
/// * `maps` - The delta's maps
/// * `head` - The head
fn head_key<'a>(maps: &'a [DeltaMap], head: &MapHead) -> &'a [u8] {
    // the copy the map keeps of its least while the head is at its first entry, or its entry at the cursor
    let entries = &maps[head.map as usize].entries;
    let key = if head.first { entries.first_key() } else { entries.at(head.cursor).map(|(key, _)| key) };
    key.map_or(&[], OrderKey::as_bytes)
}

/// Whether one head comes before another in a range's merge: the lesser encoding, or of one encoding the newer map's
///
/// # Arguments
///
/// * `maps` - The delta's maps
/// * `a` - The one head
/// * `b` - The other
fn head_before(maps: &[DeltaMap], a: &MapHead, b: &MapHead) -> bool {
    // by encoding, then the later place first
    match head_key(maps, a).cmp(head_key(maps, b)) {
        Ordering::Less => true,
        Ordering::Greater => false,
        Ordering::Equal => a.map > b.map,
    }
}

/// Move a head down a heap of a range's heads until neither of its children comes before it
/// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md))
///
/// # Arguments
///
/// * `maps` - The delta's maps
/// * `heads` - The heap
/// * `at` - The head's place in it
fn sift_down(maps: &[DeltaMap], heads: &mut [MapHead], mut at: usize) {
    loop {
        // the child that comes first, if either does before the head
        let left = 2 * at + 1;
        if left >= heads.len() {
            return;
        }
        let right = left + 1;
        let child = if right < heads.len() && head_before(maps, &heads[right], &heads[left]) {
            right
        } else {
            left
        };
        if !head_before(maps, &heads[child], &heads[at]) {
            return;
        }
        heads.swap(at, child);
        at = child;
    }
}

/// Move a range's first head past its entry: on to its map's next entry if that lies below the upper bound, or out of
/// the heap; while one map keeps holding the least encoding this costs two comparisons an entry
///
/// # Arguments
///
/// * `maps` - The delta's maps
/// * `heads` - The heap, not empty
/// * `upper` - The range's upper bound, exclusive
fn advance_first(maps: &[DeltaMap], heads: &mut Vec<MapHead>, upper: &[u8]) {
    // its map's next entry within the range, or the heap's last head in its place
    let entries = &maps[heads[0].map as usize].entries;
    let next = entries.next(heads[0].cursor);
    if entries.at(next).is_some_and(|(key, _)| key.as_bytes() < upper) {
        heads[0].cursor = next;
        heads[0].first = false;
    } else {
        heads.swap_remove(0);
    }
    // and the heap made whole again from its top
    sift_down(maps, heads, 0);
}

/// Give a map's leaves back to its index's pool a few at a time, giving the shard up within the budget
///
/// Nothing is freed but an entry's heap bytes past its inline bound and leaves past the pool's bound: a
/// drain that freed a generation's tree whole had the allocator retire and purge its pages in a step,
/// 67 to 226 µs of a shard's own cpu on europa.
///
/// # Arguments
///
/// * `entries` - The map
/// * `leaves` - The index's pool
/// * `budget` - The budget its steps yield by
async fn drain(mut entries: DeltaTree, leaves: &RefCell<LeafPool>, budget: &mut Budget) {
    // a few leaves at a time, each where its step has room for it, under a borrow of the pool that ends before
    // the next is asked room for
    loop {
        budget.make_room(Unit::Drain).await;
        if !entries.drain_into(&mut leaves.borrow_mut(), DRAIN_LEAVES) {
            break;
        }
    }
    // and the emptied tree's arenas kept for the next map
    budget.make_room(Unit::Drain).await;
    entries.retire(&mut leaves.borrow_mut());
}

// a page is what the index's cache charges a run's read
const _: () = assert!(PAGE == 4096);
