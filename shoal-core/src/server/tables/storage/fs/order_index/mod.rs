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
//!   index holds at most three runs a level.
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
mod run;
#[cfg(test)]
mod tests;

pub use key::{OrderRefusal, MAX_COVER, MAX_KEY};
pub use merge::{FAN_IN, STEP};

use glommio::sync::Semaphore;
use lru::LruCache;
use std::cell::{Cell, RefCell};
use std::num::NonZeroUsize;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{event, instrument, Level};

use delta::{Cursor, DeltaTree, LeafPool};
use filter::{key_hash, ChunkPool};
use key::{admit, Cover, EntryRef, OrderKey, OrderValue};
use manifest::Manifest;
use merge::{merge_runs, plan, Budget, StepCosts, Unit};
use page::{PageView, PAGE};
use run::{corrupt, is_not_found, OrderRun, RunWriter};

use crate::server::ServerError;

/// What an entry of the delta is charged beyond any bytes it allocates: its key's and value's slots
/// and a share of its tree's node
const ENTRY_CHARGE: u64 = 64 + 16;

/// The pages a range's lookups keep, the map's 2 MiB
const CACHE_PAGES: usize = 512;

/// The removals a range passes over before it stops and says where to resume
const REMOVALS_A_RANGE: usize = 1024;

/// The generations a delta holds open past which it warns that its compactions are behind (F164)
const OPEN_GENERATIONS_WARN: u64 = 64;

/// The most entries a step of a commit walks of its sealed maps, whether or not they fill a page
const STEP_ENTRIES: usize = 4096;

/// The leaves a step of a commit's drain gives back between reads of its clock: 64 entries at most each
const DRAIN_LEAVES: usize = 4;

/// The pages ranges and probes read, checked, kept by run and page: a run's id is never taken again, so a
/// page of a retired run is never asked for again and ages out
type PageCache = LruCache<(u64, u32), Rc<[u8]>>;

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
    /// Each copied entry
    copied: Vec<Copied>,
    /// The highest encoding every map was copied to
    horizon: Vec<u8>,
    /// The encoding being taken, copied so the run cursors can move past it
    taken: Vec<u8>,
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
    /// Its map's precedence, 0 the newest
    rank: u32,
    /// Whether it is a removal
    removed: bool,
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
        self.horizon.clear();
        self.taken.clear();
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

/// A run being read by a range: the page it is at, through the index's cache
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
    /// One install at a time: the runs computed, saved and installed together
    installs: Semaphore,
    /// Whether a merge is under way
    merging: Cell<bool>,
    /// How long a step of a commit or a merge may run
    step: Cell<Duration>,
    /// What each kind of a step's units has cost, learned by its budgets and kept between them
    costs: Cell<StepCosts>,
    /// Its figures
    figures: RefCell<OrderFigures>,
    /// The shard's memory the delta is charged to, beside its rows, once its table names it
    /// ([F164](../../../../../../docs/src/features/order-index-at-apply.md))
    memory: RefCell<Option<Arc<RefCell<usize>>>>,
    /// The delta's bytes charged to that memory now
    charged: Cell<u64>,
    /// Inserts its table refused `KeyCollision` on this shard
    collisions: Cell<u64>,
    /// When it last warned of its delta holding many generations open
    warned_open: Cell<Option<Instant>>,
    /// Commits a test has asked to fail once their run is written
    #[cfg(test)]
    fail_commits: Cell<u32>,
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
            installs: Semaphore::new(1),
            merging: Cell::new(false),
            step: Cell::new(STEP),
            costs: Cell::new(StepCosts::SEED),
            figures: RefCell::new(OrderFigures::default()),
            memory: RefCell::new(None),
            charged: Cell::new(0),
            collisions: Cell::new(0),
            warned_open: Cell::new(None),
            #[cfg(test)]
            fail_commits: Cell::new(0),
        };
        // the manifest's runs, each read back whole; one that cannot be read refuses the index
        let manifest = Manifest::load(&index.manifest_path()).await?.unwrap_or_default();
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
        }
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
            out.page_hits += 1;
            return Ok(bytes);
        }
        let bytes = run.read_page(page).await?;
        out.page_reads += 1;
        self.cache.borrow_mut().put((run.id, page), bytes.clone());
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
            // the page in hand, from its first entry at or above the lower bound
            if let Some(bytes) = &cursor.bytes {
                let view = PageView::trusted(bytes);
                cursor.at = cursor.at.max(view.lower_bound(lower));
                if cursor.at < view.len() {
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
            cursor.bytes = Some(self.page(&run, cursor.page, out).await?);
        }
    }

    /// The live entries from a lower bound to an upper one, in key order, at most some, into buffers
    /// the caller keeps; the delta's maps' and every run's merged, the newest of each key kept and a
    /// removal passed over
    ///
    /// The delta is copied and the runs taken before anything is awaited, so an apply, a commit or a
    /// merge under the range changes nothing it reads. Each map is copied a bounded share at most, and
    /// the range stops at the least encoding a map was copied to that has more past it, saying where to
    /// ask again (`RangeRead::resume`): past it a run's entry could be shadowed by a delta's entry the
    /// range never copied. It stops too once it has passed over its share of removals.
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
        out.clear();
        if lower >= upper || limit == 0 {
            return Ok(());
        }
        // the runs as they stand, and every map's share of the range copied, in one step
        let runs = self.runs.borrow().clone();
        let share = limit.saturating_add(REMOVALS_A_RANGE);
        let mut horizon = false;
        {
            let deltas = self.deltas.borrow();
            for (rank, map) in deltas.maps.iter().rev().enumerate() {
                // its entries from the lower bound, up to the upper one or its share
                let mut cursor = map.entries.seek(Bound::Included(lower));
                let mut copied = 0usize;
                let mut last: Option<&[u8]> = None;
                while let Some((key, value)) = map.entries.at(cursor) {
                    if key.as_bytes() >= upper || copied == share {
                        break;
                    }
                    copy_entry(out, key.as_bytes(), value, rank);
                    copied += 1;
                    last = Some(key.as_bytes());
                    cursor = map.entries.next(cursor);
                }
                let more = map.entries.at(cursor).is_some_and(|(key, _)| key.as_bytes() < upper);
                // a map with more past its share bounds what the range may answer
                if let (true, Some(last)) = (copied == share && more, last) {
                    if !horizon || last < out.horizon.as_slice() {
                        out.horizon.clear();
                        out.horizon.extend_from_slice(last);
                        horizon = true;
                    }
                }
            }
        }
        // the copies in key order, the newest map's of each key alone
        {
            let RangeRead { copied, copied_keys, .. } = &mut *out;
            let key = |entry: &Copied| &copied_keys[entry.key.0 as usize..entry.key.1 as usize];
            copied.sort_unstable_by(|a, b| key(a).cmp(key(b)).then(a.rank.cmp(&b.rank)));
            copied.dedup_by(|later, kept| key(later) == key(kept));
        }
        // every run from its first entry at or above the lower bound
        let mut cursors: Vec<RangeCursor> = runs
            .iter()
            .map(|run| RangeCursor {
                run: run.clone(),
                page: run.seek(lower),
                at: 0,
                bytes: None,
                done: run.pages == 0,
            })
            .collect();
        for cursor in &mut cursors {
            self.fill(cursor, lower, out).await?;
        }
        let mut next_copied = 0usize;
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
            for cursor in &mut cursors {
                if let Some((key, entry)) = cursor.head() {
                    if key == taken.as_slice() {
                        if winner.is_none() {
                            match entry {
                                EntryRef::Live { id, cover } => {
                                    winner = Some((id, false));
                                    out.push(&taken, id, cover);
                                }
                                EntryRef::Removed => winner = Some((0, true)),
                            }
                        }
                        cursor.at += 1;
                    }
                }
            }
            // a cursor that stepped past its page reads its next
            let mut filled = Ok(());
            for cursor in &mut cursors {
                filled = self.fill(cursor, lower, out).await;
                if filled.is_err() {
                    break;
                }
            }
            if filled.is_err() {
                break filled;
            }
            // the answer full, or its share of removals passed over, stops it here
            if winner.is_some_and(|(_, removed)| removed) {
                out.removed += 1;
            }
            if out.len() >= limit || out.removed >= REMOVALS_A_RANGE as u64 {
                out.stop_at(&taken);
                break Ok(());
            }
        };
        // the buffer kept for the next range
        out.taken = taken;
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

    /// Merge the runs the rule says are due, if any and if no merge is under way: one merge a call
    ///
    /// The merged run replaces its inputs, found again by id wherever commits since have put them;
    /// it is computed, saved and installed under the same lock as a commit's. A read that holds an input
    /// keeps reading it, and the input is closed once none does and its file removed after: only once the
    /// manifest that drops it is durable, and never while it is open.
    ///
    /// # Errors
    ///
    /// An input that cannot be read, a run that cannot be written, or a manifest that cannot be saved
    /// refuses the merge with its inputs installed as they were.
    #[instrument(name = "OrderIndex::merge_due", skip_all, err(Debug))]
    pub async fn merge_due(&self) -> Result<Option<MergeReport>, ServerError> {
        // one merge at a time
        if self.merging.replace(true) {
            return Ok(None);
        }
        let merged = self.merge_once().await;
        self.merging.set(false);
        merged
    }

    /// One merge the rule asks for, if it asks for one
    async fn merge_once(&self) -> Result<Option<MergeReport>, ServerError> {
        let started = Instant::now();
        // the rule over the runs as they stand
        let runs = self.runs.borrow().clone();
        let shape: Vec<(u8, u64)> = runs.iter().map(|run| (run.level, run.entries)).collect();
        let Some(step) = plan(&shape) else {
            return Ok(None);
        };
        let inputs: Vec<Rc<OrderRun>> = runs[step.from..step.to].to_vec();
        let into_oldest = step.to == runs.len();
        drop(runs);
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
                // only commits change the runs beside a merge, and they only add the newest, so this is a
                // mistake of the index's own: the merge is let go rather than installed wrong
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
            // nothing awaited from here until its inputs are retired
            let runs = next.len() as u64;
            *self.runs.borrow_mut() = Rc::new(next);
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
        self.costs.set(budget.costs());
        Ok(Some(report))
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
        // no commit or install under way
        let _turn = self.commits.acquire_permit(1).await?;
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
}

/// Copy one entry of the delta into a range's scratch
///
/// # Arguments
///
/// * `out` - The range
/// * `key` - Its encoding
/// * `value` - What it says
/// * `rank` - Its map's precedence, 0 the newest
fn copy_entry(out: &mut RangeRead, key: &[u8], value: &OrderValue, rank: usize) {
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
    // truncation cannot happen: a range copies a bounded share of bounded entries from a few maps
    #[allow(clippy::cast_possible_truncation)]
    out.copied.push(Copied {
        key: (key_start as u32, out.copied_keys.len() as u32),
        cover: (cover_start as u32, out.copied_covers.len() as u32),
        id,
        rank: rank as u32,
        removed,
    });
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
