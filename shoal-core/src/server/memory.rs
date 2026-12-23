//! A node's rows against its resident floor
//!
//! A node judges its budget against the process's resident set
//! ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md)), since almost nothing
//! a node holds is rows. Some of what it holds is no row's and never leaves: its executors and their
//! rings, its groups, its indexes, the allocator's pages. That is the node's **floor**, and a node
//! whose `node_memory` is below it is past its budget for good: every shard once evicted two fifths
//! of its rows at every check, four times a second, and the node stayed over, reading back from disk
//! what it had just evicted ([item 338](../../../docs/src/appendix/resolved/resident-floor-reserve.md)).
//!
//! So every shard keeps what its eviction list names summed ([`EvictionList`]) and publishes it with
//! its rows ([`NodeRows`]), and a check that finds the process past the node's memory asks first
//! whether evicting everything evictable on the node could bring it under ([`judge`]). Where it
//! could, the shard evicts as #149 has it. Where it could not, the node is past its floor: the check
//! is counted and warned of, and each shard holds its evictable rows to a reserve, an eighth of its
//! budget ([`ROW_RESERVE_SHARE`]), evicting only what passes it. A row past its last archive is never
//! evictable, so it is judged as part of the floor: judged as a row, a shard whose unarchived rows
//! alone passed its reserve evicted every row the foreground read back at every check.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::hash::{BuildHasherDefault, Hash};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use gxhash::GxHasher;
use lru::LruCache;
use tracing::{event, Level};

use crate::server::objects::inflight::{Throttle, WARN_EVERY};

/// A shard's evictable partitions, least recently used first, and what they hold together
///
/// The partitions a pass may evict, each by the size its table charged it when it was marked
/// evictable, kept with their sum so a check of the node's memory reads what eviction could free
/// without walking the list: a shard's rows past their last archive are no row eviction can free,
/// and judged as rows they once had a node past its floor evict every row the foreground read back
/// at every check ([item 338](../../../docs/src/appendix/resolved/resident-floor-reserve.md)).
#[derive(Debug)]
pub struct EvictionList<K: Hash + Eq> {
    /// The evictable partitions, by their keys, each with its charged size
    lru: LruCache<K, usize, BuildHasherDefault<GxHasher>>,
    /// The sizes of every partition the list names, summed
    bytes: usize,
}

impl<K: Hash + Eq> EvictionList<K> {
    /// An empty list with no bound on its length
    #[must_use]
    pub fn unbounded() -> Self {
        // gxhash keys, as every shard's map of partitions has them
        EvictionList {
            lru: LruCache::unbounded_with_hasher(BuildHasherDefault::<GxHasher>::default()),
            bytes: 0,
        }
    }

    /// Name a partition evictable at a size, the most recently used, and say the size it had if it
    /// was named already
    ///
    /// # Arguments
    ///
    /// * `key` - The partition, by its table and key
    /// * `size` - Its size as its table charges it
    pub fn put(&mut self, key: K, size: usize) -> Option<usize> {
        // a partition named again replaces its old size in the sum
        let old = self.lru.put(key, size);
        self.bytes = self.bytes.saturating_sub(old.unwrap_or(0)).saturating_add(size);
        old
    }

    /// Take a partition out of the list, and say its size if it was in it
    ///
    /// # Arguments
    ///
    /// * `key` - The partition, by its table and key
    pub fn pop(&mut self, key: &K) -> Option<usize> {
        // its size leaves the sum with it
        let size = self.lru.pop(key);
        self.bytes = self.bytes.saturating_sub(size.unwrap_or(0));
        size
    }

    /// Make a partition the most recently used, if the list names it; its size stays as it was
    ///
    /// # Arguments
    ///
    /// * `key` - The partition, by its table and key
    pub fn promote(&mut self, key: &K) {
        // the order moves and the sum does not
        self.lru.promote(key);
    }

    /// Take the least recently used partition out of the list, with its size
    pub fn pop_lru(&mut self) -> Option<(K, usize)> {
        // its size leaves the sum with it
        let popped = self.lru.pop_lru();
        if let Some((_, size)) = &popped {
            self.bytes = self.bytes.saturating_sub(*size);
        }
        popped
    }

    /// How many partitions the list names
    #[must_use]
    pub fn len(&self) -> usize {
        self.lru.len()
    }

    /// Whether the list names no partition
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lru.is_empty()
    }

    /// What every partition the list names holds together, as their tables charged them
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

/// Return one piece of what a purge budget left owed on the calling thread, and say the bytes returned
///
/// With `MIMALLOC_PURGE_BUDGET` set, mimalloc's purges on a thread are paced, and the due ranges an episode
/// could not pay stay owed on the thread that freed them until its budget renews
/// ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget)). A node
/// judges that memory as held: on the lab's third cell a 50 µs budget held 4 to 6% more resident on a Zen1
/// host and evicted 7 to 19% more partitions under pressure. Returned whole at the check that found the node
/// past its memory, on the fourth cell, it closed most of that gap, but each payment held its poll for 1.8 to
/// 3.8 ms, longer than mimalloc's own purge. So a piece is one return: the first due run on the thread's oldest
/// owed segment, up to the next huge page's boundary, as a budgeted piece is cut, and a shard pays the rest a
/// piece a poll ([`pay_owed`]). Nothing is owed on a thread without a budget, nor on one whose allocations
/// are not mimalloc's, and then this is one load of a thread local and returns zero.
#[must_use]
pub fn return_owed_piece() -> usize {
    // SAFETY: the fork's call takes no argument and walks only the calling thread's own list of owed
    // segments, each of them the thread's own
    unsafe { libmimalloc_sys::mi_thread_purge_owed_piece() }
}

/// The least pause between two pieces of a payment: long enough that the timer it waits on is never due as it
/// is set, so a payment always gives its core up between two pieces
pub const OWED_PAUSE_FLOOR: Duration = Duration::from_micros(10);

/// The percent of a thread's time its purge budget renews at, as mimalloc reads its option (25 unless set)
#[must_use]
pub fn owed_share() -> i64 {
    // SAFETY: mimalloc's options are plain integers it reads at each use
    i64::from(unsafe { libmimalloc_sys::mi_option_get(libmimalloc_sys::mi_option_purge_budget_share) })
}

/// The pause after a piece of a payment that took `took`: the rest of the thread's time for each part of it the
/// piece took, at the share a purge budget renews at, so a payment spends no more of its thread than the budget
/// would and whatever waits runs between two pieces
/// ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
///
/// # Arguments
///
/// * `took` - How long the piece took
/// * `share` - The percent of a thread's time its purge budget renews at, clamped to 1 to 100 as mimalloc
///   clamps it
#[must_use]
pub fn owed_pause(took: Duration, share: i64) -> Duration {
    // the share as mimalloc clamps it
    let share = u32::try_from(share.clamp(1, 100)).unwrap_or(25);
    // the rest of the thread's time for each part of it the piece took
    let pause = took.saturating_mul(100 - share) / share;
    // never a timer already due
    pause.max(OWED_PAUSE_FLOOR)
}

/// A shard's payment of what a purge budget left owed on its thread, shared with the task that pays it
/// ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
///
/// A check that finds the node past its memory pays the first piece itself and hands the rest to a task of its
/// own ([`pay_owed`]), which counts here what it pays. The shard takes the counts into its eviction figures,
/// and begins no second payment while one runs.
#[derive(Debug, Default)]
pub struct OwedPayment {
    /// Whether a task is paying now
    paying: Cell<bool>,
    /// The pieces the task paid since the shard last took its counts
    pieces: Cell<u64>,
    /// The bytes those pieces returned
    bytes: Cell<u64>,
}

impl OwedPayment {
    /// Whether a task is paying now
    #[must_use]
    pub fn paying(&self) -> bool {
        self.paying.get()
    }

    /// Mark a payment begun, before its task is spawned
    pub fn begin(&self) {
        self.paying.set(true);
    }

    /// Mark the payment ended, by its task once nothing is owed or by a spawn that failed
    pub fn end(&self) {
        self.paying.set(false);
    }

    /// Take the pieces the task paid and the bytes they returned since the last take
    pub fn take(&self) -> (u64, u64) {
        // each count read and started again
        (self.pieces.take(), self.bytes.take())
    }

    /// Count a piece the task paid
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes the piece returned
    fn paid(&self, bytes: usize) {
        self.pieces.set(self.pieces.get() + 1);
        self.bytes.set(self.bytes.get() + bytes as u64);
    }
}

/// Pay the rest of what the calling thread owes, a piece a poll, giving the core up after each piece for the
/// rest of the thread's share of what it took ([`owed_pause`]), until nothing is owed
/// ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
///
/// A whole payment at a check held its poll for 1.8 to 3.8 ms on the lab's fourth cell, longer than mimalloc's
/// own purge; a piece is one return of at most a huge page. It runs on its shard's executor, whose thread owns
/// the owed segments: no other thread could return them.
///
/// # Arguments
///
/// * `payment` - The shard's payment, which counts each piece and is marked ended once nothing is owed
/// * `first` - How long the check's own first piece took, which the first pause gives back its share of
pub async fn pay_owed(payment: Rc<OwedPayment>, first: Duration) {
    // the share the purge budget renews at, read once for the payment
    let share = owed_share();
    // what the piece before took, the check's own first
    let mut took = first;
    loop {
        // the core given up for the rest of the thread's share of what the last piece took
        glommio::timer::sleep(owed_pause(took, share)).await;
        // one piece, timed
        let started = Instant::now();
        let returned = return_owed_piece();
        // nothing owed any more: the payment ends
        if returned == 0 {
            break;
        }
        took = started.elapsed();
        payment.paid(returned);
    }
    payment.end();
}

/// The rows one piece of an evicted tree frees before the task freeing it gives its core up
/// ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
///
/// A deserialized 64 MiB partition of about 160,000 rows held its shard's loop about 30 ms dropped in one call, so a
/// piece of 1,024 rows is about 0.2 ms of it.
pub const FREE_PIECE_ROWS: usize = 1024;

/// How long the task freeing evicted trees sleeps between two pieces: never already due, so the executor polls its
/// reactor and the shard's loop runs between them, as the loader's pieces do
const FREE_PAUSE: Duration = Duration::from_micros(1);

/// The rows a piece of an evicted tree frees: the shard's own, or a test's
#[must_use]
pub fn free_piece_rows() -> usize {
    // a test's partitions are small, and it frees them in as many pieces as a large one's
    crate::server::faults::free_piece_rows().unwrap_or(FREE_PIECE_ROWS)
}

/// What an eviction hands over to be freed a piece at a time
/// ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
pub trait FreeInPieces {
    /// Drop at most `rows` of what is left, and say how many it dropped: fewer than `rows` once nothing is left
    ///
    /// # Arguments
    ///
    /// * `rows` - The most rows this piece drops
    fn free_piece(&mut self, rows: usize) -> usize;
}

impl<K, V> FreeInPieces for std::collections::btree_map::IntoIter<K, V> {
    /// Drop at most `rows` of the tree's rows, each as it is taken, every node freed once the walk has left it
    ///
    /// # Arguments
    ///
    /// * `rows` - The most rows this piece drops
    fn free_piece(&mut self, rows: usize) -> usize {
        // each row dropped as it is taken
        let mut freed = 0;
        while freed < rows && self.next().is_some() {
            freed += 1;
        }
        freed
    }
}

/// An evicted tree waiting on its shard's thread to be freed, and what its rows were counted at
struct QueuedTree {
    /// What is left of the tree
    tree: Box<dyn FreeInPieces>,
    /// What its rows were counted at when it was evicted
    bytes: usize,
}

thread_local! {
    /// Whether this thread's shard frees evicted trees on a task of its own, rather than where they were evicted
    static FREEING_ON: Cell<bool> = const { Cell::new(false) };
    /// The trees this thread's evictions handed over, the one being freed first
    static FREE_QUEUE: RefCell<VecDeque<QueuedTree>> = const { RefCell::new(VecDeque::new()) };
    /// What the queued trees' rows were counted at, together
    static FREE_QUEUED_BYTES: Cell<usize> = const { Cell::new(0) };
}

/// Have this thread's evictions hand their large trees to a task that frees them a piece a poll, called by a shard
/// as it starts ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
///
/// A thread that never calls it, a test's own executor among them, frees every tree where it is evicted.
pub fn enable_freeing() {
    FREEING_ON.with(|on| on.set(true));
}

/// Hand an evicted tree over to be freed a piece a poll on this thread, or free it now where this thread's shard has
/// not turned freeing on ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
///
/// The shard's counter of its rows was lowered when the tree was evicted; what it frees here is only memory the
/// allocator still holds until its last piece.
///
/// # Arguments
///
/// * `tree` - What is left of the tree, its rows taken a piece at a time
/// * `bytes` - What its rows were counted at
pub fn free_in_pieces<T: FreeInPieces + 'static>(tree: T, bytes: usize) {
    // a thread that frees nothing on a task of its own frees it here, as every eviction did before O229
    if !FREEING_ON.with(Cell::get) {
        drop(tree);
        return;
    }
    // queued behind whatever is being freed already, its bytes counted until its last piece
    FREE_QUEUE.with(|queue| queue.borrow_mut().push_back(QueuedTree { tree: Box::new(tree), bytes }));
    FREE_QUEUED_BYTES.with(|queued| queued.set(queued.get().saturating_add(bytes)));
}

/// Whether any evicted tree is waiting on this thread to be freed
#[must_use]
pub fn freeing() -> bool {
    // one borrow of this thread's queue
    FREE_QUEUE.with(|queue| !queue.borrow().is_empty())
}

/// What the evicted trees waiting on this thread to be freed were counted at, together
#[must_use]
pub fn freeing_bytes() -> usize {
    // one read
    FREE_QUEUED_BYTES.with(Cell::get)
}

/// Free every tree waiting on this thread at once, for a shard whose freeing task could not be spawned
pub fn free_all_queued() {
    // the queue taken whole, so no borrow of it is held while its trees drop
    let queued = FREE_QUEUE.with(|queue| std::mem::take(&mut *queue.borrow_mut()));
    FREE_QUEUED_BYTES.with(|bytes| bytes.set(0));
    drop(queued);
}

/// A shard's freeing of its evicted trees, shared with the task that frees them
/// ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
///
/// The task counts here what it frees, and the shard takes the counts into its eviction figures and begins no second
/// task while one runs.
#[derive(Debug, Default)]
pub struct Freeing {
    /// Whether a task is freeing now
    running: Cell<bool>,
    /// The pieces the task freed since the shard last took its counts
    pieces: Cell<u64>,
    /// The trees it finished
    trees: Cell<u64>,
    /// What those trees' rows were counted at
    bytes: Cell<u64>,
}

impl Freeing {
    /// Whether a task is freeing now
    #[must_use]
    pub fn running(&self) -> bool {
        self.running.get()
    }

    /// Mark the freeing begun, before its task is spawned
    pub fn begin(&self) {
        self.running.set(true);
    }

    /// Mark the freeing ended, by its task once nothing is queued or by a spawn that failed
    pub fn end(&self) {
        self.running.set(false);
    }

    /// Take the pieces freed, the trees finished and their bytes since the last take
    pub fn take(&self) -> (u64, u64, u64) {
        // each count read and started again
        (self.pieces.take(), self.trees.take(), self.bytes.take())
    }
}

/// Free one piece of the tree at the front of this thread's queue, counting it, and say whether a tree is still
/// queued ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
///
/// The tree is taken out of the queue while its rows drop, so no borrow of the queue is held across them, and put
/// back at the front if any are left, so a tree is freed whole before the next is begun.
///
/// # Arguments
///
/// * `state` - The shard's freeing, which counts the piece
/// * `rows` - The most rows the piece frees
pub fn free_queued_piece(state: &Freeing, rows: usize) -> bool {
    // the tree being freed, out of the queue
    let Some(mut queued) = FREE_QUEUE.with(|queue| queue.borrow_mut().pop_front()) else {
        return false;
    };
    // one piece of its rows, which a test may lengthen
    let freed = queued.tree.free_piece(rows);
    crate::server::faults::stretch_free_piece();
    state.pieces.set(state.pieces.get() + 1);
    if freed < rows {
        // nothing is left of it: its last nodes go with it, and its bytes leave the queue's
        FREE_QUEUED_BYTES.with(|bytes| bytes.set(bytes.get().saturating_sub(queued.bytes)));
        state.trees.set(state.trees.get() + 1);
        state.bytes.set(state.bytes.get() + queued.bytes as u64);
        drop(queued);
    } else {
        // rows are left, so it goes back to be freed on
        FREE_QUEUE.with(|queue| queue.borrow_mut().push_front(queued));
    }
    freeing()
}

/// Free every tree this thread's evictions queued, a piece a poll, sleeping between two pieces so the executor polls
/// its reactor and the shard's loop runs, until none is left ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
///
/// It runs on its shard's executor, whose thread allocated the trees: freed from it, every block goes back to the
/// thread's own heap at once, where freed from another thread it would wait on the shard's collection of what other
/// threads freed.
///
/// # Arguments
///
/// * `state` - The shard's freeing, which counts each piece and is marked ended once nothing is queued
pub async fn free_queued(state: Rc<Freeing>) {
    // the rows a piece frees, read once for the run
    let rows = free_piece_rows();
    // a piece a poll until nothing is queued
    while free_queued_piece(&state, rows) {
        glommio::timer::sleep(FREE_PAUSE).await;
    }
    state.end();
}

/// The share of its row budget a shard keeps past its node's floor: an eighth
///
/// A node past its floor cannot get under its memory by evicting rows, so whatever it keeps is
/// over the budget already; the reserve bounds that overshoot to an eighth of the rows' budgets
/// while leaving the shards a cache of their hottest rows, rather than none.
pub const ROW_RESERVE_SHARE: usize = 8;

/// One shard's rows, on a cache line of its own, so a shard's publish touches no other's line
#[derive(Debug, Default)]
#[repr(align(128))]
struct Slot {
    /// Every row the shard counts and its eviction list, in bytes
    rows: AtomicU64,
    /// What of them eviction could free: the partitions its eviction list names and the list
    evictable: AtomicU64,
}

/// What every shard of a node holds in rows, as each last published it
///
/// A shard publishes at every check of its node's memory, at most every quarter second, and before
/// it reports itself ready, so a check reads the node's rows at most a check old and the node's
/// readiness reads them as its shards started. Two figures a shard: every row it counts, which the
/// node's readiness takes out of its floor, and what eviction could free of them, which a check
/// judges by: a row past its last archive is held whatever is evicted.
#[derive(Debug)]
pub struct NodeRows {
    /// Each shard's rows and what of them eviction could free, one slot a shard
    slots: Box<[Slot]>,
}

impl NodeRows {
    /// A board of a node's shards, each holding nothing yet
    ///
    /// # Arguments
    ///
    /// * `shards` - How many shards the node runs
    #[must_use]
    pub fn new(shards: usize) -> Self {
        // one slot a shard, each its own cache line
        let slots = (0..shards.max(1)).map(|_| Slot::default()).collect();
        NodeRows { slots }
    }

    /// Publish what one shard's rows hold
    ///
    /// # Arguments
    ///
    /// * `shard` - The shard, by its id; one past the board is ignored
    /// * `rows` - Every row it counts and its eviction list, in bytes
    /// * `evictable` - What of them eviction could free, in bytes
    pub fn publish(&self, shard: usize, rows: usize, evictable: usize) {
        // a shard the board was not made for has nowhere to write
        if let Some(slot) = self.slots.get(shard) {
            slot.rows.store(u64::try_from(rows).unwrap_or(u64::MAX), Ordering::Relaxed);
            slot.evictable.store(u64::try_from(evictable).unwrap_or(u64::MAX), Ordering::Relaxed);
        }
    }

    /// Every row every shard counts, together, as each last published them
    #[must_use]
    pub fn rows(&self) -> u64 {
        // every slot, saturating rather than wrapping
        self.slots
            .iter()
            .fold(0u64, |total, slot| total.saturating_add(slot.rows.load(Ordering::Relaxed)))
    }

    /// What eviction could free of every shard's rows, together, as each last published it
    #[must_use]
    pub fn evictable(&self) -> u64 {
        // every slot, saturating rather than wrapping
        self.slots
            .iter()
            .fold(0u64, |total, slot| total.saturating_add(slot.evictable.load(Ordering::Relaxed)))
    }
}

/// What one check of the node's memory decided for one shard
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Judgement {
    /// The process is inside the node's memory
    Under,
    /// Past it by no more than eviction could free of the node's rows, so evicting can bring it
    /// under: the shard evicts as #149 has it
    Evict,
    /// Past it by more than eviction could free of every row of the node: the node is past its
    /// floor, and the shard evicts only when what it could free is above its reserve
    Floor {
        /// Whether the shard's rows are above its reserve
        evict: bool,
    },
}

/// The rows a shard keeps past its node's floor, out of its row budget
///
/// # Arguments
///
/// * `budget` - The shard's row budget
#[must_use]
pub fn reserve(budget: usize) -> usize {
    // an eighth of what the shard may hold
    budget / ROW_RESERVE_SHARE
}

/// What a pass past the node's floor evicts: what the shard's evictable rows hold above three fifths
/// of its reserve, so the pass after it waits until they pass the reserve again, as a budget's pass
/// leaves three fifths of its rows
///
/// # Arguments
///
/// * `evictable` - What the shard's eviction list names, as their tables charged them
/// * `reserve` - The evictable rows the shard keeps past the floor
#[must_use]
pub fn floor_need(evictable: usize, reserve: usize) -> usize {
    // down to three fifths of the reserve, and nothing of a list already under it
    evictable.saturating_sub(reserve / 5 * 3)
}

/// Judge one check of the node's memory for one shard
///
/// # Arguments
///
/// * `resident` - The process's resident bytes, as the kernel counts them
/// * `node_memory` - The node's memory budget
/// * `node_rows` - What eviction could free of every shard's rows, as last published
/// * `shard_rows` - What eviction could free of this shard's rows
/// * `reserve` - The evictable rows this shard keeps past the node's floor
#[must_use]
pub fn judge(resident: usize, node_memory: usize, node_rows: u64, shard_rows: usize, reserve: usize) -> Judgement {
    // inside its memory, nothing to judge
    let Some(excess) = resident.checked_sub(node_memory).filter(|excess| *excess > 0) else {
        return Judgement::Under;
    };
    // evicting every evictable row of the node would free what it holds: enough, and the pass is
    // worth it
    if node_rows >= u64::try_from(excess).unwrap_or(u64::MAX) {
        return Judgement::Evict;
    }
    // not enough: the node is past its floor, and the shard keeps its reserve
    Judgement::Floor {
        evict: shard_rows > reserve,
    }
}

/// Warn that the node is past its floor, at most once every [`WARN_EVERY`] across its shards
static FLOOR_WARNINGS: Throttle = Throttle::new();

/// Warn that a check found the node past its floor, unless one did lately
///
/// # Arguments
///
/// * `resident` - The process's resident bytes
/// * `node_memory` - The node's memory budget
/// * `node_rows` - What eviction could free of every shard's rows
/// * `reserve` - The evictable rows the warning shard keeps past the floor
pub fn warn_floor(resident: usize, node_memory: usize, node_rows: u64, reserve: usize) {
    // one a quiet spell, and a count of the checks held back since
    let Some(held) = FLOOR_WARNINGS.pass(WARN_EVERY) else {
        return;
    };
    // what holds the node over its memory once every row it could evict is gone
    let floor = u64::try_from(resident).unwrap_or(u64::MAX).saturating_sub(node_rows);
    event!(
        Level::WARN,
        msg = "this node is past its memory by more than its rows hold, so evicting rows cannot bring it under: \
               its shards keep their rows to a reserve until it is under; raise resources.node_memory past the floor",
        resident,
        node_memory,
        node_rows,
        floor,
        reserve_a_shard = reserve,
        checks_held_back = held,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A node past its memory by more than eviction could free is past its floor, and a shard there
    /// evicts only while its rows are above its reserve: never at a check that finds them under it,
    /// which is what every check did before ([item 338](../../../docs/src/appendix/resolved/resident-floor-reserve.md))
    #[test]
    fn a_node_past_its_floor_evicts_only_above_its_reserve() {
        // a node of 1 GiB holding 1.6 GiB with 100 MiB of rows: 600 MiB over, the rows a sixth of it
        let (gib, mib) = (1usize << 30, 1usize << 20);
        let resident = gib + 600 * mib;
        let rows = 100 * mib as u64;
        // a shard of 20 MiB of rows keeps them past a reserve of 30
        assert_eq!(judge(resident, gib, rows, 20 * mib, 30 * mib), Judgement::Floor { evict: false });
        // and one of 40 evicts what passes it
        assert_eq!(judge(resident, gib, rows, 40 * mib, 30 * mib), Judgement::Floor { evict: true });
        // a node with no rows at all is past its floor too, and evicts nothing
        assert_eq!(judge(resident, gib, 0, 0, 30 * mib), Judgement::Floor { evict: false });
        // the reserve is an eighth of a shard's budget, and a pass there leaves three fifths of it
        assert_eq!(reserve(160 * mib), 20 * mib);
        assert_eq!(floor_need(40 * mib, 20 * mib), 28 * mib);
        assert_eq!(floor_need(10 * mib, 20 * mib), 0);
    }

    /// A node its rows can bring back under its memory is judged as #149 judged it, and a node
    /// inside its memory not at all
    #[test]
    fn a_node_its_rows_can_bring_under_is_judged_as_before() {
        // 1 GiB of budget, 50 MiB over, 100 MiB of rows: every shard evicts, whatever its share
        let (gib, mib) = (1usize << 30, 1usize << 20);
        assert_eq!(judge(gib + 50 * mib, gib, 100 * mib as u64, 0, 30 * mib), Judgement::Evict);
        // over by exactly what the rows hold is still worth the pass
        assert_eq!(judge(gib + 100 * mib, gib, 100 * mib as u64, 10, 30 * mib), Judgement::Evict);
        // at the budget or under it, nothing
        assert_eq!(judge(gib, gib, 0, 40 * mib, 30 * mib), Judgement::Under);
        assert_eq!(judge(gib - mib, gib, 0, 40 * mib, 30 * mib), Judgement::Under);
    }

    /// The board sums every shard's rows, and what of them eviction could free, as each last
    /// published them, and ignores a shard it was not made for
    #[test]
    fn a_nodes_rows_are_every_shards_last_published() {
        // three shards, each publishing, one twice
        let board = NodeRows::new(3);
        board.publish(0, 10, 4);
        board.publish(1, 20, 20);
        board.publish(2, 30, 0);
        board.publish(1, 5, 1);
        assert_eq!((board.rows(), board.evictable()), (45, 5));
        // a shard past the board writes nowhere
        board.publish(7, 1_000, 1_000);
        assert_eq!((board.rows(), board.evictable()), (45, 5));
    }

    /// The eviction list keeps the sum of what it names through every way in and out: a partition
    /// named again counts once at its new size, and one taken out by key or as the least recently
    /// used takes its size with it
    #[test]
    fn an_eviction_lists_bytes_follow_what_it_names() {
        let mut list = EvictionList::<(u8, u64)>::unbounded();
        assert_eq!(list.put((0, 1), 100), None);
        assert_eq!(list.put((0, 2), 50), None);
        // named again, at its new size
        assert_eq!(list.put((0, 1), 70), Some(100));
        assert_eq!((list.len(), list.bytes()), (2, 120));
        // out by key, and a key it never named takes nothing
        assert_eq!(list.pop(&(0, 2)), Some(50));
        assert_eq!(list.pop(&(0, 9)), None);
        assert_eq!(list.bytes(), 70);
        // and the least recently used, with its size
        assert_eq!(list.pop_lru(), Some(((0, 1), 70)));
        assert!(list.is_empty());
        assert_eq!(list.bytes(), 0);
    }

    /// A payment's pause gives its thread back the rest of the budget's share of each piece's time, and is
    /// never a timer already due (O219)
    #[test]
    fn a_payments_pause_gives_its_thread_back_the_rest_of_its_share() {
        // at a quarter, three times what the piece took
        assert_eq!(owed_pause(Duration::from_micros(100), 25), Duration::from_micros(300));
        // at half, as long as it took
        assert_eq!(owed_pause(Duration::from_micros(400), 50), Duration::from_micros(400));
        // at the whole of the thread's time, or after a piece that took nothing, the floor
        assert_eq!(owed_pause(Duration::from_micros(400), 100), OWED_PAUSE_FLOOR);
        assert_eq!(owed_pause(Duration::ZERO, 25), OWED_PAUSE_FLOOR);
        // a share past either end clamped as mimalloc clamps it
        assert_eq!(owed_pause(Duration::from_micros(10), 0), Duration::from_micros(990));
        assert_eq!(owed_pause(Duration::from_micros(400), 400), OWED_PAUSE_FLOOR);
    }

    /// A payment's counts are taken once, and its mark says whether a task pays (O219)
    #[test]
    fn a_payments_counts_are_taken_once() {
        let payment = OwedPayment::default();
        assert!(!payment.paying());
        // begun, and two pieces paid
        payment.begin();
        payment.paid(2 << 20);
        payment.paid(64 << 10);
        assert!(payment.paying());
        // taken once, then nothing
        assert_eq!(payment.take(), (2, (2 << 20) + (64 << 10)));
        assert_eq!(payment.take(), (0, 0));
        // and ended
        payment.end();
        assert!(!payment.paying());
    }

    /// A tree handed over on a thread that frees on a task of its own is queued and freed by that task at most a piece
    /// of rows a poll, its bytes counted until its last piece, and the task ends once nothing is queued (O229)
    #[test]
    fn a_queued_tree_is_freed_a_piece_a_poll() {
        glommio::LocalExecutorBuilder::default()
            .spawn(|| async move {
                enable_freeing();
                // a tree of 2,500 rows and a small one behind it, counted at 1,000 and 10 bytes
                let tree: std::collections::BTreeMap<u64, u64> = (0..2_500).map(|row| (row, row)).collect();
                free_in_pieces(tree.into_iter(), 1_000);
                let small: std::collections::BTreeMap<u64, u64> = (0..3).map(|row| (row, row)).collect();
                free_in_pieces(small.into_iter(), 10);
                assert!(freeing());
                assert_eq!(freeing_bytes(), 1_010);
                // a piece of 1,024 rows at a time: the large tree takes three, the small one a fourth
                let state = Rc::new(Freeing::default());
                assert!(free_queued_piece(&state, FREE_PIECE_ROWS));
                assert!(free_queued_piece(&state, FREE_PIECE_ROWS));
                assert_eq!((freeing_bytes(), state.take()), (1_010, (2, 0, 0)), "the large tree's first two pieces");
                assert!(free_queued_piece(&state, FREE_PIECE_ROWS), "the small tree is still queued");
                assert_eq!((freeing_bytes(), state.take()), (10, (1, 1, 1_000)), "the large tree finished");
                // and the task frees the rest, then ends
                state.begin();
                free_queued(state.clone()).await;
                assert!(!state.running());
                assert!(!freeing());
                assert_eq!((freeing_bytes(), state.take()), (0, (1, 1, 10)));
            })
            .expect("the executor started")
            .join()
            .expect("the executor ran");
    }

    /// A tree handed over on a thread whose shard never turned freeing on is freed where it is, nothing queued (O229)
    #[test]
    fn a_tree_is_freed_where_it_is_unless_freeing_is_on() {
        std::thread::spawn(|| {
            // a thread of its own, which no shard turned freeing on for
            let tree: std::collections::BTreeMap<u64, u64> = (0..2_500).map(|row| (row, row)).collect();
            free_in_pieces(tree.into_iter(), 1_000);
            assert!(!freeing());
            assert_eq!(freeing_bytes(), 0);
        })
        .join()
        .expect("the thread ran");
    }

    /// A payment on a thread that owes nothing pays no piece and marks itself ended after its first pause
    /// (O219)
    #[test]
    fn a_payment_owing_nothing_ends_after_its_first_pause() {
        glommio::LocalExecutorBuilder::default()
            .spawn(|| async move {
                let payment = Rc::new(OwedPayment::default());
                payment.begin();
                // nothing is owed on a thread without a purge budget
                pay_owed(payment.clone(), Duration::ZERO).await;
                assert!(!payment.paying(), "a payment owing nothing never ended");
                assert_eq!(payment.take(), (0, 0));
            })
            .expect("the executor started")
            .join()
            .expect("the executor ran");
    }
}
