//! A budget of memory carved out of `node_memory` for buffers that are not rows
//! ([F118](../../../docs/src/features/scan-budget.md))
//!
//! Object work holds memory that is not a row, and so does a scan: a page being read, the records
//! read off an archive for it, the answer waiting to be written. Without a budget each grows the
//! resident set past `node_memory`, and every shard then evicts forty percent of its rows for bytes
//! that are not theirs, item 191's failure with another guest
//! ([S13](../../../docs/src/object-storage/isolation.md#memory),
//! [W7](../../../docs/src/future-work/scans/isolation.md#memory)). So each kind of buffer is drawn
//! from a budget of its own, carved out of the node's memory before the rows' budget is: an object
//! executor's ([`crate::server::objects::budget`]), or a node's scans'.
//!
//! # Invariants
//!
//! **Nothing grows past a budget.** A draw that does not fit waits a bounded time, then is shed
//! by name, and the bytes it would have held are never allocated.
//!
//! **A draw is returned when what it held is dropped**: a [`Permit`] gives its bytes back, on
//! whichever thread drops it.
//!
//! **Each budget says its own sheds**: a budget's warnings are throttled by the budget, so one
//! budget shedding never silences another's.
//!
//! **A budget in turn serves its waiting draws in the order they came** (the scan budget, since
//! [F135](../../../docs/src/features/scan-budget-floor.md)), ~~a draw that does not wait refused while any draw
//! waits~~ **by their latency level, then in the order they came** since
//! [F178](../../../docs/src/features/latency-levels-places-and-budget.md): a draw that does not wait is refused while
//! a draw at its level or above waits, or a lower level's draw passed over past [`LEVEL_FORCED_AFTER`] waits. The
//! draw served next alone draws, and only it waits past its own bound, up to [`TURN_WAIT`] or until its caller gives it
//! up. Every other waiter is shed at its own bound, so one that holds permits gives them back and the draw served next
//! is never waiting on a draw queued behind it. A lower level's head passed over by a higher level's draws for
//! [`LEVEL_FORCED_AFTER`] is served next once the draw served now is gone, so a Bulk page's draws are never starved
//! by a Standard page's. A budget made by [`Budget::new`] has no turns and draws as it always did, whatever level
//! asks.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::{event, Level};

use super::objects::inflight::{Throttle, WARN_EVERY};
#[cfg(doc)]
use super::turns::LEVEL_FORCED_AFTER;
use super::turns::{LeveledTurns, Standing};
use crate::shared::levels::LatencyLevel;

/// How long a draw that does not fit waits for room before it is shed
pub const DRAW_WAIT: Duration = Duration::from_millis(250);

/// The longest a draw at the head of a budget in turn waits for room, counted from when it began
/// to wait ([F135](../../../docs/src/features/scan-budget-floor.md))
///
/// Under the eleven seconds a scan page's waiter goes without progress before it gives the page up,
/// so a page whose caller gives none up is shed by name before it would be. Room frees within it:
/// every page in flight ends in bounded time, a paced one short once it waited a second for its
/// device, and a waiter behind the head is shed at its own bound.
pub const TURN_WAIT: Duration = Duration::from_secs(10);

/// A draw that found no room: what it needed, and what the budget holds at most
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shed {
    /// The bytes it asked for
    pub needed: u64,
    /// The bytes the budget may hold
    pub limit: u64,
}

impl Shed {
    /// Whether no wait could ever have satisfied the draw: it asked for more than the budget holds
    #[must_use]
    pub fn never_fits(&self) -> bool {
        self.needed > self.limit
    }
}

/// A budget of memory, every buffer of its kind drawn from it before it is allocated
#[derive(Debug)]
pub struct Budget {
    /// What the budget is, as its warnings name it, such as "an object executor's budget"
    name: &'static str,
    /// The bytes it may hold
    limit: u64,
    /// The bytes drawn now
    used: AtomicU64,
    /// The most bytes it ever held at once
    peak: AtomicU64,
    /// The draws shed since it was made
    shed: AtomicU64,
    /// The draws that found no room at once and were served after waiting their turn
    waited: AtomicU64,
    /// Its warnings that a draw was shed, one logged every [`WARN_EVERY`] with the count of the rest
    warned: Throttle,
    /// Its waiting draws by level and in the order they came, for a budget that serves them in turn (F135, F178)
    turns: Option<LeveledTurns>,
}

/// Bytes drawn from a budget, given back when dropped
#[derive(Debug)]
pub struct Permit {
    /// The budget
    budget: Arc<Budget>,
    /// The bytes
    bytes: u64,
}

impl Permit {
    /// The bytes this permit holds
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Give back every byte past some, keeping the rest: what a holder that drew for more than
    /// it came to hold does, so the room goes to the draws waiting for it
    /// ([F141](../../../docs/src/features/scan-pages-over-tablets.md))
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes to keep; a permit that holds no more than these is left as it is
    pub fn shrink_to(&mut self, bytes: u64) {
        if self.bytes > bytes {
            self.budget.used.fetch_sub(self.bytes - bytes, Ordering::AcqRel);
            self.bytes = bytes;
        }
    }

    /// Move some of this permit's bytes into a permit of their own on the same budget, the budget's
    /// `used` left as it is: what a scan page does with the bytes of the records it keeps for its later
    /// walks, which go with the page rather than with the answer they were drawn beside
    /// ([O191](../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// Returns the new permit, holding the bytes asked for or every byte this one held if fewer.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes to move
    #[must_use]
    pub fn split_off(&mut self, bytes: u64) -> Permit {
        // no more than this one holds, which keeps the rest; nothing drawn or given back
        let moved = bytes.min(self.bytes);
        self.bytes -= moved;
        Permit {
            budget: self.budget.clone(),
            bytes: moved,
        }
    }
}

impl Drop for Permit {
    /// Give the bytes back
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

impl Budget {
    /// A budget of so many bytes, whose draws find room in no order
    ///
    /// # Arguments
    ///
    /// * `name` - What it is, as its warnings name it
    /// * `limit` - The bytes it may hold
    #[must_use]
    pub fn new(name: &'static str, limit: u64) -> Arc<Self> {
        Arc::new(Self::build(name, limit, None))
    }

    /// A budget of so many bytes that serves its waiting draws ~~in the order they came~~
    /// ([F135](../../../docs/src/features/scan-budget-floor.md)) by their level, then in the order they came, a lower
    /// level's head passed over for [`LEVEL_FORCED_AFTER`] served next
    /// ([F178](../../../docs/src/features/latency-levels-places-and-budget.md))
    ///
    /// # Arguments
    ///
    /// * `name` - What it is, as its warnings name it
    /// * `limit` - The bytes it may hold
    #[must_use]
    pub fn in_turn(name: &'static str, limit: u64) -> Arc<Self> {
        Arc::new(Self::build(name, limit, Some(LeveledTurns::default())))
    }

    /// A budget in turn whose lower level's head is forced after a bound of a test's own, which a test of the order
    /// alone sets past its run (F178)
    ///
    /// # Arguments
    ///
    /// * `name` - What it is, as its warnings name it
    /// * `limit` - The bytes it may hold
    /// * `forced_after` - How long a lower level's head waits passed over before it is served next
    #[cfg(test)]
    #[must_use]
    pub fn in_turn_forced_after(name: &'static str, limit: u64, forced_after: Duration) -> Arc<Self> {
        Arc::new(Self::build(name, limit, Some(LeveledTurns::new(forced_after))))
    }

    /// A budget of so many bytes, with turns or without
    ///
    /// # Arguments
    ///
    /// * `name` - What it is, as its warnings name it
    /// * `limit` - The bytes it may hold
    /// * `turns` - Its queue of waiting draws, if it serves them in turn
    fn build(name: &'static str, limit: u64, turns: Option<LeveledTurns>) -> Self {
        Budget {
            name,
            limit,
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            shed: AtomicU64::new(0),
            waited: AtomicU64::new(0),
            warned: Throttle::new(),
            turns,
        }
    }

    /// Draw bytes if they fit now, and on a budget in turn only while no draw waits for room at the level or above,
    /// nor any draw passed over past its bound; a lower level's waiters a draw takes past are passed over from now
    /// ([F178](../../../docs/src/features/latency-levels-places-and-budget.md))
    ///
    /// # Arguments
    ///
    /// * `level` - The latency level of what draws, which a budget without turns never reads
    /// * `bytes` - The bytes
    #[must_use]
    pub fn try_draw(self: &Arc<Self>, level: LatencyLevel, bytes: u64) -> Option<Permit> {
        let Some(turns) = &self.turns else {
            // a budget without turns: room in no order
            return self.take(bytes);
        };
        // a draw waiting its turn at this level or above, or forced, is never overtaken by one that does not wait
        // (F135, F178); one atomic load
        if !turns.admits(level) {
            return None;
        }
        let permit = self.take(bytes)?;
        // a lower level's head it took past is passed over from now, its clock toward its turn started
        if turns.waits_below(level) {
            turns.overtook(level, Instant::now());
        }
        Some(permit)
    }

    /// Take bytes if they fit now, whoever waits
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    fn take(self: &Arc<Self>, bytes: u64) -> Option<Permit> {
        let mut used = self.used.load(Ordering::Acquire);
        loop {
            let after = used.checked_add(bytes)?;
            if after > self.limit {
                return None;
            }
            match self
                .used
                .compare_exchange_weak(used, after, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    // the most it ever held, for a run's figures
                    self.peak.fetch_max(after, Ordering::Relaxed);
                    return Some(Permit {
                        budget: self.clone(),
                        bytes,
                    });
                }
                Err(now) => used = now,
            }
        }
    }

    /// Draw bytes, waiting up to a bound for room, then shed by name
    ///
    /// # Arguments
    ///
    /// * `level` - The latency level of what draws, which a budget without turns never reads
    /// * `bytes` - The bytes
    /// * `wait` - How long to wait for room, past which a budget in turn waits only for the draw it serves next
    ///
    /// # Errors
    ///
    /// [`Shed`] once the wait runs out, or at once for a draw past the whole budget.
    pub async fn draw(self: &Arc<Self>, level: LatencyLevel, bytes: u64, wait: Duration) -> Result<Permit, Shed> {
        self.draw_until(level, bytes, wait, || false).await
    }

    /// Draw bytes, waiting for room until a bound or until the caller gives the draw up, then shed
    /// by name
    ///
    /// A budget without turns waits up to `wait`, as every draw did. A budget in turn queues a draw
    /// that finds no room at once, or finds a draw waiting before it: the head alone draws, and
    /// waits until it fits, `given_up` says its caller no longer wants it, or [`TURN_WAIT`] has
    /// passed since it began to wait; a draw behind the head is shed once `wait` has passed
    /// ([F135](../../../docs/src/features/scan-budget-floor.md)). Since
    /// [F178](../../../docs/src/features/latency-levels-places-and-budget.md) it queues behind a draw at its level or
    /// above alone, the draw served next is the highest level's head unless a lower level's head was passed over for
    /// [`LEVEL_FORCED_AFTER`], and only the draw served next waits past `wait`.
    ///
    /// # Arguments
    ///
    /// * `level` - The latency level of what draws, which a budget without turns never reads
    /// * `bytes` - The bytes
    /// * `wait` - How long a draw waits for room anywhere but at the head of a budget in turn
    /// * `given_up` - Whether the draw's caller has given it up, asked between its tries
    ///
    /// # Errors
    ///
    /// [`Shed`] once its wait runs out or its caller gives it up, or at once for a draw past the
    /// whole budget.
    pub async fn draw_until<G: Fn() -> bool>(
        self: &Arc<Self>,
        level: LatencyLevel,
        bytes: u64,
        wait: Duration,
        given_up: G,
    ) -> Result<Permit, Shed> {
        // a draw no wait can ever satisfy is shed at once
        if bytes > self.limit {
            return Err(self.note_shed(bytes));
        }
        let Some(turns) = &self.turns else {
            // a budget without turns: room found in no order, up to the draw's wait
            let deadline = Instant::now() + wait;
            loop {
                if let Some(permit) = self.take(bytes) {
                    return Ok(permit);
                }
                if Instant::now() >= deadline || given_up() {
                    return Err(self.note_shed(bytes));
                }
                glommio::timer::sleep(Duration::from_millis(1)).await;
            }
        };
        // nobody waiting at its level or above, none forced, and room free: drawn at once, past any lower level's
        // waiters (F178)
        if let Some(permit) = self.try_draw(level, bytes) {
            return Ok(permit);
        }
        // otherwise it waits its turn at its level, its place left on every way out
        let started = Instant::now();
        let turn = turns.enter(level, started);
        // when this draw last stood neither served next nor held off by a forced draw, which its own wait counts from:
        // a draw displaced from its turn, or held off, is never shed for the time it was
        // ([Resolved #516 and #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
        let mut counted_from = started;
        loop {
            let now = Instant::now();
            let standing = turn.standing(now);
            // the draw served next alone draws, so no draw behind it takes the room it waits for
            if standing == Standing::Served {
                if let Some(permit) = self.take(bytes) {
                    self.waited.fetch_add(1, Ordering::Relaxed);
                    return Ok(permit);
                }
            }
            // served next or held off, its wait is not running; queued, it runs from when it last was either
            if standing != Standing::Queued {
                counted_from = now;
            }
            // the draw served next waits up to its own bound, every other up to its wait queued, giving its permits back,
            // and none past the bound a draw served next has
            let waited_out = now.saturating_duration_since(counted_from) >= wait;
            if waited_out || started.elapsed() >= TURN_WAIT.max(wait) || given_up() {
                drop(turn);
                return Err(self.note_shed(bytes));
            }
            glommio::timer::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Count a draw that found no room, and say so once a while, since a full budget sheds every
    /// draw after it ([F108](../../../docs/src/features/object-work-in-flight.md))
    ///
    /// # Arguments
    ///
    /// * `bytes` - What the draw asked for
    pub fn note_shed(&self, bytes: u64) -> Shed {
        self.shed.fetch_add(1, Ordering::Relaxed);
        if let Some(besides) = self.warned.pass(WARN_EVERY) {
            // the object store's warning reads as it did before this budget was shared (F118)
            event!(
                Level::WARN,
                msg = %format_args!("{} shed a draw that found no room in its wait", self.name),
                needed = bytes,
                used = self.used(),
                limit = self.limit,
                shed_besides = besides,
            );
        }
        Shed {
            needed: bytes,
            limit: self.limit,
        }
    }

    /// What the budget is, as its warnings name it
    #[must_use]
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// The bytes drawn now
    #[must_use]
    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    /// The most bytes it ever held at once
    #[must_use]
    pub fn peak(&self) -> u64 {
        self.peak.load(Ordering::Relaxed)
    }

    /// The bytes it may hold
    #[must_use]
    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// The draws shed since it was made
    #[must_use]
    pub fn shed(&self) -> u64 {
        self.shed.load(Ordering::Relaxed)
    }

    /// The draws that found no room at once and were served after waiting their turn (F135)
    #[must_use]
    pub fn waited(&self) -> u64 {
        self.waited.load(Ordering::Relaxed)
    }

    /// How many draws are waiting their turn now, none on a budget without turns (F135)
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.turns.as_ref().map_or(0, LeveledTurns::waiting)
    }

    /// How many times a lower level's draw passed over past its bound was served next, none on a budget without turns
    /// ([F178](../../../docs/src/features/latency-levels-places-and-budget.md))
    #[must_use]
    pub fn forced(&self) -> u64 {
        self.turns.as_ref().map_or(0, LeveledTurns::forced)
    }

    /// How many times a draw of one level, passed over past its bound, was served next, none on a budget without turns
    /// ([F180](../../../docs/src/features/bench-latency-levels.md))
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    #[must_use]
    pub fn forced_at(&self, level: LatencyLevel) -> u64 {
        self.turns.as_ref().map_or(0, |turns| turns.forced_at(level))
    }
}

#[cfg(test)]
mod tests {
    use super::{Budget, DRAW_WAIT, TURN_WAIT};
    use crate::shared::levels::LatencyLevel;
    use glommio::LocalExecutorBuilder;
    use std::cell::Cell;
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    /// A permit shrunk gives back what it held past what it keeps, at once, and the rest when it
    /// is dropped; a permit asked to keep more than it holds is left as it is
    /// ([F141](../../../docs/src/features/scan-pages-over-tablets.md))
    #[test]
    fn a_permit_shrunk_gives_back_what_it_no_longer_holds() {
        let budget = Budget::new("a test's budget", 10 << 20);
        let mut permit = budget.try_draw(LatencyLevel::Bulk, 8 << 20).expect("fits");
        assert!(budget.try_draw(LatencyLevel::Bulk, 4 << 20).is_none());
        // shrunk to two, six go back, and a draw that found no room finds it
        permit.shrink_to(2 << 20);
        assert_eq!(permit.bytes(), 2 << 20);
        assert_eq!(budget.used(), 2 << 20);
        let other = budget.try_draw(LatencyLevel::Bulk, 8 << 20).expect("the room given back");
        // a permit never grows by being asked to keep more
        permit.shrink_to(9 << 20);
        assert_eq!(permit.bytes(), 2 << 20);
        assert_eq!(budget.used(), 10 << 20);
        // shrunk to nothing it holds nothing, and its drop gives nothing back twice
        permit.shrink_to(0);
        assert_eq!(budget.used(), 8 << 20);
        drop(permit);
        assert_eq!(budget.used(), 8 << 20);
        drop(other);
        assert_eq!(budget.used(), 0);
        assert_eq!(budget.peak(), 10 << 20);
    }

    /// A permit's bytes split off into a permit of their own leave the budget's use as it was, each part
    /// giving back only its own bytes when dropped, and a split past what a permit holds takes all of it
    /// ([O191](../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    #[test]
    fn a_permit_split_keeps_the_budgets_use() {
        let budget = Budget::new("a test's budget", 10 << 20);
        let mut permit = budget.try_draw(LatencyLevel::Bulk, 6 << 20).expect("fits");
        // two of the six split off: nothing drawn, nothing given back
        let part = permit.split_off(2 << 20);
        assert_eq!((permit.bytes(), part.bytes()), (4 << 20, 2 << 20));
        assert_eq!(budget.used(), 6 << 20);
        // each gives back its own
        drop(part);
        assert_eq!(budget.used(), 4 << 20);
        // a split past what it holds takes all of it, and leaves nothing to give back twice
        let rest = permit.split_off(9 << 20);
        assert_eq!((permit.bytes(), rest.bytes()), (0, 4 << 20));
        drop(permit);
        assert_eq!(budget.used(), 4 << 20);
        drop(rest);
        assert_eq!(budget.used(), 0);
    }

    /// A draw fits or it does not, a permit gives its bytes back on drop, and the peak is kept
    #[test]
    fn a_budget_holds_what_is_drawn_and_no_more() {
        let budget = Budget::new("a test's budget", 10 << 20);
        let first = budget.try_draw(LatencyLevel::Bulk, 6 << 20).expect("fits");
        assert!(budget.try_draw(LatencyLevel::Bulk, 6 << 20).is_none());
        assert_eq!(budget.used(), 6 << 20);
        assert_eq!(first.bytes(), 6 << 20);
        drop(first);
        assert_eq!(budget.used(), 0);
        assert_eq!(budget.peak(), 6 << 20);
    }

    /// A draw that never fits is shed at once, one that does not fit now after its wait, and two
    /// budgets count their sheds apart
    #[test]
    fn a_draw_is_shed_by_its_own_budget() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                let budget = Budget::new("a test's budget", 1 << 20);
                let other = Budget::new("another test's budget", 1 << 20);
                // past the whole budget: at once, never fitting
                let started = Instant::now();
                let never = budget.draw(LatencyLevel::Bulk, 2 << 20, DRAW_WAIT).await.expect_err("drew past the budget");
                assert!(never.never_fits());
                assert!(started.elapsed() < DRAW_WAIT);
                // held full: shed after the wait, fitting once room is made
                let held = budget.try_draw(LatencyLevel::Bulk, 1 << 20).expect("fits");
                let started = Instant::now();
                let later = budget.draw(LatencyLevel::Bulk, 1, DRAW_WAIT).await.expect_err("drew past what was free");
                assert!(!later.never_fits());
                assert!(started.elapsed() >= DRAW_WAIT);
                drop(held);
                assert!(budget.draw(LatencyLevel::Bulk, 1, DRAW_WAIT).await.is_ok());
                assert_eq!((budget.shed(), other.shed()), (2, 0));
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A budget in turn serves its waiting draws in the order they came: its head waits past a
    /// draw's bound for the room it needs and is served once the room is given back, a draw that
    /// does not wait is refused while it waits, a draw behind it is shed at its own bound, and a head
    /// its caller gives up is shed at once ([F135](../../../docs/src/features/scan-budget-floor.md))
    #[test]
    fn a_budgets_waiters_are_served_in_turn() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                let budget = Budget::in_turn("a test's budget", 10 << 20);
                // six of ten mebibytes held, so a draw of six waits
                let held = budget.try_draw(LatencyLevel::Bulk, 6 << 20).expect("fits");
                let head = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move { budget.draw(LatencyLevel::Bulk, 6 << 20, DRAW_WAIT).await })
                };
                // past a draw's bound the head still waits, at the head of the queue
                glommio::timer::sleep(DRAW_WAIT + Duration::from_millis(100)).await;
                assert_eq!(budget.waiting(), 1, "the head was shed at a draw's bound");
                // four mebibytes are free, and a draw that does not wait is refused them
                assert!(budget.try_draw(LatencyLevel::Bulk, 1 << 20).is_none(), "a draw that does not wait overtook the head");
                // a draw behind the head waits its own bound and is shed, never served first
                let started = Instant::now();
                let behind = budget.draw(LatencyLevel::Bulk, 1 << 20, DRAW_WAIT).await.expect_err("a draw behind the head was served first");
                assert!(!behind.never_fits());
                assert!(started.elapsed() >= DRAW_WAIT && started.elapsed() < TURN_WAIT, "{:?}", started.elapsed());
                // the room given back, the head is served
                drop(held);
                let served = head.await.expect("the head was served once its room was given back");
                assert_eq!(served.bytes(), 6 << 20);
                assert_eq!((budget.waited(), budget.shed(), budget.waiting()), (1, 1, 0));
                // and a head whose caller gives it up is shed then, not at its bound
                let given_up = Rc::new(Cell::new(false));
                let abandoned = {
                    let (budget, given_up) = (budget.clone(), given_up.clone());
                    glommio::spawn_local(async move { budget.draw_until(LatencyLevel::Bulk, 6 << 20, DRAW_WAIT, || given_up.get()).await })
                };
                glommio::timer::sleep(Duration::from_millis(50)).await;
                let started = Instant::now();
                given_up.set(true);
                assert!(abandoned.await.is_err(), "a given up head was served");
                assert!(started.elapsed() < DRAW_WAIT, "a given up head waited {:?}", started.elapsed());
                assert_eq!(budget.waiting(), 0, "a given up head kept its place");
                // nobody waiting, a draw that fits is drawn at once
                drop(served);
                assert!(budget.try_draw(LatencyLevel::Bulk, 10 << 20).is_some());
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A budget without turns finds room for its draws in no order, as every budget did before
    /// F135: a draw that does not wait takes room while another waits, and the waiting draw is shed
    /// at its bound
    #[test]
    fn a_budget_out_of_turn_is_unchanged() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                let budget = Budget::new("a test's budget", 10 << 20);
                let held = budget.try_draw(LatencyLevel::Bulk, 6 << 20).expect("fits");
                let waiting = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move { budget.draw(LatencyLevel::Bulk, 6 << 20, DRAW_WAIT).await })
                };
                glommio::timer::sleep(Duration::from_millis(50)).await;
                // the small draw takes the free room beside the waiting one
                assert!(budget.try_draw(LatencyLevel::Bulk, 1 << 20).is_some(), "a budget without turns refused a draw that fits");
                assert_eq!(budget.waiting(), 0);
                // and the waiting draw is shed at its bound, as before
                let shed = waiting.await.expect_err("the draw was served with its room held");
                assert!(!shed.never_fits());
                assert_eq!((budget.waited(), budget.shed()), (0, 1));
                drop(held);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }
    /// A budget in turn lets a draw of a higher level take past a lower level's waiting draw, and queues it behind
    /// one at its level or above; a draw of a lower level is refused while a higher one waits
    /// ([F178](../../../docs/src/features/latency-levels-places-and-budget.md))
    #[test]
    fn a_higher_levels_draw_overtakes_a_waiting_lower_one() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                // a bound past the test's run, so the order alone is judged
                let budget = Budget::in_turn_forced_after("a test's budget", 10 << 20, Duration::from_secs(3600));
                let held = budget.try_draw(LatencyLevel::Bulk, 6 << 20).expect("fits");
                // a Bulk draw of six waits for room
                let bulk = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move { budget.draw(LatencyLevel::Bulk, 6 << 20, TURN_WAIT).await })
                };
                glommio::timer::sleep(Duration::from_millis(20)).await;
                assert_eq!(budget.waiting(), 1);
                // a Bulk draw that does not wait is refused behind it, a Standard one takes past it
                assert!(budget.try_draw(LatencyLevel::Bulk, 1 << 20).is_none(), "a Bulk draw overtook a Bulk waiter");
                let standard = budget.try_draw(LatencyLevel::Standard, 1 << 20).expect("a Standard draw was held behind Bulk");
                // a Standard draw that must wait, seven of ten held, is served ahead of the Bulk one once room is given back
                let waiting = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move { budget.draw(LatencyLevel::Standard, 4 << 20, TURN_WAIT).await })
                };
                glommio::timer::sleep(Duration::from_millis(20)).await;
                assert_eq!(budget.waiting(), 2);
                // nothing below Critical takes while a Standard draw waits
                assert!(budget.try_draw(LatencyLevel::Standard, 1).is_none());
                assert!(budget.try_draw(LatencyLevel::Bulk, 1).is_none());
                let critical = budget.try_draw(LatencyLevel::Critical, 1).expect("a Critical draw was held behind Standard");
                drop(critical);
                // six given back: the Standard draw is served, and the Bulk one still waits for its room, five held
                drop(held);
                let served = waiting.await.expect("the Standard draw was served");
                glommio::timer::sleep(Duration::from_millis(20)).await;
                assert_eq!(budget.waiting(), 1, "the Bulk draw was served before its room was free");
                // the rest given back, the Bulk draw is served
                drop((served, standard));
                let bulk = bulk.await.expect("the Bulk draw was served once its room was given back");
                assert_eq!(bulk.bytes(), 6 << 20);
                assert_eq!((budget.shed(), budget.waiting(), budget.forced()), (0, 0, 0));
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A Bulk draw passed over by a steady run of Standard draws on a full budget is served once it has been passed
    /// over for its bound, never held behind them until they stop, nor shed (F178)
    #[test]
    fn a_bulk_draw_passed_over_by_standard_draws_is_served_after_its_bound() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                let budget = Budget::in_turn("a test's budget", 2 << 20);
                let churn = Duration::from_millis(300);
                let started = Instant::now();
                // Standard draws of one mebibyte each held 3 ms, a new one every millisecond for the churn: three at
                // once wanted of two, so a Standard draw always waits
                let feeder = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move {
                        let mut draws = Vec::new();
                        while started.elapsed() < churn {
                            let budget = budget.clone();
                            draws.push(glommio::spawn_local(async move {
                                let permit = budget.draw(LatencyLevel::Standard, 1 << 20, Duration::from_secs(5)).await;
                                glommio::timer::sleep(Duration::from_millis(3)).await;
                                permit.is_ok()
                            }));
                            glommio::timer::sleep(Duration::from_millis(1)).await;
                        }
                        // every Standard draw served in the end
                        let mut served = 0;
                        for draw in draws {
                            served += usize::from(draw.await);
                        }
                        served
                    })
                };
                // a Bulk draw once the churn is under way
                glommio::timer::sleep(Duration::from_millis(20)).await;
                let asked = Instant::now();
                let bulk = budget.draw(LatencyLevel::Bulk, 1 << 20, Duration::from_secs(5)).await;
                let waited = asked.elapsed();
                assert!(bulk.is_ok(), "the Bulk draw was shed");
                drop(bulk);
                // served within a few of its bounds, while the churn still ran, rather than at its end
                assert!(started.elapsed() < churn, "the Bulk draw waited out the Standard draws: {waited:?}");
                assert!(budget.forced() >= 1, "the Bulk draw was never forced");
                feeder.await;
                assert_eq!(budget.shed(), 0);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }
    /// A Bulk draw served next past its wait and then displaced from its turn by a Standard draw waits its wait again
    /// from then, never shed the moment it is displaced, and is served once its room is given back
    /// ([Resolved #516](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
    #[test]
    fn a_draw_displaced_from_its_turn_waits_its_wait_again() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                // a bound past the test's run, so nothing is forced
                let budget = Budget::in_turn_forced_after("a test's budget", 2 << 20, Duration::from_secs(3600));
                let held = budget.try_draw(LatencyLevel::Bulk, 2 << 20).expect("fits");
                // a Bulk draw waits, served next, past its wait
                let bulk = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move { budget.draw(LatencyLevel::Bulk, 1 << 20, DRAW_WAIT).await })
                };
                glommio::timer::sleep(DRAW_WAIT + Duration::from_millis(50)).await;
                assert_eq!(budget.waiting(), 1, "the Bulk draw served next was shed at its wait");
                // a Standard draw displaces it from its turn
                let standard = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move { budget.draw(LatencyLevel::Standard, 1 << 20, DRAW_WAIT).await })
                };
                glommio::timer::sleep(Duration::from_millis(50)).await;
                assert_eq!((budget.waiting(), budget.shed()), (2, 0), "the displaced Bulk draw was shed");
                // the room given back, the Standard draw is served, then the Bulk one
                drop(held);
                let standard = standard.await.expect("the Standard draw was served");
                let bulk = bulk.await.expect("the displaced Bulk draw was served");
                assert_eq!((standard.bytes(), bulk.bytes()), (1 << 20, 1 << 20));
                assert_eq!(budget.shed(), 0);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A Critical draw held off by a forced Bulk draw with no room is not shed for the time it was held off: the forced
    /// draw holds it off for its hold at most, and the Critical draw is served
    /// ([Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
    #[test]
    fn a_draw_held_off_by_a_forced_draw_is_not_shed() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                let budget = Budget::in_turn_forced_after("a test's budget", 10 << 20, Duration::from_millis(10));
                // six of ten held, and a Bulk draw of six waiting, which no room will ever be given back for
                let held = budget.try_draw(LatencyLevel::Bulk, 6 << 20).expect("fits");
                let bulk = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move { budget.draw(LatencyLevel::Bulk, 6 << 20, TURN_WAIT).await })
                };
                glommio::timer::sleep(Duration::from_millis(5)).await;
                // Standard takes pass it over, a run of them past its bound, so it is forced
                let started = Instant::now();
                while budget.forced() == 0 {
                    assert!(started.elapsed() < Duration::from_secs(1), "the Bulk draw was never forced");
                    drop(budget.try_draw(LatencyLevel::Standard, 1));
                    glommio::timer::sleep(Duration::from_millis(2)).await;
                }
                // a Critical draw that does not wait is refused, and one that waits its wait is not shed
                assert!(budget.try_draw(LatencyLevel::Critical, 1 << 20).is_none());
                let asked = Instant::now();
                let critical = budget.draw(LatencyLevel::Critical, 1 << 20, DRAW_WAIT).await;
                assert!(critical.is_ok(), "the Critical draw was shed after {:?} held off", asked.elapsed());
                drop(critical);
                // the Bulk draw still waits, and is served once its room is given back
                drop(held);
                assert!(bulk.await.is_ok(), "the Bulk draw was shed");
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }
}
