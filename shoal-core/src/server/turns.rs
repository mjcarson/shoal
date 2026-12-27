//! Waiters on a shared resource, served in the order they came
//!
//! A device's scan takes and their reads waiting for a place were served this way first
//! ([item 355](../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md)): a bucket grants a
//! take only whole, so a page asking a burst starved behind pages taking less. A node's scan budget
//! serves its draws the same way since [F135](../../../docs/src/features/scan-budget-floor.md), so a
//! page whose row fits the budget alone is never starved of its room by smaller pages.
//!
//! # Invariants
//!
//! **A place is left on every way out**: a [`Turn`] leaves its queue when it drops, from the head or
//! from wherever its waiter gave up, so no place a waiter gave up holds the queue.
//!
//! **Whether anyone waits is one atomic load** ([`Turns::is_empty`]), so a resource that asks it on
//! every use pays no lock while nobody waits.
//!
//! # Waiters by level
//!
//! Since [F178](../../../docs/src/features/latency-levels-places-and-budget.md) a node's scan budget serves its draws by
//! their latency level, then in the order they came ([`LeveledTurns`]): a Standard page's draw is never queued behind a
//! Bulk page's. One waiter is served next, and only it takes the resource. A lower level's head passed over by a higher
//! level's waiters or draws for [`LEVEL_FORCED_AFTER`], F174's bound on a shard's inbox, is served next once the waiter
//! served now is gone, and no higher waiter displaces it, so Bulk is never starved.
//!
//! **Whether a level may take without waiting is one atomic load** ([`LeveledTurns::admits`]): a mask of the levels
//! holding waiters and of whether a forced waiter waits.
//!
//! **The waiter served next is a level's head**, the oldest of its level, so a level is served in the order it came.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::shared::levels::LatencyLevel;

/// The waiters on one resource, served in the order they came
#[derive(Debug, Default)]
pub struct Turns {
    /// The next ticket, and the tickets waiting, the head's turn first
    state: Mutex<(u64, VecDeque<u64>)>,
    /// How many places are taken, read without the lock
    waiting: AtomicUsize,
}

impl Turns {
    /// Take a place at the back of the queue, left again when the place drops
    pub fn enter(&self) -> Turn<'_> {
        // the ticket and its place together, so the order is the order of entry
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let ticket = state.0;
        state.0 = state.0.wrapping_add(1);
        state.1.push_back(ticket);
        // counted under the lock, so the count is never below the places taken
        self.waiting.fetch_add(1, Ordering::AcqRel);
        Turn { turns: self, ticket }
    }

    /// Whether no waiter holds a place, read without the lock
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.waiting.load(Ordering::Acquire) == 0
    }

    /// How many waiters hold a place
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }
}

/// One waiter's place in a queue, left on every way out, so no place a waiter gave up holds the
/// queue
pub struct Turn<'a> {
    /// The queue
    turns: &'a Turns,
    /// Its ticket
    ticket: u64,
}

impl Turn<'_> {
    /// Whether it is this waiter's turn: its ticket at the head
    #[must_use]
    pub fn is_mine(&self) -> bool {
        self.turns.state.lock().unwrap_or_else(PoisonError::into_inner).1.front() == Some(&self.ticket)
    }
}

impl Drop for Turn<'_> {
    /// Leave the queue, from the head or from wherever the waiter gave up
    fn drop(&mut self) {
        let mut state = self.turns.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.1.front() == Some(&self.ticket) {
            state.1.pop_front();
        } else {
            state.1.retain(|ticket| *ticket != self.ticket);
        }
        // uncounted under the lock, after its place is gone
        self.turns.waiting.fetch_sub(1, Ordering::AcqRel);
    }
}

/// How long a lower level's head waits passed over by a higher level's waiters or draws before it is served next: F174's
/// bound on a shard's inbox, so Bulk is never starved of a resource kept by level
/// ([F178](../../../docs/src/features/latency-levels-places-and-budget.md))
///
/// ~~One overtake started the clock, which ran on until the head left its level's front~~: since
/// [Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md) the head must be passed over
/// for the bound with no gap as long as the bound between two overtakes, so one overtake forces nothing.
pub const LEVEL_FORCED_AFTER: Duration = crate::server::shard::FORCED_EVERY;

/// The longest a forced waiter holds every other level off: past it, still unserved, it is served as its level is and
/// its clock starts again, so a forced Bulk draw with no room never locks out Standard and Critical until its room is
/// given back ([Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md)); a draw's wait
/// in a budget, so a draw it held off is held no longer than it would wait
pub const LEVEL_FORCED_HOLD: Duration = crate::server::budget::DRAW_WAIT;

/// How many levels a request may name, each a queue of a leveled resource's waiters
const LEVELS: usize = LatencyLevel::ALL.len();

/// The bit of a leveled queue's mask that says a waiter passed over past its bound waits
const FORCED_BIT: u8 = 1 << LEVELS;

/// The bits of a leveled queue's mask of a level and every level above it
///
/// # Arguments
///
/// * `level` - The level
const fn at_or_above(level: LatencyLevel) -> u8 {
    // one bit a level, Critical's lowest
    (1 << (level.index() + 1)) - 1
}

/// The waiter a leveled queue serves next
#[derive(Debug, Clone, Copy)]
struct Served {
    /// Its ticket
    ticket: u64,
    /// Where its level sits in [`LatencyLevel::ALL`]
    level: usize,
    /// Whether it was passed over past its bound when chosen or since, so no higher level's waiter displaces it
    forced: bool,
    /// When it was forced, if it is: it holds every other level off for [`LEVEL_FORCED_HOLD`] at most
    /// ([Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
    forced_at: Option<Instant>,
}

/// A lower level's head passed over by a higher level's waiters or draws
#[derive(Debug, Clone, Copy)]
struct Passed {
    /// The head's ticket
    ticket: u64,
    /// When it was first passed over in this run of overtakes
    since: Instant,
    /// When it was last passed over: a gap past the bound ends the run, and its clock starts again at the next
    /// ([Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
    last: Instant,
}

/// Where a waiter stands in a leveled queue now
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// It is the waiter served next, which alone takes the resource
    Served,
    /// A forced waiter of another level is served next and holds every other level off, for a bounded time this
    /// waiter's own wait does not count ([Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
    HeldOff,
    /// It waits behind the waiter served next
    Queued,
}

/// A leveled queue's state, kept under its lock
#[derive(Debug, Default)]
struct LeveledState {
    /// The next ticket, which orders every waiter by when it came
    next: u64,
    /// The tickets waiting at each level, each level's oldest first, Critical's level first
    queues: [VecDeque<u64>; LEVELS],
    /// The waiter served next, if one is chosen
    served: Option<Served>,
    /// Each level's head, and when it was first and last passed over by a higher level's waiter or draw, which stops
    /// when that head leaves its level's front or goes the bound unpassed
    passed: [Option<Passed>; LEVELS],
}

/// The waiters on one resource, served by their latency level and then in the order they came, a lower level's head
/// passed over past its bound served next once the waiter served now is gone
/// ([F178](../../../docs/src/features/latency-levels-places-and-budget.md))
#[derive(Debug)]
pub struct LeveledTurns {
    /// The waiters and the one served next
    state: Mutex<LeveledState>,
    /// One bit a level holding a waiter, Critical's lowest, and [`FORCED_BIT`] while a forced waiter waits, read
    /// without the lock
    mask: AtomicU8,
    /// How many places are taken, read without the lock
    waiting: AtomicUsize,
    /// How many times a waiter served next was forced, a count a level, Critical's first, which a test and a node's
    /// figures read ([F180](../../../docs/src/features/bench-latency-levels.md))
    forced: [AtomicU64; LEVELS],
    /// How long a lower level's head waits passed over before it is forced
    forced_after: Duration,
    /// How long a forced waiter holds every other level off at most (Resolved #517)
    forced_hold: Duration,
}

impl Default for LeveledTurns {
    /// No waiter, a lower level's head forced at [`LEVEL_FORCED_AFTER`]
    fn default() -> Self {
        LeveledTurns::new(LEVEL_FORCED_AFTER)
    }
}

impl LeveledTurns {
    /// No waiter, a lower level's head forced once it was passed over this long
    ///
    /// # Arguments
    ///
    /// * `forced_after` - How long a lower level's head waits passed over before it is served next
    #[must_use]
    pub fn new(forced_after: Duration) -> Self {
        LeveledTurns::with_hold(forced_after, LEVEL_FORCED_HOLD)
    }

    /// No waiter, a lower level's head forced once it was passed over this long, and a forced waiter holding the rest
    /// off this long at most, which a test sets apart from a draw's wait (Resolved #517)
    ///
    /// # Arguments
    ///
    /// * `forced_after` - How long a lower level's head waits passed over before it is served next
    /// * `forced_hold` - How long a forced waiter holds every other level off at most
    #[must_use]
    pub fn with_hold(forced_after: Duration, forced_hold: Duration) -> Self {
        LeveledTurns {
            state: Mutex::new(LeveledState::default()),
            mask: AtomicU8::new(0),
            waiting: AtomicUsize::new(0),
            forced: std::array::from_fn(|_| AtomicU64::new(0)),
            forced_after,
            forced_hold,
        }
    }

    /// Take a place at the back of a level's queue, left again when the place drops
    ///
    /// # Arguments
    ///
    /// * `level` - The waiter's level
    /// * `now` - The time now
    pub fn enter(&self, level: LatencyLevel, now: Instant) -> LeveledTurn<'_> {
        // the ticket and its place together, so a level's order is the order of entry
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let ticket = state.next;
        state.next = state.next.wrapping_add(1);
        state.queues[level.index()].push_back(ticket);
        // counted under the lock, so the count is never below the places taken
        self.waiting.fetch_add(1, Ordering::AcqRel);
        // a higher level's waiter displaces one served now that is not forced, and passes the lower heads over
        self.resolve(&mut state, now);
        LeveledTurn {
            turns: self,
            ticket,
            level: level.index(),
        }
    }

    /// Whether a level may take without waiting: no waiter at it or above, and no waiter forced, read without the lock
    ///
    /// # Arguments
    ///
    /// * `level` - The level that would take
    #[must_use]
    pub fn admits(&self, level: LatencyLevel) -> bool {
        // most often nobody waits, and one load says so
        self.mask.load(Ordering::Acquire) & (FORCED_BIT | at_or_above(level)) == 0
    }

    /// Whether a level below this one holds a waiter, which a take at this level passes over, read without the lock
    ///
    /// # Arguments
    ///
    /// * `level` - The level that took
    #[must_use]
    pub fn waits_below(&self, level: LatencyLevel) -> bool {
        // every level's bit past this one's and its betters'
        let below = ((1u8 << LEVELS) - 1) & !at_or_above(level);
        self.mask.load(Ordering::Acquire) & below != 0
    }

    /// Count every lower level's head as passed over now: a take at this level was admitted while they waited
    ///
    /// # Arguments
    ///
    /// * `level` - The level that took
    /// * `now` - The time now
    pub fn overtook(&self, level: LatencyLevel, now: Instant) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        // each lower level's head passed over now, its run of overtakes carried on or begun again (Resolved #517)
        for lower in (level.index() + 1)..LEVELS {
            let Some(&head) = state.queues[lower].front() else {
                continue;
            };
            state.passed[lower] = Some(self.passed_now(state.passed[lower], head, now));
        }
        self.resolve(&mut state, now);
    }

    /// A head passed over now: its run carried on if it was passed over within the bound, else begun again now
    /// ([Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
    ///
    /// # Arguments
    ///
    /// * `passed` - Its level's run of overtakes so far, if any
    /// * `head` - The head's ticket
    /// * `now` - The time now
    fn passed_now(&self, passed: Option<Passed>, head: u64, now: Instant) -> Passed {
        match passed {
            // the same head passed over again within the bound: the run goes on
            Some(run) if run.ticket == head && now.saturating_duration_since(run.last) <= self.forced_after => {
                Passed { last: now, ..run }
            }
            // a new head, or a gap past the bound: a run begins
            _ => Passed {
                ticket: head,
                since: now,
                last: now,
            },
        }
    }

    /// Whether no waiter holds a place, read without the lock
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.waiting.load(Ordering::Acquire) == 0
    }

    /// How many waiters hold a place
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    /// How many times a waiter served next was forced, passed over past its bound
    #[must_use]
    pub fn forced(&self) -> u64 {
        self.forced.iter().map(|count| count.load(Ordering::Relaxed)).sum()
    }

    /// How many times a waiter of one level served next was forced, passed over past its bound
    /// ([F180](../../../docs/src/features/bench-latency-levels.md))
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    #[must_use]
    pub fn forced_at(&self, level: LatencyLevel) -> u64 {
        self.forced[level.index()].load(Ordering::Relaxed)
    }

    /// Bring the waiter served next and the mask up to now, under the lock
    ///
    /// Each level's head is passed over from the first time it is found waiting below a higher level's waiter, and is
    /// forced once that has lasted the bound. The waiter served now becomes forced once its own clock runs past the
    /// bound, and while it is not a higher level's waiter displaces it. With none served, the head forced longest is
    /// chosen, else the highest level's head.
    ///
    /// # Arguments
    ///
    /// * `state` - The queue's state, its lock held
    /// * `now` - The time now
    fn resolve(&self, state: &mut LeveledState, now: Instant) {
        self.bring_up(state, now, true);
    }

    /// Bring the queue's clocks and mask up to now, under the lock, and choose a waiter to serve next if none is
    /// and `choose` says to: a waiter leaving chooses none, so the next to ask chooses at its own time
    ///
    /// # Arguments
    ///
    /// * `state` - The queue's state, its lock held
    /// * `now` - The time now
    /// * `choose` - Whether to choose a waiter to serve next if none is
    fn bring_up(&self, state: &mut LeveledState, now: Instant, choose: bool) {
        // a forced waiter still unserved past its hold is served as its level is from now, its clock begun again, so a
        // forced draw with no room never holds the other levels off until its room is given back (Resolved #517)
        if let Some(served) = state.served {
            let held_out = served.forced_at.is_some_and(|at| now.saturating_duration_since(at) >= self.forced_hold);
            if held_out && state.queues[served.level].front() == Some(&served.ticket) {
                state.served = Some(Served {
                    forced: false,
                    forced_at: None,
                    ..served
                });
                state.passed[served.level] = None;
            }
        }
        // each level's head passed over while a higher level holds a waiter, its run ended once it leaves the front or
        // goes the bound unpassed (Resolved #517)
        let mut higher = false;
        for level in 0..LEVELS {
            match state.queues[level].front().copied() {
                None => state.passed[level] = None,
                Some(head) => {
                    if state.passed[level].is_some_and(|run| {
                        run.ticket != head || now.saturating_duration_since(run.last) > self.forced_after
                    }) {
                        state.passed[level] = None;
                    }
                    if higher {
                        state.passed[level] = Some(self.passed_now(state.passed[level], head, now));
                    }
                    higher = true;
                }
            }
        }
        // which heads are forced, passed over the bound or longer with no gap as long as it
        let forced: [bool; LEVELS] = std::array::from_fn(|level| {
            state.passed[level].is_some_and(|run| now.saturating_duration_since(run.since) >= self.forced_after)
        });
        // the waiter served now: gone, forced from now, or displaced by a higher level's waiter while it is not forced
        if let Some(served) = state.served {
            if state.queues[served.level].front() != Some(&served.ticket) {
                state.served = None;
            } else if !served.forced && forced[served.level] {
                state.served = Some(Served {
                    forced: true,
                    forced_at: Some(now),
                    ..served
                });
                self.forced[served.level].fetch_add(1, Ordering::Relaxed);
            } else if !served.forced && state.queues[..served.level].iter().any(|queue| !queue.is_empty()) {
                state.served = None;
            }
        }
        // none served: the head forced longest, else the highest level's head
        if choose && state.served.is_none() {
            let longest = (0..LEVELS)
                .filter(|level| forced[*level])
                .min_by_key(|level| state.passed[*level].map(|run| (run.since, run.ticket)));
            state.served = match longest {
                Some(level) => {
                    self.forced[level].fetch_add(1, Ordering::Relaxed);
                    state.queues[level].front().map(|&ticket| Served {
                        ticket,
                        level,
                        forced: true,
                        forced_at: Some(now),
                    })
                }
                None => (0..LEVELS).find_map(|level| {
                    state.queues[level].front().map(|&ticket| Served {
                        ticket,
                        level,
                        forced: false,
                        forced_at: None,
                    })
                }),
            };
        }
        // the mask a take without waiting reads: the levels holding waiters, and whether a forced one waits, served
        // or not yet
        let mut mask = 0u8;
        for level in 0..LEVELS {
            if !state.queues[level].is_empty() {
                mask |= 1 << level;
            }
            if forced[level] {
                mask |= FORCED_BIT;
            }
        }
        if state.served.is_some_and(|served| served.forced) {
            mask |= FORCED_BIT;
        }
        self.mask.store(mask, Ordering::Release);
    }
}

/// One waiter's place in a leveled queue, left on every way out, so no place a waiter gave up holds the queue
pub struct LeveledTurn<'a> {
    /// The queue
    turns: &'a LeveledTurns,
    /// Its ticket
    ticket: u64,
    /// Where its level sits in [`LatencyLevel::ALL`]
    level: usize,
}

impl LeveledTurn<'_> {
    /// Whether this waiter is the one served next, the queue brought up to now first
    ///
    /// # Arguments
    ///
    /// * `now` - The time now
    #[must_use]
    pub fn is_mine(&self, now: Instant) -> bool {
        self.standing(now) == Standing::Served
    }

    /// Where this waiter stands now, the queue brought up to now first: served next, held off by a forced waiter of a
    /// lower level, or queued ([Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
    ///
    /// # Arguments
    ///
    /// * `now` - The time now
    #[must_use]
    pub fn standing(&self, now: Instant) -> Standing {
        let mut state = self.turns.state.lock().unwrap_or_else(PoisonError::into_inner);
        self.turns.resolve(&mut state, now);
        match state.served {
            // this waiter alone takes
            Some(served) if served.ticket == self.ticket => Standing::Served,
            // a forced waiter below it holds it off, where it would otherwise displace that waiter
            Some(served) if served.forced && self.level < served.level => Standing::HeldOff,
            // anything else waits its turn
            _ => Standing::Queued,
        }
    }
}

impl Drop for LeveledTurn<'_> {
    /// Leave the queue, from its level's front or from wherever the waiter gave up, its mask brought up to now
    fn drop(&mut self) {
        let mut state = self.turns.state.lock().unwrap_or_else(PoisonError::into_inner);
        let queue = &mut state.queues[self.level];
        if queue.front() == Some(&self.ticket) {
            queue.pop_front();
        } else {
            queue.retain(|ticket| *ticket != self.ticket);
        }
        // uncounted under the lock, after its place is gone
        self.turns.waiting.fetch_sub(1, Ordering::AcqRel);
        // no longer served, and none chosen in its place: the next waiter to ask chooses, at its own time
        if state.served.is_some_and(|served| served.ticket == self.ticket) {
            state.served = None;
        }
        self.turns.bring_up(&mut state, Instant::now(), false);
    }
}

#[cfg(test)]
mod tests {
    use super::{LeveledTurns, Standing, Turns};
    use crate::shared::levels::LatencyLevel;
    use std::time::{Duration, Instant};

    /// Waiters are served in the order they came, a place given up from the middle holds nobody,
    /// and the count says whether anyone waits
    #[test]
    fn turns_are_served_in_the_order_they_came() {
        let turns = Turns::default();
        assert!(turns.is_empty());
        // three places, the first at the head
        let first = turns.enter();
        let second = turns.enter();
        let third = turns.enter();
        assert_eq!(turns.waiting(), 3);
        assert!(first.is_mine() && !second.is_mine() && !third.is_mine());
        // the middle one gives up, and the head's leaving makes the third the head
        drop(second);
        assert!(!third.is_mine());
        drop(first);
        assert!(third.is_mine());
        assert_eq!(turns.waiting(), 1);
        drop(third);
        assert!(turns.is_empty());
    }
    /// A leveled queue serves its highest level's oldest waiter first, then the next level's, each level in the order
    /// it came ([F178](../../../docs/src/features/latency-levels-places-and-budget.md))
    #[test]
    fn leveled_turns_serve_the_highest_level_then_arrival() {
        let turns = LeveledTurns::new(Duration::from_secs(3600));
        let now = Instant::now();
        // two Bulk waiters, then a Standard and a Critical one
        let first_bulk = turns.enter(LatencyLevel::Bulk, now);
        let second_bulk = turns.enter(LatencyLevel::Bulk, now);
        let standard = turns.enter(LatencyLevel::Standard, now);
        let critical = turns.enter(LatencyLevel::Critical, now);
        assert_eq!(turns.waiting(), 4);
        // Critical first, then Standard, then Bulk in the order it came
        assert!(critical.is_mine(now) && !standard.is_mine(now) && !first_bulk.is_mine(now));
        drop(critical);
        assert!(standard.is_mine(now) && !first_bulk.is_mine(now));
        drop(standard);
        assert!(first_bulk.is_mine(now) && !second_bulk.is_mine(now));
        // a Bulk waiter giving up from behind holds nobody
        drop(second_bulk);
        assert!(first_bulk.is_mine(now));
        drop(first_bulk);
        assert!(turns.is_empty());
        assert_eq!(turns.forced(), 0);
    }

    /// A take without waiting is admitted only while nothing waits at its level or above and nothing forced waits, and
    /// a lower level's waiter is passed over by it (F178)
    #[test]
    fn a_take_is_admitted_above_every_waiter_only() {
        let turns = LeveledTurns::new(Duration::from_secs(3600));
        let now = Instant::now();
        // nobody waits: every level takes
        assert!(LatencyLevel::ALL.into_iter().all(|level| turns.admits(level)));
        // a Bulk waiter: Standard and Critical take past it, Bulk waits behind it
        let bulk = turns.enter(LatencyLevel::Bulk, now);
        assert!(turns.admits(LatencyLevel::Critical) && turns.admits(LatencyLevel::Standard));
        assert!(!turns.admits(LatencyLevel::Bulk));
        assert!(turns.waits_below(LatencyLevel::Standard) && !turns.waits_below(LatencyLevel::Bulk));
        // a Standard waiter too: only Critical takes past them
        let standard = turns.enter(LatencyLevel::Standard, now);
        assert!(turns.admits(LatencyLevel::Critical));
        assert!(!turns.admits(LatencyLevel::Standard) && !turns.admits(LatencyLevel::Bulk));
        drop(standard);
        drop(bulk);
        assert!(LatencyLevel::ALL.into_iter().all(|level| turns.admits(level)));
    }

    /// A waiter served next that is not forced is displaced by a higher level's waiter, and served again once that
    /// one is gone (F178)
    #[test]
    fn a_lower_turn_is_displaced_by_a_higher_one() {
        let turns = LeveledTurns::new(Duration::from_millis(10));
        let start = Instant::now();
        let bulk = turns.enter(LatencyLevel::Bulk, start);
        assert!(bulk.is_mine(start));
        // a Standard waiter a millisecond later takes its turn
        let at = start + Duration::from_millis(1);
        let standard = turns.enter(LatencyLevel::Standard, at);
        assert!(standard.is_mine(at) && !bulk.is_mine(at));
        // gone before the Bulk waiter's bound, the Bulk one is served again, unforced
        drop(standard);
        assert!(bulk.is_mine(at));
        assert_eq!(turns.forced(), 0);
    }

    /// A lower level's head passed over by a higher level's waiters for its bound is served next once the waiter
    /// served now is gone, ahead of every higher level's waiter, and no higher waiter displaces it (F178)
    #[test]
    fn a_lower_head_passed_over_past_its_bound_is_served_next() {
        let turns = LeveledTurns::new(Duration::from_millis(10));
        let start = Instant::now();
        let bulk = turns.enter(LatencyLevel::Bulk, start);
        let first = turns.enter(LatencyLevel::Standard, start);
        let second = turns.enter(LatencyLevel::Standard, start);
        assert!(first.is_mine(start) && !bulk.is_mine(start));
        // past its bound the Bulk head is forced, but the Standard waiter served now keeps its turn
        let past = start + Duration::from_millis(10);
        assert!(first.is_mine(past) && !bulk.is_mine(past));
        // and a forced waiter refuses every take without waiting, Critical's too
        assert!(!turns.admits(LatencyLevel::Critical));
        // once that one is gone, the Bulk head is served ahead of the Standard waiter behind it
        drop(first);
        assert!(bulk.is_mine(past) && !second.is_mine(past));
        // and neither a Standard nor a Critical waiter displaces it
        let critical = turns.enter(LatencyLevel::Critical, past);
        assert!(bulk.is_mine(past) && !critical.is_mine(past));
        assert_eq!(turns.forced(), 1);
        // counted at the level it was forced at, Bulk's (F180)
        assert_eq!(
            LatencyLevel::ALL.map(|level| turns.forced_at(level)),
            [0, 0, 1],
            "a forced waiter is counted at its level"
        );
        // gone, the highest level's head is served again
        drop(bulk);
        assert!(critical.is_mine(past));
        drop(critical);
        assert!(second.is_mine(past));
    }

    /// A lower level's waiter served next becomes forced once takes of a higher level have passed it over for its
    /// bound, so neither a higher waiter nor a higher take overtakes it from then on (F178)
    #[test]
    fn a_forced_turn_is_never_displaced() {
        let turns = LeveledTurns::new(Duration::from_millis(10));
        let start = Instant::now();
        let bulk = turns.enter(LatencyLevel::Bulk, start);
        assert!(bulk.is_mine(start));
        // a Standard take overtakes it, and starts its clock
        assert!(turns.admits(LatencyLevel::Standard));
        turns.overtook(LatencyLevel::Standard, start);
        // under its bound it is still displaced by a Standard waiter
        let early = start + Duration::from_millis(5);
        let standard = turns.enter(LatencyLevel::Standard, early);
        assert!(standard.is_mine(early) && !bulk.is_mine(early));
        drop(standard);
        // past it, it is forced: it keeps its turn, and no take of any level is admitted
        let past = start + Duration::from_millis(10);
        assert!(bulk.is_mine(past));
        assert!(LatencyLevel::ALL.into_iter().all(|level| !turns.admits(level)));
        let critical = turns.enter(LatencyLevel::Critical, past);
        assert!(bulk.is_mine(past) && !critical.is_mine(past));
        assert_eq!(turns.forced(), 1);
        drop(bulk);
        assert!(critical.is_mine(past));
    }
    /// One take of a higher level forces nothing: a lower head is forced only once it has been passed over for its
    /// bound with no gap as long as the bound, so a Critical take is still admitted after it
    /// ([Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
    #[test]
    fn one_overtake_forces_nothing() {
        let bound = Duration::from_millis(10);
        let turns = LeveledTurns::new(bound);
        let start = Instant::now();
        let bulk = turns.enter(LatencyLevel::Bulk, start);
        // one Standard take past the Bulk waiter
        turns.overtook(LatencyLevel::Standard, start);
        // past the bound with no take since, nothing is forced, and every level above Bulk may take
        let later = start + Duration::from_millis(11);
        assert!(bulk.is_mine(later));
        assert!(turns.admits(LatencyLevel::Critical) && turns.admits(LatencyLevel::Standard));
        assert_eq!(turns.forced(), 0, "one overtake forced the Bulk head");
        // a run of takes each within the bound of the last forces it once the run has lasted the bound
        let mut at = later;
        for _ in 0..3 {
            turns.overtook(LatencyLevel::Standard, at);
            at += Duration::from_millis(5);
        }
        assert!(bulk.is_mine(at));
        assert_eq!(turns.forced(), 1, "a run of overtakes past the bound did not force the head");
        assert!(!turns.admits(LatencyLevel::Critical));
    }

    /// A forced waiter holds every other level off for its hold at most: past it, still unserved, a higher waiter
    /// displaces it, and it is forced again only by another run of overtakes; a waiter of a higher level it holds off
    /// stands held off, one of its own level queued
    /// ([Resolved #517](../../../docs/src/appendix/resolved/leveled-draws-keep-their-bound.md))
    #[test]
    fn a_forced_turn_holds_the_rest_off_for_its_hold_at_most() {
        let (bound, hold) = (Duration::from_millis(10), Duration::from_millis(50));
        let turns = LeveledTurns::with_hold(bound, hold);
        let start = Instant::now();
        let bulk = turns.enter(LatencyLevel::Bulk, start);
        let behind = turns.enter(LatencyLevel::Bulk, start);
        // a Standard waiter passes it over for the bound, then leaves, and the Bulk head is forced
        let standard = turns.enter(LatencyLevel::Standard, start);
        let forced_at = start + bound;
        assert!(standard.is_mine(forced_at));
        drop(standard);
        assert!(bulk.is_mine(forced_at));
        assert_eq!(turns.forced(), 1);
        // a Critical waiter is held off by it, the Bulk waiter behind it only queued, and no take is admitted
        let critical = turns.enter(LatencyLevel::Critical, forced_at);
        assert_eq!(critical.standing(forced_at), Standing::HeldOff);
        assert_eq!(behind.standing(forced_at), Standing::Queued);
        assert!(!turns.admits(LatencyLevel::Critical));
        // within its hold it keeps its turn
        let within = forced_at + hold - Duration::from_millis(1);
        assert!(bulk.is_mine(within) && !critical.is_mine(within));
        // past its hold, still unserved, the Critical waiter displaces it
        let past = forced_at + hold;
        assert_eq!(critical.standing(past), Standing::Served);
        assert_eq!(bulk.standing(past), Standing::Queued);
        // and passed over by the Critical waiter for another bound it is forced again, served once that one is gone
        let again = past + bound;
        assert!(critical.is_mine(again));
        assert!(!turns.admits(LatencyLevel::Critical), "a head forced again let a take past it");
        drop(critical);
        assert!(bulk.is_mine(again));
        assert_eq!(turns.forced(), 2);
    }
}
