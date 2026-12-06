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
//! [F135](../../../docs/src/features/scan-budget-floor.md)): a draw that does not wait is refused
//! while any draw waits, the head alone draws, and only the head waits past its own bound, up to
//! [`TURN_WAIT`] or until its caller gives it up. A waiter behind the head is shed at its own bound,
//! so one that holds permits gives them back and the head is never waiting on a draw queued behind
//! it. A budget made by [`Budget::new`] has no turns and draws as it always did.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::{event, Level};

use super::objects::inflight::{Throttle, WARN_EVERY};
use super::turns::Turns;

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
    /// Its waiting draws in the order they came, for a budget that serves them in turn (F135)
    turns: Option<Turns>,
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

    /// A budget of so many bytes that serves its waiting draws in the order they came
    /// ([F135](../../../docs/src/features/scan-budget-floor.md))
    ///
    /// # Arguments
    ///
    /// * `name` - What it is, as its warnings name it
    /// * `limit` - The bytes it may hold
    #[must_use]
    pub fn in_turn(name: &'static str, limit: u64) -> Arc<Self> {
        Arc::new(Self::build(name, limit, Some(Turns::default())))
    }

    /// A budget of so many bytes, with turns or without
    ///
    /// # Arguments
    ///
    /// * `name` - What it is, as its warnings name it
    /// * `limit` - The bytes it may hold
    /// * `turns` - Its queue of waiting draws, if it serves them in turn
    fn build(name: &'static str, limit: u64, turns: Option<Turns>) -> Self {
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

    /// Whether a draw is waiting its turn, which a draw that does not wait never overtakes
    fn someone_waits(&self) -> bool {
        // one atomic load, and nothing at all for a budget without turns
        self.turns.as_ref().is_some_and(|turns| !turns.is_empty())
    }

    /// Draw bytes if they fit now, and on a budget in turn only while no draw waits for room
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    #[must_use]
    pub fn try_draw(self: &Arc<Self>, bytes: u64) -> Option<Permit> {
        // a draw waiting its turn is never overtaken by one that does not wait (F135)
        if self.someone_waits() {
            return None;
        }
        self.take(bytes)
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
    /// * `bytes` - The bytes
    /// * `wait` - How long to wait for room, past which a budget in turn waits only at its head
    ///
    /// # Errors
    ///
    /// [`Shed`] once the wait runs out, or at once for a draw past the whole budget.
    pub async fn draw(self: &Arc<Self>, bytes: u64, wait: Duration) -> Result<Permit, Shed> {
        self.draw_until(bytes, wait, || false).await
    }

    /// Draw bytes, waiting for room until a bound or until the caller gives the draw up, then shed
    /// by name
    ///
    /// A budget without turns waits up to `wait`, as every draw did. A budget in turn queues a draw
    /// that finds no room at once, or finds a draw waiting before it: the head alone draws, and
    /// waits until it fits, `given_up` says its caller no longer wants it, or [`TURN_WAIT`] has
    /// passed since it began to wait; a draw behind the head is shed once `wait` has passed
    /// ([F135](../../../docs/src/features/scan-budget-floor.md)).
    ///
    /// # Arguments
    ///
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
        // nobody waiting and room free: drawn at once, as a budget without turns draws
        if turns.is_empty() {
            if let Some(permit) = self.take(bytes) {
                return Ok(permit);
            }
        }
        // otherwise it waits its turn, its place left on every way out
        let started = Instant::now();
        let turn = turns.enter();
        loop {
            let mine = turn.is_mine();
            // the head alone draws, so no draw behind it takes the room it waits for
            if mine {
                if let Some(permit) = self.take(bytes) {
                    self.waited.fetch_add(1, Ordering::Relaxed);
                    return Ok(permit);
                }
            }
            // the head waits up to its own bound, and a draw behind it up to the draw's
            let bound = if mine { TURN_WAIT.max(wait) } else { wait };
            if started.elapsed() >= bound || given_up() {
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
        self.turns.as_ref().map_or(0, Turns::waiting)
    }
}

#[cfg(test)]
mod tests {
    use super::{Budget, DRAW_WAIT, TURN_WAIT};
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
        let mut permit = budget.try_draw(8 << 20).expect("fits");
        assert!(budget.try_draw(4 << 20).is_none());
        // shrunk to two, six go back, and a draw that found no room finds it
        permit.shrink_to(2 << 20);
        assert_eq!(permit.bytes(), 2 << 20);
        assert_eq!(budget.used(), 2 << 20);
        let other = budget.try_draw(8 << 20).expect("the room given back");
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
        let mut permit = budget.try_draw(6 << 20).expect("fits");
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
        let first = budget.try_draw(6 << 20).expect("fits");
        assert!(budget.try_draw(6 << 20).is_none());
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
                let never = budget.draw(2 << 20, DRAW_WAIT).await.expect_err("drew past the budget");
                assert!(never.never_fits());
                assert!(started.elapsed() < DRAW_WAIT);
                // held full: shed after the wait, fitting once room is made
                let held = budget.try_draw(1 << 20).expect("fits");
                let started = Instant::now();
                let later = budget.draw(1, DRAW_WAIT).await.expect_err("drew past what was free");
                assert!(!later.never_fits());
                assert!(started.elapsed() >= DRAW_WAIT);
                drop(held);
                assert!(budget.draw(1, DRAW_WAIT).await.is_ok());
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
                let held = budget.try_draw(6 << 20).expect("fits");
                let head = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move { budget.draw(6 << 20, DRAW_WAIT).await })
                };
                // past a draw's bound the head still waits, at the head of the queue
                glommio::timer::sleep(DRAW_WAIT + Duration::from_millis(100)).await;
                assert_eq!(budget.waiting(), 1, "the head was shed at a draw's bound");
                // four mebibytes are free, and a draw that does not wait is refused them
                assert!(budget.try_draw(1 << 20).is_none(), "a draw that does not wait overtook the head");
                // a draw behind the head waits its own bound and is shed, never served first
                let started = Instant::now();
                let behind = budget.draw(1 << 20, DRAW_WAIT).await.expect_err("a draw behind the head was served first");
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
                    glommio::spawn_local(async move { budget.draw_until(6 << 20, DRAW_WAIT, || given_up.get()).await })
                };
                glommio::timer::sleep(Duration::from_millis(50)).await;
                let started = Instant::now();
                given_up.set(true);
                assert!(abandoned.await.is_err(), "a given up head was served");
                assert!(started.elapsed() < DRAW_WAIT, "a given up head waited {:?}", started.elapsed());
                assert_eq!(budget.waiting(), 0, "a given up head kept its place");
                // nobody waiting, a draw that fits is drawn at once
                drop(served);
                assert!(budget.try_draw(10 << 20).is_some());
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
                let held = budget.try_draw(6 << 20).expect("fits");
                let waiting = {
                    let budget = budget.clone();
                    glommio::spawn_local(async move { budget.draw(6 << 20, DRAW_WAIT).await })
                };
                glommio::timer::sleep(Duration::from_millis(50)).await;
                // the small draw takes the free room beside the waiting one
                assert!(budget.try_draw(1 << 20).is_some(), "a budget without turns refused a draw that fits");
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
}
