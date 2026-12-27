//! A scan's share a principal ([F148](../../../docs/src/features/scan-shares.md))
//!
//! A shard reads a few pages of its clients' scans at once, its scan class, queues ~~a few more~~ as many more as
//! its queue drains in a client's least shed wait, never under four a place nor over 32
//! ([O220](../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)),
//! and sheds the rest; a node's scan budget holds every page's buffers, and every answer's until it is written. Without a
//! count a principal, one tenant's scans can take every place in every shard's class, and one
//! tenant's connections that read nothing can hold the budget every other tenant's pages need. This
//! is where both are shared out:
//!
//! - **a shard's scan class, fairly when principals contend** ([`FairShare`]): a page that finds the
//!   class full waits in the shard's queue, and a freed place goes to the queued page whose principal
//!   holds the fewest places, the one waiting longest first, so contending tenants take turns and a lone
//!   tenant is never held for its share
//!   ([O198](../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard));
//!   ~~a principal takes a free place unless another principal was shed there lately and holds no more
//!   places than it, in which case it gives the place way~~, F148's rule before O198, which held the
//!   place free until the shed principal asked again;
//! - **and fairly among one principal's scans** ([item 446](../../../docs/src/appendix/resolved/scans-served-in-turn.md)):
//!   by the same rule a level down, among a principal's queued pages the one whose scan, known by the
//!   identity every page of it carries, holds the fewest places takes the freed place, so a scan whose
//!   page just ended and asks again at once waits behind the scans queued beside it. ~~A scan gave a free
//!   place way to another of its principal's shed there lately that asked again since
//!   ([item 463](../../../docs/src/appendix/resolved/scan-turn-after-asking-again.md))~~, which left the
//!   place idle for up to a client's shed wait at every handoff, until O198;
//! - **the queue's door, fairly when it is full** ([`FairShare::door`]): a page finding the queue full
//!   displaces the queued page ranked last where it ranks ahead of it, by its principal's places held
//!   and queued, then its scan's, then how long it waited; a lone principal may fill the queue, and a
//!   scan shed for a full queue is ranked by when it was first shed when it asks again;
//! - **a node's scan budget, held unwritten at most half by one principal** ([`PrincipalHolds`],
//!   [`HeldBytes`]): what a principal's answered pages hold while their answers wait to be written is
//!   counted, and its next page is shed while that is half the budget or more.
//!
//! **Each latency level shares its own places** ([F178](../../../docs/src/features/latency-levels-places-and-budget.md)):
//! a shard keeps `scans.pages_in_flight` places for each of Critical, Standard and Bulk, each with a queue, a door and a
//! [`FairShare`] of its own, so everything above but the budget's half holds within a level, and a page never waits
//! for a place, nor is shed at a door, behind a lower level's pages. A principal's places at one level count nothing at
//! another. A principal's unwritten answers are still one allowance across its levels (item 542).
//!
//! A node that authenticates nobody has one principal, [`ScanPrincipal::Anonymous`], since nothing
//! tells its connections' tenants apart. ~~It is the one holder of the budget's half too~~ What its
//! pages hold and wait for is counted by connection ([`ScanPrincipal::holder`]), so one slow reader
//! holds its own share and no other client's ([Resolved #401](../../../docs/src/appendix/resolved/anonymous-scan-share.md));
//! its pages still share the class as one principal, which contends with nobody.
//!
//! # Invariants
//!
//! **A principal's place in a shard's class is taken where the page's place is, and given back where
//! the page's is**, on every way out, so the count never drifts from the class's; both at the page's latency level,
//! in that level's share (F178).
//!
//! **A place is never held free while a page waits for one**: a shard takes a place only for a page
//! that finds the class with room and nothing queued, or for the page [`FairShare::next`] ranks first
//! among those queued (O198). ~~A principal yields only to one that waits, and a scan only to a scan of
//! its own principal that waits and asked again since it was first shed (item 463).~~
//!
//! **A scan shed for a full queue waits at most [`FAIR_SHARE_WAIT`]**, longer than a client waits
//! before asking a shed page again, so a scan that stops asking is forgotten and ranks no page.
//!
//! **A scan's place is counted under the identity its pages carry**, the same on every page of it
//! (`ScanPage::scan`), and taken and given back with its principal's.
//!
//! **What an answer holds is counted against its principal until the answer is written or dropped**,
//! by a guard ([`HeldBytes`]) the answer's body holds beside its draws, never by a pair of calls.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use uuid::Uuid;

/// Who a scan's page is for, which its share of a node's scans is counted by
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ScanPrincipal {
    /// A connection on a node that authenticates nobody: every one of them is the same principal
    Anonymous,
    /// A connection that authenticated, by the name of its principal
    Named(Arc<str>),
    /// A page the node asked of itself, in process, which no connection carries
    Internal,
    /// One connection of a node that authenticates nobody, as what its pages hold of the budget and of
    /// a shard's waiting places is counted ([Resolved #401](../../../docs/src/appendix/resolved/anonymous-scan-share.md))
    Connection(Uuid),
}

impl ScanPrincipal {
    /// The principal a connection authenticated as, or the anonymous one
    ///
    /// # Arguments
    ///
    /// * `name` - The principal's name, if the connection authenticated
    #[must_use]
    pub fn of(name: Option<&str>) -> Self {
        name.map_or(ScanPrincipal::Anonymous, |name| ScanPrincipal::Named(Arc::from(name)))
    }

    /// Who what a connection's pages hold of the scan budget, and of a shard's waiting places, is
    /// counted against: its principal, or on a node that authenticates nobody the connection itself,
    /// since every connection there is one principal and one slow reader would hold every other
    /// client's share ([Resolved #401](../../../docs/src/appendix/resolved/anonymous-scan-share.md))
    ///
    /// # Arguments
    ///
    /// * `connection` - The connection the page came on
    #[must_use]
    pub fn holder(&self, connection: Uuid) -> Self {
        match self {
            ScanPrincipal::Anonymous => ScanPrincipal::Connection(connection),
            other => other.clone(),
        }
    }
}

impl std::fmt::Display for ScanPrincipal {
    /// The principal as a refusal names it
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ScanPrincipal::Anonymous => f.write_str("an unauthenticated client"),
            ScanPrincipal::Named(name) => write!(f, "principal {name}"),
            ScanPrincipal::Internal => f.write_str("this node"),
            ScanPrincipal::Connection(_) => f.write_str("this unauthenticated connection"),
        }
    }
}

/// How long a scan shed by a shard's scan class, its queue full, is counted as waiting there: past the
/// longest a client waits before it asks a shed page again, a quarter second, and a round trip beside it
pub const FAIR_SHARE_WAIT: Duration = Duration::from_millis(500);

/// A scan shed by a shard's scan class lately, its queue full
#[derive(Debug, Clone, Copy)]
struct Waiting {
    /// When it was first shed, since it last took a place, which its page is ranked by at the queue's
    /// door when it asks again
    since: Instant,
    /// When it was last shed, which decides whether it still waits
    last: Instant,
}

/// A scan as a shard's scan class counts it: its principal and the identity every page of it carries
/// ([item 446](../../../docs/src/appendix/resolved/scans-served-in-turn.md))
type ScanKey = (ScanPrincipal, Uuid);

/// A page waiting in a shard's queue for a place in its scan class, as the share ranks it
/// ([O198](../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
#[derive(Debug, Clone, Copy)]
pub struct Waiter<'a> {
    /// Who the page is for
    pub principal: &'a ScanPrincipal,
    /// The scan it is of
    pub scan: Uuid,
    /// When it began waiting: as it was queued, or as its scan was first shed for a full queue
    pub since: Instant,
}

/// One shard's scan class shared out among the principals asking it for pages, and among each
/// principal's scans
#[derive(Debug, Default)]
pub struct FairShare {
    /// The places each principal holds in the class
    holding: HashMap<ScanPrincipal, usize>,
    /// The places each scan holds in the class (item 446)
    scans: HashMap<ScanKey, usize>,
    /// The scans the class shed lately, its queue full, which their pages are ranked by at its door
    /// when they ask again (O198)
    scans_waiting: HashMap<ScanKey, Waiting>,
}

impl FairShare {
    /// The places a principal holds in the class
    ///
    /// # Arguments
    ///
    /// * `who` - The principal
    #[must_use]
    pub fn holds(&self, who: &ScanPrincipal) -> usize {
        self.holding.get(who).copied().unwrap_or(0)
    }

    /// The places one scan of a principal holds in the class
    ///
    /// # Arguments
    ///
    /// * `who` - The scan's principal
    /// * `scan` - The scan's identity
    #[must_use]
    pub fn scan_holds(&self, who: &ScanPrincipal, scan: Uuid) -> usize {
        self.scans.get(&(who.clone(), scan)).copied().unwrap_or(0)
    }

    /// Take a free place of the class for a scan, which it and its principal then hold, and which it
    /// waits for no more
    ///
    /// A shard takes a place for a page only where nothing waits in its queue, or for the page its queue
    /// ranks first ([`FairShare::next`]), so a place is never held free for a page that is not there
    /// ([O198](../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)).
    ///
    /// # Arguments
    ///
    /// * `who` - The scan's principal
    /// * `scan` - The scan's identity, the same on every page of it
    pub fn take(&mut self, who: &ScanPrincipal, scan: Uuid) {
        // held by the principal and the scan, and the scan waiting no more
        *self.holding.entry(who.clone()).or_insert(0) += 1;
        let key = (who.clone(), scan);
        self.scans_waiting.remove(&key);
        *self.scans.entry(key).or_insert(0) += 1;
    }

    /// The page of a shard's queue that takes the next free place: the one whose principal holds the
    /// fewest places, then among that principal's the one whose scan holds the fewest, ties to the one
    /// waiting longest; F148's share among principals and item 446's turn among a principal's scans,
    /// judged among the pages that wait rather than between asks
    /// ([O198](../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
    ///
    /// Returns its position in the queue, and whether a page queued before it waits still, which it
    /// passed by the share's rule; none for an empty queue.
    ///
    /// # Arguments
    ///
    /// * `waiters` - The pages waiting, in the order they were queued
    #[must_use]
    pub fn next<'a, I>(&self, waiters: I) -> Option<(usize, bool)>
    where
        I: Iterator<Item = Waiter<'a>> + Clone,
    {
        // each principal ranked by the places it holds, then by its page waiting longest
        let principal_since = |who: &ScanPrincipal| {
            waiters
                .clone()
                .filter(|waiter| waiter.principal == who)
                .map(|waiter| waiter.since)
                .min()
        };
        let (at, _) = waiters
            .clone()
            .enumerate()
            .min_by_key(|(at, waiter)| {
                (
                    self.holds(waiter.principal),
                    principal_since(waiter.principal),
                    self.scan_holds(waiter.principal, waiter.scan),
                    waiter.since,
                    *at,
                )
            })?;
        Some((at, at > 0))
    }

    /// Which page a page finding a shard's queue full displaces, if any: the queued page ranked last,
    /// where the arriving page ranks ahead of it
    /// ([O198](../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
    ///
    /// A page is ranked by its principal's places held and queued, then by its scan's, then by how long
    /// it has waited, the arriving page counted as though queued. Between principals, it displaces the
    /// last page of the principal holding and queuing the most, where its own principal holds and
    /// queues fewer. Within its principal, it displaces the principal's last page where its scan holds
    /// and queues fewer, or as many and waited longer. So a lone principal may fill the queue, another
    /// principal's pages take their share of it back, and a scan shed for a full queue takes its place
    /// in it ahead of scans queued since it first asked; one asking for the first time is shed instead.
    ///
    /// # Arguments
    ///
    /// * `waiters` - The pages waiting, in the order they were queued
    /// * `arriving` - The page that found the queue full
    #[must_use]
    pub fn door<'a, I>(&self, waiters: I, arriving: Waiter<'_>) -> Option<usize>
    where
        I: Iterator<Item = Waiter<'a>> + Clone,
    {
        // a principal's and a scan's places held and pages queued, the arriving page among them as
        // though it were queued
        let principal_load = |who: &ScanPrincipal| {
            self.holds(who) + waiters.clone().filter(|waiter| waiter.principal == who).count()
        };
        let scan_load = |who: &ScanPrincipal, scan: Uuid| {
            self.scan_holds(who, scan)
                + waiters
                    .clone()
                    .filter(|waiter| waiter.principal == who && waiter.scan == scan)
                    .count()
        };
        let rank = |waiter: &Waiter<'_>| {
            (
                principal_load(waiter.principal),
                scan_load(waiter.principal, waiter.scan),
                waiter.since,
            )
        };
        let mine = (
            principal_load(arriving.principal) + 1,
            scan_load(arriving.principal, arriving.scan) + 1,
            arriving.since,
        );
        // the last page of the principal holding and queuing the most, if that is another principal
        // and the arriving one's holds and queues fewer
        let last = waiters
            .clone()
            .enumerate()
            .max_by_key(|(at, waiter)| (rank(waiter), *at));
        if let Some((at, waiter)) = last {
            if waiter.principal != arriving.principal && mine.0 < rank(&waiter).0 {
                return Some(at);
            }
        }
        // else the principal's own last page, where the arriving page's scan holds and queues fewer, or
        // as many and waited longer
        let own = waiters
            .clone()
            .enumerate()
            .filter(|(_, waiter)| waiter.principal == arriving.principal)
            .max_by_key(|(at, waiter)| (rank(waiter).1, rank(waiter).2, *at))?;
        let (at, waiter) = own;
        let theirs = rank(&waiter);
        ((mine.1, mine.2) < (theirs.1, theirs.2)).then_some(at)
    }

    /// Count a scan as waiting: the class shed its page with its queue full, or displaced it from the
    /// queue, so its page is ranked at the door by when it first waited when it asks again
    ///
    /// # Arguments
    ///
    /// * `who` - The scan's principal
    /// * `scan` - The scan's identity
    /// * `since` - When its page began waiting
    /// * `now` - The time now
    pub fn shed(&mut self, who: &ScanPrincipal, scan: Uuid, since: Instant, now: Instant) {
        // it waits from its first shed, or from when its page was queued if earlier, and its last moves on
        let waiting = self
            .scans_waiting
            .entry((who.clone(), scan))
            .or_insert(Waiting { since, last: now });
        waiting.since = waiting.since.min(since);
        waiting.last = now;
    }

    /// When a scan began waiting, if it was shed lately, its queue full; a scan shed longer ago than a
    /// retry takes waits no more
    ///
    /// # Arguments
    ///
    /// * `who` - The scan's principal
    /// * `scan` - The scan's identity
    /// * `now` - The time now
    pub fn waited_since(&mut self, who: &ScanPrincipal, scan: Uuid, now: Instant) -> Option<Instant> {
        // those that stopped asking forgotten, so the map holds only scans still asking
        self.scans_waiting
            .retain(|_, waiting| now.saturating_duration_since(waiting.last) < FAIR_SHARE_WAIT);
        self.scans_waiting.get(&(who.clone(), scan)).map(|waiting| waiting.since)
    }

    /// Give a scan's place back, and its principal's, as its page ends
    ///
    /// # Arguments
    ///
    /// * `who` - The scan's principal
    /// * `scan` - The scan's identity
    pub fn release(&mut self, who: &ScanPrincipal, scan: Uuid) {
        // a principal or a scan holding nothing is forgotten, so the maps hold only those holding places
        if let Some(holds) = self.holding.get_mut(who) {
            *holds = holds.saturating_sub(1);
            if *holds == 0 {
                self.holding.remove(who);
            }
        }
        let key = (who.clone(), scan);
        if let Some(holds) = self.scans.get_mut(&key) {
            *holds = holds.saturating_sub(1);
            if *holds == 0 {
                self.scans.remove(&key);
            }
        }
    }

    /// How many scans the class shed lately, and how many scans hold places, which a test reads
    #[must_use]
    pub fn scans(&self) -> (usize, usize) {
        (self.scans_waiting.len(), self.scans.len())
    }
}

/// The fewest counts the map of principals' holds keeps before it forgets those nothing holds
const SWEEP_FLOOR: usize = 64;

/// The most of a node's scan budget one principal's answered and unwritten pages may hold, as a part
/// of the budget: a half, so the pages of every other principal always have the rest
pub const PRINCIPAL_HELD_SHARE: u64 = 2;

/// What every principal's answered and unwritten scan pages hold of a node's scan budget
///
/// One count a principal, shared by every shard, each held by the connections of that principal and
/// the answers their pages wait to write; a principal nothing holds is gone from it the next time a
/// count is made, so it holds only principals with connections or answers.
#[derive(Debug, Default)]
pub struct PrincipalHolds {
    /// Each principal's count, held weakly
    by: Mutex<HashMap<ScanPrincipal, Weak<AtomicU64>>>,
    /// How many counts the map held after it last forgot those nothing holds, which the next sweep
    /// waits for it to double past, so a new connection's count costs every shard no walk of them all
    /// ([Resolved #420](../../../docs/src/appendix/resolved/holders-swept-in-batches.md))
    swept: std::sync::atomic::AtomicUsize,
}

impl PrincipalHolds {
    /// A principal's count of what its unwritten answers hold, made if it has none
    ///
    /// A connection takes its principal's count once and keeps it, so a page takes no lock.
    ///
    /// # Arguments
    ///
    /// * `who` - The principal
    #[must_use]
    pub fn of(&self, who: &ScanPrincipal) -> Arc<AtomicU64> {
        let mut by = self.by.lock().unwrap_or_else(PoisonError::into_inner);
        // a count still held is the principal's
        if let Some(count) = by.get(who).and_then(Weak::upgrade) {
            return count;
        }
        // otherwise a new one, and every count nothing holds forgotten once the map has doubled since
        // that was last done, a walk of them all amortized over the counts made between
        if by.len() >= (2 * self.swept.load(Ordering::Relaxed)).max(SWEEP_FLOOR) {
            by.retain(|_, count| count.strong_count() > 0);
            self.swept.store(by.len(), Ordering::Relaxed);
        }
        let count = Arc::new(AtomicU64::new(0));
        by.insert(who.clone(), Arc::downgrade(&count));
        count
    }

    /// How many counts the map holds, those nothing holds included, which a test reads
    #[must_use]
    pub fn entries(&self) -> usize {
        self.by.lock().unwrap_or_else(PoisonError::into_inner).len()
    }

    /// How many principals have a count, which a test reads
    #[must_use]
    pub fn principals(&self) -> usize {
        self.by
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|count| count.strong_count() > 0)
            .count()
    }
}

/// What one page's answer holds of a node's scan budget, counted against its principal until the
/// answer is written or dropped
#[derive(Debug)]
pub struct HeldBytes {
    /// The principal's count
    by: Arc<AtomicU64>,
    /// The bytes counted
    bytes: u64,
}

impl HeldBytes {
    /// Count an answer's bytes against its principal
    ///
    /// # Arguments
    ///
    /// * `by` - The principal's count
    /// * `bytes` - What the answer holds of the scan budget
    #[must_use]
    pub fn new(by: Arc<AtomicU64>, bytes: u64) -> Self {
        by.fetch_add(bytes, Ordering::AcqRel);
        HeldBytes { by, bytes }
    }

    /// Count a page's draw against its principal as it is admitted, if its principal holds less than
    /// its share with it, or nothing yet: what its pages being read will hold is counted before they
    /// draw, so pages admitted together hold no more than the share between them
    /// ([item 396](../../../docs/src/appendix/resolved/principal-share-reserved-at-admission.md))
    ///
    /// # Arguments
    ///
    /// * `by` - The principal's count
    /// * `bytes` - What the page will draw
    /// * `most` - The principal's share
    #[must_use]
    pub fn reserve(by: Arc<AtomicU64>, bytes: u64, most: u64) -> Option<Self> {
        // a compare and swap, so two shards admitting the principal's pages at once never pass it
        let mut held = by.load(Ordering::Acquire);
        loop {
            if held != 0 && held.saturating_add(bytes) > most {
                return None;
            }
            match by.compare_exchange_weak(held, held.saturating_add(bytes), Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Some(HeldBytes { by, bytes }),
                Err(now) => held = now,
            }
        }
    }
}

impl Drop for HeldBytes {
    /// The answer is written or dropped: its bytes are its principal's no more
    fn drop(&mut self) {
        self.by.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::{FairShare, HeldBytes, PrincipalHolds, ScanPrincipal, Waiter, FAIR_SHARE_WAIT};
    use std::collections::VecDeque;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};
    use uuid::Uuid;

    /// A principal by name
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    fn named(name: &str) -> ScanPrincipal {
        ScanPrincipal::of(Some(name))
    }

    /// One scan of each principal, as F148's rows have it: every page of a principal is one scan
    const ONE: Uuid = Uuid::from_u128(1);

    /// A page in a model's queue: whose it is, and when it began waiting
    #[derive(Debug, Clone, Copy)]
    struct Queued {
        /// The asker's position among the model's askers
        asker: usize,
        /// When it began waiting
        since: Instant,
        /// The handoff it was queued at
        at: usize,
    }

    /// A model's queue as the share reads it
    ///
    /// # Arguments
    ///
    /// * `askers` - Every asker's principal and scan
    /// * `queue` - The pages waiting, in the order they were queued
    fn waiters<'a>(
        askers: &'a [(ScanPrincipal, Uuid)],
        queue: &'a [Queued],
    ) -> impl Iterator<Item = Waiter<'a>> + Clone + 'a {
        queue.iter().map(|queued| Waiter {
            principal: &askers[queued.asker].0,
            scan: askers[queued.asker].1,
            since: queued.since,
        })
    }

    /// What a model's class of places and queue came to: how many places each asker took, the most
    /// handoffs a page waited in the queue before it took one, and how many pages were placed ahead of a
    /// page queued before them
    #[derive(Debug)]
    struct Turns {
        /// The places each asker took
        taken: Vec<usize>,
        /// The most handoffs a queued page waited before it was placed
        longest: usize,
        /// The pages placed ahead of a page queued before them
        ahead: usize,
    }

    /// Asks of a class of `places` with a queue of `bound` by several, one a principal or one a scan,
    /// as a shard serves them since O198: the place held longest ends, the freed place goes at once to
    /// the page the share ranks first, then the scan that freed it asks again, as a scan whose page just
    /// ended does, and every one neither holding nor queued asks again too, as a shed scan does after its
    /// wait; a page finding the class free and nothing queued takes its place, one finding the queue
    /// with room waits in it, and one finding it full is judged at its door. A thousand handoffs.
    ///
    /// # Arguments
    ///
    /// * `askers` - Who asks: each one's principal and scan
    /// * `places` - The class's places
    /// * `bound` - The queue's bound
    fn queued_turns(askers: &[(ScanPrincipal, Uuid)], places: usize, bound: usize) -> Turns {
        let mut share = FairShare::default();
        let mut now = Instant::now();
        let mut taken = vec![0usize; askers.len()];
        // the holders, the one holding longest first, and the queue in the order it was filled
        let mut held: VecDeque<usize> = VecDeque::new();
        let mut queue: Vec<Queued> = Vec::new();
        let (mut longest, mut ahead) = (0usize, 0usize);
        // one asker's ask: a place, the queue, or the door
        let ask = |asker: usize,
                   handoff: usize,
                   now: Instant,
                   share: &mut FairShare,
                   held: &mut VecDeque<usize>,
                   queue: &mut Vec<Queued>,
                   taken: &mut Vec<usize>| {
            let (who, scan) = &askers[asker];
            if held.len() < places && queue.is_empty() {
                share.take(who, *scan);
                held.push_back(asker);
                taken[asker] += 1;
                return;
            }
            let since = share.waited_since(who, *scan, now).unwrap_or(now);
            if queue.len() < bound {
                queue.push(Queued { asker, since, at: handoff });
                return;
            }
            let arriving = Waiter { principal: who, scan: *scan, since };
            match share.door(waiters(askers, queue), arriving) {
                Some(at) => {
                    let out = queue.remove(at);
                    let (who, scan) = &askers[out.asker];
                    share.shed(who, *scan, out.since, now);
                    queue.push(Queued { asker, since, at: handoff });
                }
                None => share.shed(who, *scan, since, now),
            }
        };
        // every one asks once, in order
        for asker in 0..askers.len() {
            ask(asker, 0, now, &mut share, &mut held, &mut queue, &mut taken);
        }
        for handoff in 1..=1_000 {
            now += Duration::from_millis(1);
            // the place held longest ends, and goes to the page the share ranks first
            let freeing = held.pop_front().expect("the class is full");
            let (who, scan) = &askers[freeing];
            share.release(who, *scan);
            if let Some((at, passed)) = share.next(waiters(askers, &queue)) {
                let placed = queue.remove(at);
                let (who, scan) = &askers[placed.asker];
                share.take(who, *scan);
                held.push_back(placed.asker);
                taken[placed.asker] += 1;
                longest = longest.max(handoff - placed.at);
                ahead += usize::from(passed);
            }
            // never a place free while a page waits for one
            assert!(queue.is_empty() || held.len() == places, "a place was free while a page waited");
            // the scan that freed it asks again at once, then every one neither holding nor queued
            ask(freeing, handoff, now, &mut share, &mut held, &mut queue, &mut taken);
            for asker in 0..askers.len() {
                if !held.contains(&asker) && !queue.iter().any(|queued| queued.asker == asker) {
                    ask(asker, handoff, now, &mut share, &mut held, &mut queue, &mut taken);
                }
            }
            assert_eq!(held.len(), places, "a freed place was taken by nobody");
        }
        Turns { taken, longest, ahead }
    }

    /// A lone principal takes every place it asks for, and its pages past them wait in the queue and take
    /// each place freed in the order they came
    #[test]
    fn a_lone_principal_takes_every_place() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let alone = named("alone");
        share.take(&alone, ONE);
        share.take(&alone, ONE);
        assert_eq!(share.holds(&alone), 2);
        // its pages of other scans queued behind the class, the one queued first placed first
        let askers: Vec<_> = (0..3u128).map(|scan| (alone.clone(), Uuid::from_u128(10 + scan))).collect();
        let queue: Vec<_> = (0..3)
            .map(|asker| Queued { asker, since: now + Duration::from_millis(asker as u64), at: 0 })
            .collect();
        share.release(&alone, ONE);
        assert_eq!(share.next(waiters(&askers, &queue)), Some((0, false)));
    }

    /// A freed place goes to the queued page of the principal holding the fewest places, ahead of pages
    /// queued before it; F148's share, judged among the pages that wait
    #[test]
    fn a_freed_place_goes_to_the_principal_holding_fewest() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let (a, b) = (named("a"), named("b"));
        // a fills a class of two, a page of a's is queued, and then one of b's
        share.take(&a, ONE);
        share.take(&a, ONE);
        let askers = vec![(a.clone(), Uuid::from_u128(2)), (b.clone(), ONE)];
        let queue = vec![
            Queued { asker: 0, since: now, at: 0 },
            Queued { asker: 1, since: now + Duration::from_millis(1), at: 0 },
        ];
        // a's page ends: b, holding none, takes the place, passing a's page queued before it
        share.release(&a, ONE);
        assert_eq!(share.next(waiters(&askers, &queue)), Some((1, true)));
    }

    /// Three principals on a class of two each take a place in turn, a freed place never going back to
    /// the principal that freed it while another waits
    #[test]
    fn three_principals_on_a_class_of_two_take_turns() {
        let turns = queued_turns(&[(named("a"), ONE), (named("b"), ONE), (named("c"), ONE)], 2, 8);
        assert!(turns.taken.iter().all(|taken| *taken >= 300), "a principal starved: {turns:?}");
    }

    /// Sixteen scans of one principal on a class of two with a queue of eight each take places in turn,
    /// no place is free while a page waits, and a page queued takes a place within the queue's length of
    /// handoffs; and an unauthenticated client's scans alike
    /// ([item 446](../../../docs/src/appendix/resolved/scans-served-in-turn.md),
    /// [O198](../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
    #[test]
    fn one_principals_scans_on_a_class_of_two_take_turns() {
        for tenant in [named("tenant"), ScanPrincipal::Anonymous] {
            let askers: Vec<_> = (0..16u128).map(|scan| (tenant.clone(), Uuid::from_u128(scan + 1))).collect();
            let turns = queued_turns(&askers, 2, 8);
            // a thousand handoffs over sixteen scans: about sixty each
            assert!(turns.taken.iter().all(|taken| *taken >= 30), "a scan starved: {turns:?}");
            assert!(turns.longest <= 8, "a queued page waited past the queue's length: {turns:?}");
        }
    }

    /// Two principals, one asking eight scans at once and the other one, split a class of two: the one
    /// asking one takes a place whenever its page ends and asks again, ahead of the other's queued pages
    #[test]
    fn two_principals_split_a_class_of_two() {
        let mut askers: Vec<_> = (0..8u128).map(|scan| (named("wide"), Uuid::from_u128(scan + 1))).collect();
        askers.push((named("narrow"), ONE));
        let turns = queued_turns(&askers, 2, 8);
        // the narrow principal takes a place every third handoff, since its page asks again only after its
        // freed place went to a queued page, and each scan of the wide one about one in twelve
        assert!(turns.taken[8] >= 300, "the narrow principal was held to less than its share: {turns:?}");
        assert!(turns.ahead > 0, "no page was placed ahead of one queued before it: {turns:?}");
    }

    /// A page finding a lone principal's queue full is shed at the door when its scan asks for the first
    /// time, and displaces the page queued last when its scan was shed for a full queue before that page
    /// was queued
    #[test]
    fn a_scan_shed_for_a_full_queue_is_ranked_by_its_first_shed() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let tenant = named("tenant");
        // a full queue of eight scans, queued a millisecond apart
        let askers: Vec<_> = (0..8u128).map(|scan| (tenant.clone(), Uuid::from_u128(scan + 1))).collect();
        let queue: Vec<_> = (0..8)
            .map(|asker| Queued { asker, since: now + Duration::from_millis(asker as u64 + 1), at: 0 })
            .collect();
        // a scan asking for the first time is shed
        let fresh = Waiter { principal: &tenant, scan: Uuid::from_u128(100), since: now + Duration::from_millis(9) };
        assert_eq!(share.door(waiters(&askers, &queue), fresh), None);
        // one shed before the queue filled, asking again within a retry's wait, displaces the page queued last
        let early = Uuid::from_u128(200);
        share.shed(&tenant, early, now, now);
        let since = share.waited_since(&tenant, early, now + Duration::from_millis(10)).expect("it waits");
        assert_eq!(since, now);
        let again = Waiter { principal: &tenant, scan: early, since };
        assert_eq!(share.door(waiters(&askers, &queue), again), Some(7));
        // and a scan that stops asking is forgotten past a retry's wait
        let later = now + FAIR_SHARE_WAIT + Duration::from_millis(1);
        assert_eq!(share.waited_since(&tenant, early, later), None);
        assert_eq!(share.scans(), (0, 0));
    }

    /// A page finding the queue full displaces another principal's last page where its own principal
    /// holds and queues fewer, and a scan holding a place already gives its queued page up to a scan of
    /// its principal holding none
    #[test]
    fn the_door_takes_back_a_principals_share_and_a_scans_turn() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let (wide, narrow) = (named("wide"), named("narrow"));
        // wide holds both places and fills the queue
        share.take(&wide, Uuid::from_u128(1));
        share.take(&wide, Uuid::from_u128(2));
        let askers: Vec<_> = (0..8u128).map(|scan| (wide.clone(), Uuid::from_u128(scan + 1))).collect();
        let queue: Vec<_> = (0..8)
            .map(|asker| Queued { asker, since: now + Duration::from_millis(asker as u64), at: 0 })
            .collect();
        // narrow, holding and queuing nothing, displaces the page wide's are ranked last by, though it
        // asks last: the page of scan 2, which holds a place already and was queued after scan 1's
        let arriving = Waiter { principal: &narrow, scan: ONE, since: now + Duration::from_millis(20) };
        assert_eq!(share.door(waiters(&askers, &queue), arriving), Some(1));
        // and among wide's own pages, those of the scans holding a place go first: a fresh scan of wide's,
        // holding none, displaces the queued page of scan 2, which holds one
        let fresh = Waiter { principal: &wide, scan: Uuid::from_u128(50), since: now + Duration::from_millis(20) };
        assert_eq!(share.door(waiters(&askers, &queue), fresh), Some(1));
    }

    /// A principal's count is one for all its connections while any holds it, and forgotten once
    /// nothing does; an answer's bytes count against it until the answer goes
    #[test]
    fn a_principals_held_bytes_are_counted_until_its_answers_go() {
        let holds = PrincipalHolds::default();
        let first = holds.of(&named("a"));
        let second = holds.of(&named("a"));
        assert!(std::sync::Arc::ptr_eq(&first, &second));
        let answer = HeldBytes::new(first.clone(), 4 << 20);
        assert_eq!(second.load(Ordering::Acquire), 4 << 20);
        drop(answer);
        assert_eq!(second.load(Ordering::Acquire), 0);
        // another principal's is its own, and one nothing holds is counted no more
        let other = holds.of(&ScanPrincipal::Anonymous);
        assert!(!std::sync::Arc::ptr_eq(&first, &other));
        drop((first, second));
        let _again = holds.of(&ScanPrincipal::Internal);
        assert_eq!(holds.principals(), 2);
    }

    /// Connections that come and go, each a holder of its own on a node that authenticates nobody,
    /// leave the map of holds bounded, swept only once it doubles, and a live holder's count kept
    /// ([Resolved #420](../../../docs/src/appendix/resolved/holders-swept-in-batches.md))
    #[test]
    fn holders_that_come_and_go_are_swept_as_the_map_doubles() {
        let holds = PrincipalHolds::default();
        let kept = holds.of(&ScanPrincipal::Connection(uuid::Uuid::new_v4()));
        let mut most = 0;
        for _ in 0..1_000 {
            let gone = holds.of(&ScanPrincipal::Connection(uuid::Uuid::new_v4()));
            drop(gone);
            most = most.max(holds.entries());
        }
        // never past twice the floor the map is swept at
        assert!(most <= 2 * super::SWEEP_FLOOR, "the map held {most} counts");
        // and the live one is the one it hands out again
        assert_eq!(holds.principals(), 1);
        drop(kept);
    }
}
