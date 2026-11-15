//! A scan's share a principal ([F148](../../../docs/src/features/scan-shares.md))
//!
//! A shard reads a few pages of its clients' scans at once, its scan class, and sheds the rest; a
//! node's scan budget holds every page's buffers, and every answer's until it is written. Without a
//! count a principal, one tenant's scans can take every place in every shard's class, and one
//! tenant's connections that read nothing can hold the budget every other tenant's pages need. This
//! is where both are shared out:
//!
//! - **a shard's scan class, fairly when principals contend** ([`FairShare`]): a principal takes a
//!   free place unless another principal was shed there lately and holds no more places than it,
//!   in which case it gives the place way, the one waiting longest first. A lone tenant is never
//!   held, and contending tenants take turns;
//! - **a node's scan budget, held unwritten at most half by one principal** ([`PrincipalHolds`],
//!   [`HeldBytes`]): what a principal's answered pages hold while their answers wait to be written is
//!   counted, and its next page is shed while that is half the budget or more.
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
//! the page's is**, on every way out, so the count never drifts from the class's.
//!
//! **A principal yields only to one that waits**: shed at this shard within [`FAIR_SHARE_WAIT`],
//! longer than a client waits before asking a shed page again. A principal nobody contends with is
//! never shed for its share.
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

/// How long a principal shed by a shard's scan class is counted as waiting there: past the longest a
/// client waits before it asks a shed page again, a quarter second, and a round trip beside it
pub const FAIR_SHARE_WAIT: Duration = Duration::from_millis(500);

/// A principal shed by a shard's scan class lately
#[derive(Debug, Clone, Copy)]
struct Waiting {
    /// When it was first shed, since it last took a place, which decides who of those holding as
    /// many places waited longest
    since: Instant,
    /// When it was last shed, which decides whether it still waits
    last: Instant,
}

/// One shard's scan class shared out among the principals asking it for pages
#[derive(Debug, Default)]
pub struct FairShare {
    /// The places each principal holds in the class
    holding: HashMap<ScanPrincipal, usize>,
    /// The principals the class shed lately
    waiting: HashMap<ScanPrincipal, Waiting>,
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

    /// Whether a principal takes a free place of the class, which it then holds: it gives the place
    /// way to a principal waiting here that holds no more places than it, the one waiting longest
    /// first, and is counted as waiting itself
    ///
    /// # Arguments
    ///
    /// * `who` - The principal
    /// * `now` - The time now
    pub fn admit(&mut self, who: &ScanPrincipal, now: Instant) -> bool {
        // a principal shed longer ago than a retry takes waits no more
        self.waiting.retain(|_, waiting| now.saturating_duration_since(waiting.last) < FAIR_SHARE_WAIT);
        // this principal's standing: the places it holds, and how long it has waited if it has
        let holds = self.holds(who);
        let since = self.waiting.get(who).map_or(now, |waiting| waiting.since);
        // another waiting that holds fewer, or as many and has waited longer, takes this place
        let yields = self
            .waiting
            .iter()
            .any(|(other, waiting)| other != who && (self.holds(other), waiting.since) < (holds, since));
        if yields {
            self.shed(who, now);
            return false;
        }
        // taken: held, and waiting no more
        *self.holding.entry(who.clone()).or_insert(0) += 1;
        self.waiting.remove(who);
        true
    }

    /// Count a principal as waiting: the class shed its page, full or for its share
    ///
    /// # Arguments
    ///
    /// * `who` - The principal
    /// * `now` - The time now
    pub fn shed(&mut self, who: &ScanPrincipal, now: Instant) {
        let waiting = self.waiting.entry(who.clone()).or_insert(Waiting { since: now, last: now });
        waiting.last = now;
    }

    /// Give a principal's place back as its page ends
    ///
    /// # Arguments
    ///
    /// * `who` - The principal
    pub fn release(&mut self, who: &ScanPrincipal) {
        // a principal holding nothing is forgotten, so the map holds only those holding places
        if let Some(holds) = self.holding.get_mut(who) {
            *holds = holds.saturating_sub(1);
            if *holds == 0 {
                self.holding.remove(who);
            }
        }
    }

    /// How many principals the class shed lately, which a node's figures carry
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.waiting.len()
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
    use super::{FairShare, HeldBytes, PrincipalHolds, ScanPrincipal, FAIR_SHARE_WAIT};
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    /// A principal by name
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    fn named(name: &str) -> ScanPrincipal {
        ScanPrincipal::of(Some(name))
    }

    /// A lone principal takes every place it asks for, its own sheds never holding it back
    #[test]
    fn a_lone_principal_takes_every_place() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let alone = named("alone");
        assert!(share.admit(&alone, now));
        assert!(share.admit(&alone, now));
        // shed for a full class, it is the only one waiting, and takes the next free place
        share.shed(&alone, now);
        share.release(&alone);
        assert!(share.admit(&alone, now));
        assert_eq!(share.holds(&alone), 2);
    }

    /// A principal holding places gives a free one way to another that waits holding fewer, and the
    /// two take turns from there
    #[test]
    fn a_holder_gives_way_to_a_principal_waiting_with_fewer() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let (a, b) = (named("a"), named("b"));
        // a fills a class of two, and b is shed for it
        assert!(share.admit(&a, now));
        assert!(share.admit(&a, now));
        share.shed(&b, now);
        // a's page ends: its next ask gives the place to b, which takes it
        share.release(&a);
        assert!(!share.admit(&a, now + Duration::from_millis(1)));
        assert!(share.admit(&b, now + Duration::from_millis(2)));
        assert_eq!((share.holds(&a), share.holds(&b)), (1, 1));
        // each holding one: b's page ends, and holding fewer than a, which still waits, b takes the
        // place back; they hold the class evenly
        share.release(&b);
        assert!(share.admit(&b, now + Duration::from_millis(3)));
        assert_eq!((share.holds(&a), share.holds(&b)), (1, 1));
    }

    /// Three principals on a class of two each take a place in turn: a freed place goes to the one
    /// waiting longest, never back to the one that freed it while another waits
    #[test]
    fn three_principals_on_a_class_of_two_take_turns() {
        let mut share = FairShare::default();
        let mut now = Instant::now();
        let all = [named("a"), named("b"), named("c")];
        assert!(share.admit(&all[0], now));
        assert!(share.admit(&all[1], now));
        share.shed(&all[2], now);
        // a page ends and its principal asks again at once, a hundred times: every principal is
        // admitted again and again, none starved
        let mut taken = [1usize, 1, 0];
        let mut holder = [true, true, false];
        for round in 0..300 {
            now += Duration::from_millis(1);
            // the holder of the longest-held place frees it
            let freeing = round % 3;
            if holder[freeing] {
                share.release(&all[freeing]);
                holder[freeing] = false;
            }
            // every principal not holding asks, in turn from the one that just freed
            for offset in 0..3 {
                let who = (freeing + offset) % 3;
                if holder[who] {
                    continue;
                }
                if share.admit(&all[who], now) {
                    holder[who] = true;
                    taken[who] += 1;
                    break;
                }
            }
        }
        assert!(taken.iter().all(|taken| *taken >= 50), "a principal starved: {taken:?}");
    }

    /// A principal that stops asking waits no longer than a retry takes, so a place goes back to
    /// whoever asks once it has gone quiet
    #[test]
    fn a_principal_that_stops_asking_waits_no_more() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let (a, gone) = (named("a"), named("gone"));
        share.shed(&gone, now);
        assert!(!share.admit(&a, now + Duration::from_millis(10)));
        // a retry later than the wait, and nobody waits: a takes the place, and waits no more either
        assert!(share.admit(&a, now + FAIR_SHARE_WAIT + Duration::from_millis(1)));
        assert_eq!(share.waiting(), 0, "a principal waits only until it takes a place");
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
