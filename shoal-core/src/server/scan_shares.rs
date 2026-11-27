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
//!   held for its share, and contending tenants take turns;
//! - **and fairly among one principal's scans** ([item 446](../../../docs/src/appendix/resolved/scans-served-in-turn.md)):
//!   by the same rule a level down, a scan, known by the identity every page of it carries, gives a
//!   free place way to another scan of its principal shed there lately that holds no more places than
//!   it and has asked again since it was first shed
//!   ([item 463](../../../docs/src/appendix/resolved/scan-turn-after-asking-again.md)). A scan whose
//!   page just ended asks again at once, and without this took back every place it freed from the
//!   scans shed beside it, which waited out their patience; and a scan shed once that never asked
//!   again held its turn, so a principal asking each page under a new scan's identity was shed by its
//!   own shed scans for as long as it asked;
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
//! never shed for its share. **A scan yields only to a scan of its own principal that waits**, by the
//! same bound, **and that asked again since it was first shed** (item 463), so a place held for a scan
//! that stopped asking is idle no longer than that, a scan shed once and gone holds none, and a scan
//! alone on its shard is never shed for its turn. **Every shed of a scan is counted through
//! [`FairShare::shed`]**, the class's full one and both of `admit`'s, since a scan's ask again is seen
//! only there.
//!
//! **A scan's place is counted under the identity its pages carry**, the same on every page of it
//! (`ScanPage::scan`), and taken and given back with its principal's.
//!
//! **What an answer holds is counted against its principal until the answer is written or dropped**,
//! by a guard ([`HeldBytes`]) the answer's body holds beside its draws, never by a pair of calls.

use std::collections::hash_map::Entry;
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

/// A scan as a shard's scan class counts it: its principal and the identity every page of it carries
/// ([item 446](../../../docs/src/appendix/resolved/scans-served-in-turn.md))
type ScanKey = (ScanPrincipal, Uuid);

/// A scan shed by a shard's scan class lately
#[derive(Debug, Clone, Copy)]
struct ScanWaiting {
    /// When it was first and last shed, as a principal's are
    waited: Waiting,
    /// Whether it asked again since it was first shed, which its turn needs: a scan shed once that
    /// never asks again holds no place for itself
    /// ([item 463](../../../docs/src/appendix/resolved/scan-turn-after-asking-again.md))
    asked_again: bool,
}

/// Why a shard's scan class gave a free place way to another
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GaveWay {
    /// To another principal waiting there that holds no more places than this one
    /// ([F148](../../../docs/src/features/scan-shares.md))
    Share,
    /// To another scan of the same principal waiting there that holds no more places than this one
    /// ([item 446](../../../docs/src/appendix/resolved/scans-served-in-turn.md))
    Turn,
}

/// One shard's scan class shared out among the principals asking it for pages, and among each
/// principal's scans
#[derive(Debug, Default)]
pub struct FairShare {
    /// The places each principal holds in the class
    holding: HashMap<ScanPrincipal, usize>,
    /// The principals the class shed lately
    waiting: HashMap<ScanPrincipal, Waiting>,
    /// The places each scan holds in the class (item 446)
    scans: HashMap<ScanKey, usize>,
    /// The scans the class shed lately (item 446), and whether each asked again since (item 463)
    scans_waiting: HashMap<ScanKey, ScanWaiting>,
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

    /// Whether a scan takes a free place of the class, which it and its principal then hold
    ///
    /// The scan gives the place way, and is counted as waiting itself, to a principal waiting here
    /// that holds no more places than its own, the one waiting longest first (F148); and failing
    /// that to another scan of its own principal waiting here that holds no more places than it and
    /// has asked again since it was first shed, the one waiting longest first (items 446 and 463).
    ///
    /// # Arguments
    ///
    /// * `who` - The scan's principal
    /// * `scan` - The scan's identity, the same on every page of it
    /// * `now` - The time now
    ///
    /// # Errors
    ///
    /// Why the place was given way: to another principal, or to another of this principal's scans.
    pub fn admit(&mut self, who: &ScanPrincipal, scan: Uuid, now: Instant) -> Result<(), GaveWay> {
        // a principal or a scan shed longer ago than a retry takes waits no more
        let waits = |waiting: &Waiting| now.saturating_duration_since(waiting.last) < FAIR_SHARE_WAIT;
        self.waiting.retain(|_, waiting| waits(waiting));
        self.scans_waiting.retain(|_, waiting| waits(&waiting.waited));
        // this principal's standing: the places it holds, and how long it has waited if it has
        let holds = self.holds(who);
        let since = self.waiting.get(who).map_or(now, |waiting| waiting.since);
        // another waiting that holds fewer, or as many and has waited longer, takes this place
        let yields = self
            .waiting
            .iter()
            .any(|(other, waiting)| other != who && (self.holds(other), waiting.since) < (holds, since));
        if yields {
            self.shed(who, scan, now);
            return Err(GaveWay::Share);
        }
        // and this scan's among its principal's: another of its scans waiting that holds fewer, or as
        // many and has waited longer, takes it, so the scan whose page just ended never takes back
        // every place it frees (item 446); but only one that asked again since it was first shed, so a
        // scan shed once that never comes back holds nothing for itself, and a principal asking each
        // page under a new scan's identity is never shed by the ones it asked before (item 463)
        let key = (who.clone(), scan);
        let scan_holds = self.scans.get(&key).copied().unwrap_or(0);
        let scan_since = self.scans_waiting.get(&key).map_or(now, |waiting| waiting.waited.since);
        let turn = self.scans_waiting.iter().any(|((principal, other), waiting)| {
            principal == who
                && *other != scan
                && waiting.asked_again
                && (self.scan_holds(principal, *other), waiting.waited.since) < (scan_holds, scan_since)
        });
        if turn {
            self.shed(who, scan, now);
            return Err(GaveWay::Turn);
        }
        // taken: held by the principal and the scan, and neither waiting any more
        *self.holding.entry(who.clone()).or_insert(0) += 1;
        self.waiting.remove(who);
        self.scans_waiting.remove(&key);
        *self.scans.entry(key).or_insert(0) += 1;
        Ok(())
    }

    /// Count a scan and its principal as waiting: the class shed its page, full or for a share
    ///
    /// A scan shed again while it waits has asked again since it was first shed, which its turn needs
    /// ([item 463](../../../docs/src/appendix/resolved/scan-turn-after-asking-again.md)).
    ///
    /// # Arguments
    ///
    /// * `who` - The scan's principal
    /// * `scan` - The scan's identity
    /// * `now` - The time now
    pub fn shed(&mut self, who: &ScanPrincipal, scan: Uuid, now: Instant) {
        // the principal waits from its first shed, and its last moves on
        let waiting = self.waiting.entry(who.clone()).or_insert(Waiting { since: now, last: now });
        waiting.last = now;
        // and so does the scan, which once already waiting has asked again
        match self.scans_waiting.entry((who.clone(), scan)) {
            Entry::Occupied(mut entry) => {
                let waiting = entry.get_mut();
                waiting.waited.last = now;
                waiting.asked_again = true;
            }
            Entry::Vacant(entry) => {
                entry.insert(ScanWaiting {
                    waited: Waiting { since: now, last: now },
                    asked_again: false,
                });
            }
        }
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

    /// How many principals the class shed lately, which a node's figures carry
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.waiting.len()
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
    use super::{FairShare, GaveWay, HeldBytes, PrincipalHolds, ScanPrincipal, FAIR_SHARE_WAIT};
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

    /// A lone principal takes every place it asks for, its own sheds never holding it back
    #[test]
    fn a_lone_principal_takes_every_place() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let alone = named("alone");
        assert!(share.admit(&alone, ONE, now).is_ok());
        assert!(share.admit(&alone, ONE, now).is_ok());
        // shed for a full class, it is the only one waiting, and takes the next free place
        share.shed(&alone, ONE, now);
        share.release(&alone, ONE);
        assert!(share.admit(&alone, ONE, now).is_ok());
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
        assert!(share.admit(&a, ONE, now).is_ok());
        assert!(share.admit(&a, ONE, now).is_ok());
        share.shed(&b, ONE, now);
        // a's page ends: its next ask gives the place to b, which takes it
        share.release(&a, ONE);
        assert_eq!(share.admit(&a, ONE, now + Duration::from_millis(1)), Err(GaveWay::Share));
        assert!(share.admit(&b, ONE, now + Duration::from_millis(2)).is_ok());
        assert_eq!((share.holds(&a), share.holds(&b)), (1, 1));
        // each holding one: b's page ends, and holding fewer than a, which still waits, b takes the
        // place back; they hold the class evenly
        share.release(&b, ONE);
        assert!(share.admit(&b, ONE, now + Duration::from_millis(3)).is_ok());
        assert_eq!((share.holds(&a), share.holds(&b)), (1, 1));
    }

    /// Asks of a class of two by several, one a principal or one a scan: each round every one not
    /// holding asks while the class is full and is shed, as a shed scan asks again after its wait
    /// (item 463), then the place held longest ends and its holder frees it, and every one not holding
    /// asks in turn from the one that freed it, that one first, as a scan whose page just ended asks
    /// again at once; a thousand rounds, and how many places each took
    ///
    /// # Arguments
    ///
    /// * `askers` - Who asks: each one's principal and scan
    fn turns(askers: &[(ScanPrincipal, Uuid)]) -> Vec<usize> {
        let mut share = FairShare::default();
        let mut now = Instant::now();
        let count = askers.len();
        let mut taken = vec![0usize; count];
        // the holders, the one holding longest first
        let mut held = std::collections::VecDeque::new();
        // the first two hold the class, the rest shed for it
        for (index, (who, scan)) in askers.iter().enumerate() {
            match index < 2 {
                true => {
                    assert!(share.admit(who, *scan, now).is_ok());
                    held.push_back(index);
                    taken[index] += 1;
                }
                false => share.shed(who, *scan, now),
            }
        }
        for _ in 0..1_000 {
            now += Duration::from_millis(1);
            // every one not holding asks again while the class is full, and is shed
            for (index, (who, scan)) in askers.iter().enumerate() {
                if !held.contains(&index) {
                    share.shed(who, *scan, now);
                }
            }
            // the place held longest ends
            let freeing = held.pop_front().expect("the class is full");
            let (who, scan) = &askers[freeing];
            share.release(who, *scan);
            // and every one not holding asks for it, the one that freed it first
            for offset in 0..count {
                let index = (freeing + offset) % count;
                if held.contains(&index) {
                    continue;
                }
                let (who, scan) = &askers[index];
                if share.admit(who, *scan, now).is_ok() {
                    held.push_back(index);
                    taken[index] += 1;
                    break;
                }
            }
            assert_eq!(held.len(), 2, "a freed place was taken by nobody");
        }
        taken
    }

    /// Three principals on a class of two each take a place in turn: a freed place goes to the one
    /// waiting longest, never back to the one that freed it while another waits
    #[test]
    fn three_principals_on_a_class_of_two_take_turns() {
        let taken = turns(&[(named("a"), ONE), (named("b"), ONE), (named("c"), ONE)]);
        assert!(taken.iter().all(|taken| *taken >= 200), "a principal starved: {taken:?}");
    }

    /// Six scans of one principal on a class of two each take a place in turn, as six principals'
    /// would: a scan whose page ends and asks again at once never takes back the place it freed while
    /// a scan of its principal waits ([item 446](../../../docs/src/appendix/resolved/scans-served-in-turn.md))
    #[test]
    fn one_principals_scans_on_a_class_of_two_take_turns() {
        let tenant = named("tenant");
        let askers: Vec<_> = (0..6u128).map(|scan| (tenant.clone(), Uuid::from_u128(scan + 1))).collect();
        let taken = turns(&askers);
        assert!(taken.iter().all(|taken| *taken >= 100), "a scan starved: {taken:?}");
        // and an unauthenticated client's scans are shared out alike
        let askers: Vec<_> = (0..6u128).map(|scan| (ScanPrincipal::Anonymous, Uuid::from_u128(scan + 1))).collect();
        let taken = turns(&askers);
        assert!(taken.iter().all(|taken| *taken >= 100), "an anonymous scan starved: {taken:?}");
    }

    /// A scan gives a free place way to another of its principal's that waits holding fewer, and is
    /// counted waiting itself, so the two take the class in turn; a scan of another principal is the
    /// share's to judge, never the turn's
    #[test]
    fn a_scan_gives_way_to_another_of_its_principals_waiting_with_fewer() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let tenant = named("tenant");
        let (x, y) = (Uuid::from_u128(1), Uuid::from_u128(2));
        // x holds the class's one place, and y is shed for it and asks again while it is full
        assert!(share.admit(&tenant, x, now).is_ok());
        share.shed(&tenant, y, now);
        share.shed(&tenant, y, now + Duration::from_millis(1));
        // x's page ends and x asks again at once: it gives the place way to y, waiting holding none
        share.release(&tenant, x);
        assert_eq!(share.admit(&tenant, x, now + Duration::from_millis(1)), Err(GaveWay::Turn));
        assert_eq!(share.scans(), (2, 0), "both scans wait, and neither holds a place");
        // y asks within its shed wait and takes it, and x asks again while y holds it; then x, waiting
        // longer than y holding as many
        assert!(share.admit(&tenant, y, now + Duration::from_millis(5)).is_ok());
        share.shed(&tenant, x, now + Duration::from_millis(5));
        share.release(&tenant, y);
        assert_eq!(share.admit(&tenant, y, now + Duration::from_millis(6)), Err(GaveWay::Turn));
        assert!(share.admit(&tenant, x, now + Duration::from_millis(7)).is_ok());
        assert_eq!((share.scan_holds(&tenant, x), share.scan_holds(&tenant, y)), (1, 0));
        assert_eq!(share.holds(&tenant), 1);
        // a principal of its own is not held by the tenant's waiting scan's turn: it is judged by the
        // share, and the tenant holds a place already
        let other = named("other");
        assert!(share.admit(&other, y, now + Duration::from_millis(8)).is_ok());
    }

    /// A scan that stops asking waits no longer than a retry takes, so a place held for it goes back
    /// to whichever scan asks once it has gone quiet, and a scan that holds places never yields to one
    /// that holds more
    #[test]
    fn a_scan_that_stops_asking_holds_no_place() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let tenant = named("tenant");
        let (x, gone, wide) = (Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3));
        // a scan shed and asking again once more before it goes quiet
        share.shed(&tenant, gone, now);
        share.shed(&tenant, gone, now + Duration::from_millis(2));
        assert_eq!(share.admit(&tenant, x, now + Duration::from_millis(10)), Err(GaveWay::Turn));
        // a retry later than the wait, and no scan waits: x takes the place
        assert!(share.admit(&tenant, x, now + FAIR_SHARE_WAIT + Duration::from_millis(3)).is_ok());
        assert_eq!(share.scans(), (0, 1), "a scan waits only until it takes a place");
        // a scan holding two places waits for a third, asking again: x, holding one, never gives way
        // to it
        let later = now + FAIR_SHARE_WAIT + Duration::from_millis(4);
        assert!(share.admit(&tenant, wide, later).is_ok());
        assert!(share.admit(&tenant, wide, later).is_ok());
        share.shed(&tenant, wide, later);
        share.shed(&tenant, wide, later + Duration::from_millis(1));
        assert!(share.admit(&tenant, x, later + Duration::from_millis(1)).is_ok());
        assert_eq!(share.holds(&tenant), 4);
    }

    /// A scan shed once that never asks again holds no turn, so a principal asking each page under a
    /// new scan's identity is never shed by the ones it asked before; a scan that asked again since it
    /// was shed holds its turn as before ([item 463](../../../docs/src/appendix/resolved/scan-turn-after-asking-again.md))
    #[test]
    fn a_scan_shed_once_and_gone_holds_no_turn() {
        let mut share = FairShare::default();
        let mut now = Instant::now();
        let tenant = named("tenant");
        // a class of one held, and twenty new scans of its principal each asking once while it is full
        let holder = Uuid::from_u128(1);
        assert!(share.admit(&tenant, holder, now).is_ok());
        for scan in 0..20u128 {
            now += Duration::from_millis(5);
            share.shed(&tenant, Uuid::from_u128(100 + scan), now);
        }
        // the place freed, a new scan of the principal takes it, none of those before it asking again
        share.release(&tenant, holder);
        now += Duration::from_millis(5);
        let first = Uuid::from_u128(200);
        assert_eq!(share.admit(&tenant, first, now), Ok(()), "a new scan gave way to scans that never asked again");
        // and so does each new scan after it, asked 20 ms apart, each freeing its place as it ends
        share.release(&tenant, first);
        for scan in 1..20u128 {
            now += Duration::from_millis(20);
            let next = Uuid::from_u128(200 + scan);
            assert_eq!(share.admit(&tenant, next, now), Ok(()), "new scan {scan} gave way to scans that never asked again");
            share.release(&tenant, next);
        }
        // a scan shed and then asking again while the class is full holds its turn over a new scan
        let held = Uuid::from_u128(300);
        let waiter = Uuid::from_u128(301);
        assert!(share.admit(&tenant, held, now).is_ok());
        share.shed(&tenant, waiter, now + Duration::from_millis(1));
        share.shed(&tenant, waiter, now + Duration::from_millis(3));
        share.release(&tenant, held);
        assert_eq!(share.admit(&tenant, Uuid::from_u128(302), now + Duration::from_millis(4)), Err(GaveWay::Turn));
        assert!(share.admit(&tenant, waiter, now + Duration::from_millis(6)).is_ok());
    }

    /// A principal that stops asking waits no longer than a retry takes, so a place goes back to
    /// whoever asks once it has gone quiet
    #[test]
    fn a_principal_that_stops_asking_waits_no_more() {
        let mut share = FairShare::default();
        let now = Instant::now();
        let (a, gone) = (named("a"), named("gone"));
        share.shed(&gone, ONE, now);
        assert_eq!(share.admit(&a, ONE, now + Duration::from_millis(10)), Err(GaveWay::Share));
        // a retry later than the wait, and nobody waits: a takes the place, and waits no more either
        assert!(share.admit(&a, ONE, now + FAIR_SHARE_WAIT + Duration::from_millis(1)).is_ok());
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
