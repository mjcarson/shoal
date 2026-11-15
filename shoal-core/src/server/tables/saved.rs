//! Saved positions between a scan's pages of one tablet ([F150](../../../../docs/src/features/saved-positions.md))
//!
//! A planned page looks at every resident key of its tablet to find the smallest it may hold, so
//! a tablet many pages deep pays a pass over all of its keys once a page: at the lab node's depth,
//! 62,914 partitions of a key alone, that pass was 55% of a page's time on its shard and held its
//! loop up to 840 µs ([X40](../../../../docs/src/future-work/scans/saved-positions-priced.md)). A
//! page that made the pass keeps what it found: the tablet's resident keys from its start, its own
//! sorted and the rest cut into buckets by key range. The page after it, finding them still valid,
//! sorts only the bucket it needs and never looks at the tablet's map.
//!
//! # Invariants
//!
//! **A saved position holds every resident key of its tablet from its start to its high, as its
//! tablet held them at its stamp.** It is used only while the tablet's stamp is the same, so no key
//! was added to the tablet since: a key removed since is skipped by the page's capture, which looks
//! it up, and an evicted one is read from the archive's view as any archived partition is.
//!
//! **A page uses a saved position only from a start at or past the position's own, and over the same
//! high**, so every key it could hold is in it.
//!
//! **No page does more than a bucket's work to find its keys** (item 395): a start past the sorted
//! keys goes straight to the bucket it falls in, and buckets are at most [`MAX_BUCKETS`], each of at
//! least [`MIN_BUCKET_KEYS`] keys where the tail has them.
//!
//! **What every saved position holds on a shard's thread is bounded** ([`SAVED_KEYS_BYTES`]), its
//! buckets' bounds counted with its keys, kept in one store a thread whose oldest go first whatever
//! table they are of, and a position unused for [`SAVED_LIFE`] is dropped at the next look (item 398).

use std::cell::{Cell, RefCell};
use std::time::{Duration, Instant};

/// The most bytes of keys every saved position of one shard's thread holds together: eight tablets
/// at the lab node's depth
pub const SAVED_KEYS_BYTES: usize = 4 << 20;

/// The most keys one position holds: half a thread's bound, so a range larger than that is never
/// copied to be dropped (item 398)
pub const MAX_SAVED_KEYS: usize = SAVED_KEYS_BYTES / 2 / std::mem::size_of::<u64>();

/// How long a position lasts unused
pub const SAVED_LIFE: Duration = Duration::from_secs(10);

/// The most buckets a position's tail is cut into (item 395)
pub const MAX_BUCKETS: usize = 1024;

/// The fewest keys a bucket is cut to hold, where the tail has them (item 395)
pub const MIN_BUCKET_KEYS: usize = 64;

/// The most positions one shard's thread keeps
const SAVED_A_THREAD: usize = 32;

/// How long a tablet whose position was dropped for a moved stamp is not saved again: one written to
/// at every page would otherwise copy its keys at every page for nothing (item 398)
const CHURN_HOLD: Duration = Duration::from_secs(1);

/// The most tablets a thread remembers as churning
const CHURNED_KEPT: usize = 64;

thread_local! {
    /// The bytes of keys this thread's saved positions hold
    static SAVED_BYTES: Cell<usize> = const { Cell::new(0) };
    /// This thread's saved positions, every table's
    static STORE: RefCell<SavedPositions> = RefCell::new(SavedPositions::default());
}

/// The bytes of keys this thread's saved positions hold, for a test
#[must_use]
pub fn saved_bytes() -> usize {
    SAVED_BYTES.with(Cell::get)
}

/// Take the position of this thread's store a page may use, if there is one
///
/// # Arguments
///
/// * `table` - The page's table, by its resident partitions' identity
/// * `tablet` - The page's tablet
/// * `stamp` - The tablet's stamp now
/// * `start` - The page's start
/// * `high` - The page's high
#[must_use]
pub fn take(table: u64, tablet: u16, stamp: u64, start: u64, high: u64) -> Option<Saved> {
    STORE.with(|store| store.borrow_mut().take(table, tablet, stamp, start, high))
}

/// Keep a position in this thread's store, if it has room
///
/// # Arguments
///
/// * `saved` - The position
pub fn keep(saved: Saved) {
    STORE.with(|store| store.borrow_mut().keep(saved));
}

/// How many keys a page of a tablet may save, none for a tablet whose stamp keeps moving
///
/// # Arguments
///
/// * `table` - The page's table
/// * `tablet` - The page's tablet
#[must_use]
pub fn may_save(table: u64, tablet: u16) -> usize {
    let churning = STORE.with(|store| store.borrow_mut().churning(table, tablet));
    if churning {
        0
    } else {
        MAX_SAVED_KEYS
    }
}

/// Where a table's saved positions of one tablet are, and the tablet's stamp now
#[derive(Debug, Clone, Copy)]
pub struct SavedPlace {
    /// The table, by its resident partitions' identity
    pub table: u64,
    /// The tablet's stamp, none for a tablet with nothing resident
    pub stamp: Option<u64>,
}

/// Where a scan's pages of one tablet go on from: the tablet's resident keys from a key on
#[derive(Debug)]
pub struct Saved {
    /// The table
    table: u64,
    /// The tablet
    tablet: u16,
    /// The tablet's stamp when its keys were saved
    stamp: u64,
    /// Every resident key of the tablet at or past this, up to `high`, is in `keys`
    from: u64,
    /// The last key of the range the keys were saved over
    high: u64,
    /// The keys: those before `sorted` ascending, the rest in buckets of ascending ranges
    keys: Vec<u64>,
    /// Where the tail of unsorted keys began when it was cut, and so where its first bucket begins
    tail: usize,
    /// The end of each bucket in `keys`; none until the tail is cut
    ends: Vec<usize>,
    /// The least key of the tail, where the first bucket's range begins
    low: u64,
    /// Each bucket's width of keys
    width: u64,
    /// The first bucket not yet sorted
    next: usize,
    /// How many of `keys` are sorted
    sorted: usize,
    /// The first of `keys` at or past `from`
    head: usize,
    /// When a page last used it
    used: Instant,
    /// The bytes it counts on its thread
    counted: usize,
}

impl Saved {
    /// Save a page's keys: its own, sorted, then the rest of its tablet's keys in its range, in no
    /// order
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablet` - The tablet
    /// * `stamp` - The tablet's stamp at the page's capture
    /// * `from` - The page's start, at or past which every resident key is in `keys`
    /// * `high` - The last key of the range
    /// * `keys` - The keys
    /// * `sorted` - How many of them, from the first, are ascending
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(table: u64, tablet: u16, stamp: u64, from: u64, high: u64, keys: Vec<u64>, sorted: usize) -> Self {
        let sorted = sorted.min(keys.len());
        let mut saved = Saved {
            table,
            tablet,
            stamp,
            from,
            high,
            tail: sorted,
            sorted,
            keys,
            ends: Vec::new(),
            low: 0,
            width: 1,
            next: 0,
            head: 0,
            used: Instant::now(),
            counted: 0,
        };
        // counted on this thread for as long as it lives
        saved.recount();
        saved
    }

    /// Count what it holds on its thread again: its keys and its buckets' bounds
    fn recount(&mut self) {
        let now = (self.keys.capacity() + self.ends.capacity()) * std::mem::size_of::<u64>();
        let was = self.counted;
        SAVED_BYTES.with(|bytes| bytes.set(bytes.get().saturating_sub(was) + now));
        self.counted = now;
    }

    /// The bytes it holds
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.counted
    }

    /// Whether a page may use it: the same table and tablet at the same stamp, from a start at or past
    /// its own, over the same high, and used within its life
    ///
    /// # Arguments
    ///
    /// * `table` - The page's table
    /// * `tablet` - The page's tablet
    /// * `stamp` - The tablet's stamp now
    /// * `start` - The page's start
    /// * `high` - The page's high
    fn serves(&self, table: u64, tablet: u16, stamp: u64, start: u64, high: u64) -> bool {
        self.table == table
            && self.tablet == tablet
            && self.stamp == stamp
            && start >= self.from
            && high == self.high
            && self.used.elapsed() < SAVED_LIFE
    }

    /// The bucket a key falls in
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    fn bucket_of(&self, key: u64) -> usize {
        // truncation cannot matter: the quotient is clamped to the buckets, which are few
        #[allow(clippy::cast_possible_truncation)]
        let bucket = (key.saturating_sub(self.low) / self.width).min(usize::MAX as u64) as usize;
        bucket.min(self.ends.len().saturating_sub(1))
    }

    /// Where a bucket begins in `keys`
    ///
    /// # Arguments
    ///
    /// * `bucket` - The bucket
    fn begin_of(&self, bucket: usize) -> usize {
        if bucket == 0 {
            self.tail
        } else {
            self.ends[bucket - 1]
        }
    }

    /// Sort the next bucket, making it part of the sorted keys
    fn sort_next(&mut self) {
        let end = self.ends.get(self.next).copied().unwrap_or(self.keys.len());
        self.keys[self.sorted..end].sort_unstable();
        self.sorted = end;
        self.next += 1;
    }

    /// The next keys a page from `start` may hold, ascending, at most `take` of them, and whether
    /// any key past them is left
    ///
    /// The buckets past the sorted keys are sorted as far as the page needs, one at a time, and a
    /// start past every sorted key goes straight to its own bucket, every bucket before it holding
    /// only keys before it: no page does more than a bucket's work to find its keys (item 395).
    ///
    /// # Arguments
    ///
    /// * `start` - The page's start
    /// * `take` - The most keys it holds
    pub fn next_keys(&mut self, start: u64, take: usize) -> (&[u64], bool) {
        // the keys before the page's start are no page's any more
        self.from = self.from.max(start);
        self.used = Instant::now();
        // the tail cut into buckets the first time it is reached
        if self.ends.is_empty() && self.sorted < self.keys.len() {
            self.cut_tail(take.max(1));
        }
        // the sorted keys before the start are skipped
        self.head += self.keys[self.head..self.sorted].partition_point(|key| *key < start);
        // past every sorted key: straight to the start's own bucket, every one before it skipped
        if self.head == self.sorted && self.next < self.ends.len() {
            let bucket = self.bucket_of(start).max(self.next);
            let begin = self.begin_of(bucket);
            self.head = begin;
            self.sorted = begin;
            self.next = bucket;
            // its own bucket sorted, and the keys of it before the start skipped; every key of the
            // bucket after it is past the start
            self.sort_next();
            self.head += self.keys[self.head..self.sorted].partition_point(|key| *key < start);
        }
        // enough sorted for the page, a bucket at a time
        while self.sorted - self.head < take && self.next < self.ends.len() {
            self.sort_next();
        }
        let end = (self.head + take).min(self.sorted);
        (&self.keys[self.head..end], end < self.keys.len())
    }

    /// Cut the unsorted tail into buckets of about `per` keys by key range, a counting pass and a
    /// placing pass
    ///
    /// The keys are hashed partition keys, spread evenly over their tablet's range, so buckets of
    /// equal width hold about equal counts. There are at most [`MAX_BUCKETS`], each of at least
    /// [`MIN_BUCKET_KEYS`] keys where the tail has them, so a page of one row cuts no bucket a key.
    ///
    /// # Arguments
    ///
    /// * `per` - About how many keys a bucket holds
    fn cut_tail(&mut self, per: usize) {
        let tail = &self.keys[self.tail..];
        let buckets = (tail.len() / per.max(MIN_BUCKET_KEYS)).clamp(1, MAX_BUCKETS);
        // the tail's range: every key of it is past the sorted keys
        let low = tail.iter().copied().min().unwrap_or(self.from);
        let high = tail.iter().copied().max().unwrap_or(low);
        // wide enough that the highest key falls in the last bucket
        let width = ((high - low) / buckets as u64).saturating_add(1);
        // truncation cannot matter: the quotient is clamped to the buckets, which are few
        #[allow(clippy::cast_possible_truncation)]
        let bucket_of = |key: u64| (((key - low) / width).min(usize::MAX as u64) as usize).min(buckets - 1);
        // how many keys each bucket holds, then where each begins
        let mut starts = vec![0usize; buckets + 1];
        for key in tail {
            starts[bucket_of(*key) + 1] += 1;
        }
        for index in 1..=buckets {
            starts[index] += starts[index - 1];
        }
        // each key placed in its bucket
        let mut placed = vec![0u64; tail.len()];
        let mut next = starts.clone();
        for key in tail {
            let bucket = bucket_of(*key);
            placed[next[bucket]] = *key;
            next[bucket] += 1;
        }
        self.keys.truncate(self.tail);
        self.keys.extend_from_slice(&placed);
        // each bucket's end
        self.ends = starts[1..].iter().map(|end| self.tail + end).collect();
        self.low = low;
        self.width = width;
        self.next = 0;
        // its buckets' bounds counted with its keys (item 398)
        self.recount();
    }
}

impl Drop for Saved {
    /// No longer counted on its thread
    fn drop(&mut self) {
        let counted = self.counted;
        SAVED_BYTES.with(|bytes| bytes.set(bytes.get().saturating_sub(counted)));
    }
}

/// A thread's saved positions, every table's, the most recently used last
#[derive(Debug, Default)]
pub struct SavedPositions {
    /// The positions, the most recently used last
    saved: Vec<Saved>,
    /// The tablets whose positions were dropped for a moved stamp, and when
    churned: Vec<(u64, u16, Instant)>,
}

impl SavedPositions {
    /// Take the position a page may use, if there is one, dropping every position past its life and
    /// the tablet's taken at an older stamp
    ///
    /// # Arguments
    ///
    /// * `table` - The page's table
    /// * `tablet` - The page's tablet
    /// * `stamp` - The tablet's stamp now
    /// * `start` - The page's start
    /// * `high` - The page's high
    pub fn take(&mut self, table: u64, tablet: u16, stamp: u64, start: u64, high: u64) -> Option<Saved> {
        // positions nobody used for their life go, whatever their table
        self.saved.retain(|saved| saved.used.elapsed() < SAVED_LIFE);
        // the tablet's taken at an older stamp serve no page again, and the tablet is churning
        let before = self.saved.len();
        self.saved
            .retain(|saved| saved.table != table || saved.tablet != tablet || saved.stamp == stamp);
        if self.saved.len() < before {
            self.churned.retain(|(t, b, _)| *t != table || *b != tablet);
            if self.churned.len() >= CHURNED_KEPT {
                self.churned.remove(0);
            }
            self.churned.push((table, tablet, Instant::now()));
        }
        let found = self
            .saved
            .iter()
            .position(|saved| saved.serves(table, tablet, stamp, start, high))?;
        Some(self.saved.remove(found))
    }

    /// Whether a tablet's position was dropped for a moved stamp within the churn hold
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablet` - The tablet
    pub fn churning(&mut self, table: u64, tablet: u16) -> bool {
        // what is past the hold is forgotten
        self.churned.retain(|(_, _, at)| at.elapsed() < CHURN_HOLD);
        self.churned.iter().any(|(t, b, _)| *t == table && *b == tablet)
    }

    /// Keep a position, if the thread has room for it, making room from the oldest of every table's
    ///
    /// # Arguments
    ///
    /// * `saved` - The position
    pub fn keep(&mut self, saved: Saved) {
        // one position a tablet: a newer one replaces it
        self.saved
            .retain(|kept| kept.table != saved.table || kept.tablet != saved.tablet);
        // the oldest go first, whatever their table, while the thread holds more than it may or more
        // positions than it keeps
        while !self.saved.is_empty() && (saved_bytes() > SAVED_KEYS_BYTES || self.saved.len() >= SAVED_A_THREAD) {
            self.saved.remove(0);
        }
        // a position the thread has no room for is dropped, and its tablet's next page passes over
        // its keys as it always did
        if saved_bytes() <= SAVED_KEYS_BYTES {
            self.saved.push(saved);
        }
    }

    /// How many positions it keeps
    #[must_use]
    pub fn len(&self) -> usize {
        self.saved.len()
    }

    /// Whether it keeps none
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.saved.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Keys spread over a range as hashed keys are, in no order
    ///
    /// # Arguments
    ///
    /// * `count` - How many
    fn spread(count: u64) -> Vec<u64> {
        // a multiplicative step over the whole space, so neighbours are far apart
        (1..=count).map(|n| n.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 12).collect()
    }

    /// Every key a position hands out, page after page from `start`, `take` a page
    ///
    /// # Arguments
    ///
    /// * `saved` - The position
    /// * `start` - Where the first page starts
    /// * `take` - The keys a page holds
    fn every_page(saved: &mut Saved, mut start: u64, take: usize) -> Vec<u64> {
        let mut handed = Vec::new();
        loop {
            let (page, more) = saved.next_keys(start, take);
            handed.extend_from_slice(page);
            let Some(last) = page.last() else { break };
            start = last + 1;
            if !more {
                break;
            }
        }
        handed
    }

    /// A page's keys come out ascending, a page at a time, every key once, from saved keys of which
    /// only the first page's were sorted, at a page of a thousand and of one
    #[test]
    fn a_saved_tablets_keys_come_out_in_order_a_page_at_a_time() {
        for take in [1_000usize, 1] {
            let mut keys = spread(10_000);
            let mut sorted = keys.clone();
            sorted.sort_unstable();
            // the first page's keys, sorted, at the front, the rest in no order behind them
            keys.select_nth_unstable(take - 1);
            keys[..take].sort_unstable();
            let mut saved = Saved::new(0, 3, 7, 0, u64::MAX, keys, take);
            assert_eq!(every_page(&mut saved, 0, take), sorted, "a page of {take}: not every key once, in order");
        }
    }

    /// A page from a start past some keys, as a page cut short leaves it, holds none before it, and
    /// a page from the same start again holds the same keys
    #[test]
    fn a_page_from_a_later_start_holds_no_key_before_it() {
        let mut keys = spread(5_000);
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        keys.select_nth_unstable(99);
        keys[..100].sort_unstable();
        let mut saved = Saved::new(0, 1, 1, 0, u64::MAX, keys, 100);
        // far into the tablet, past every sorted key and into the buckets
        let start = sorted[2_345];
        let first: Vec<u64> = saved.next_keys(start, 50).0.to_vec();
        assert_eq!(first, sorted[2_345..2_395].to_vec());
        // the same start again, as a page asked again: the same keys
        let again: Vec<u64> = saved.next_keys(start, 50).0.to_vec();
        assert_eq!(again, first);
        // and from there to the end, every key once
        let rest = every_page(&mut saved, start, 50);
        assert_eq!(rest, sorted[2_345..].to_vec());
    }

    /// A page of one row asking from near its tablet's end finds its keys in a bounded time, however
    /// deep the tablet: a position cut into a bucket a key would skip one bucket at a time
    /// ([item 395](../../../../docs/src/appendix/resolved/saved-position-bounded.md))
    #[test]
    fn a_far_start_on_a_deep_tablet_is_found_at_once() {
        // the lab node's depth, saved by a page of one row
        let mut keys = spread(62_914);
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        keys.select_nth_unstable(0);
        let mut saved = Saved::new(0, 1, 1, 0, u64::MAX, keys, 1);
        // a page of one row from the tablet's last few keys
        let start = sorted[62_910];
        let started = Instant::now();
        let first = saved.next_keys(start, 1).0.to_vec();
        let took = started.elapsed();
        assert_eq!(first, vec![sorted[62_910]]);
        assert!(took < Duration::from_millis(20), "a far start took {took:?} to find");
        // and the buckets are bounded however small the page
        assert!(saved.ends.len() <= MAX_BUCKETS, "{} buckets", saved.ends.len());
    }

    /// A position serves only its table and tablet at its stamp, from at or past its start, over its
    /// high, and one at an older stamp is dropped and its tablet held from saving for a moment
    #[test]
    fn a_position_serves_only_what_it_saved() {
        let mut positions = SavedPositions::default();
        positions.keep(Saved::new(1, 9, 4, 100, 1_000, vec![100, 200, 300], 3));
        // another table, another tablet, an earlier start or another high: none, and it is kept
        assert!(positions.take(2, 9, 4, 100, 1_000).is_none());
        assert!(positions.take(1, 8, 4, 100, 1_000).is_none());
        assert!(positions.take(1, 9, 4, 99, 1_000).is_none());
        assert!(positions.take(1, 9, 4, 100, 999).is_none());
        assert_eq!(positions.len(), 1);
        // its own, from its start or past it
        let saved = positions.take(1, 9, 4, 150, 1_000).expect("the position serves a later start");
        assert!(positions.is_empty(), "a position taken is out until it is kept again");
        positions.keep(saved);
        assert_eq!(positions.len(), 1);
        // and once a key was added to its tablet, its stamp moved, it serves nothing and is dropped
        assert!(!positions.churning(1, 9));
        assert!(positions.take(1, 9, 5, 150, 1_000).is_none());
        assert!(positions.is_empty(), "a position at an older stamp was kept");
        assert!(positions.churning(1, 9), "a tablet whose stamp moved was not held from saving");
        assert!(!positions.churning(1, 8));
    }

    /// What a thread's positions hold is counted while they live, buckets and all, and bounded across
    /// tables, the oldest of any going first, and a table keeps one position a tablet
    #[test]
    fn a_threads_positions_are_counted_and_bounded() {
        let before = saved_bytes();
        let mut positions = SavedPositions::default();
        // a position of a mebibyte of keys is counted while it is kept
        positions.keep(Saved::new(1, 1, 1, 0, u64::MAX, vec![0; 1 << 17], 0));
        assert_eq!(saved_bytes() - before, 1 << 20);
        // a second of the same tablet replaces it
        positions.keep(Saved::new(1, 1, 2, 0, u64::MAX, vec![0; 1 << 17], 0));
        assert_eq!(positions.len(), 1);
        assert_eq!(saved_bytes() - before, 1 << 20);
        // its buckets' bounds count once it is cut
        let mut cut = Saved::new(2, 1, 1, 0, u64::MAX, spread(10_000), 0);
        let uncut = cut.bytes();
        let _ = cut.next_keys(0, 100);
        assert!(cut.bytes() > uncut, "a cut position's buckets were not counted");
        drop(cut);
        // positions of other tables past the thread's bound push the oldest out, whatever its table
        for table in 3..15 {
            positions.keep(Saved::new(table, 1, 1, 0, u64::MAX, vec![0; 1 << 17], 0));
            assert!(saved_bytes() - before <= SAVED_KEYS_BYTES + (1 << 20));
        }
        assert!(positions.len() <= SAVED_KEYS_BYTES >> 20);
        assert!(positions.take(1, 1, 2, 0, u64::MAX).is_none(), "the oldest table's position outlived the bound");
        // and nothing is counted once they are dropped
        drop(positions);
        assert_eq!(saved_bytes(), before);
    }
}
