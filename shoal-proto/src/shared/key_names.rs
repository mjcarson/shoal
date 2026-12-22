//! What every table's queries name their keys by beside their identities
//! ([item 441](../../../docs/src/appendix/resolved/key-named-beside-its-identity.md),
//! [item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md))
//!
//! A partition's identity is a 64-bit hash of its key: a declared table's keeps its placement's tablet over
//! the low bits of its whole key's hash ([`ordered_identity`](super::order::ordered_identity)), and every
//! other table's is its whole key's hash. Either way two keys can share an identity, so a get, an exists,
//! an update or a delete names its key beside its identity by the bytes [`KeyNaming`] writes for it, and a
//! node answers or changes a partition only where its live row is the key the query named; an insert of
//! another key's row into a partition with a live row is refused `KeyCollision`.
//!
//! A declared table names a key by its order encoding, its tablet's two bytes then its placement and order
//! fields'. Every other table names it by each partition field's [`OrderedKey`](super::traits::OrderedKey)
//! encoding in declaration order. Either encoding is exact and is written alike from a key's values, from
//! its row, and from its row where it lies archived.
//!
//! # Invariants
//!
//! **Names are kept by identity, never by a query's position**: a get's keys are deduplicated by
//! identity before a table reads them, so a get naming two colliding keys reads their partition once and
//! answers with its row if either name is its key.
//!
//! **A name is the bytes [`KeyNaming::key_name`] writes for its row**, so a row is held to it by one
//! comparison.
//!
//! **A malformed value names nothing and never panics**: every read of a name is checked against the
//! buffers it lies in, and [`KeyEncodings::covers`] says whether a value holds together at all.
//!
//! **An intent logged before item 453 keeps its bytes**: a table's plain intents carry
//! [`KeyNamesSupport`], `()` for a table that declares no order, and a cluster logs the names of every other
//! table only in the named intents it proposes once wire 26 is activated.

use std::fmt::Debug;

use rkyv::de::Pool;
use rkyv::rancor::Strategy;
use rkyv::{Archive, Deserialize, Serialize};

use super::traits::{PartitionKeySupport, RkyvSupport};

/// How a table names its keys beside their identities: the same bytes from a key's values, from its row,
/// and from its row where it lies archived
///
/// Derived for every table. A declared table writes its key's order encoding; every other table writes
/// each partition field's [`OrderedKey`](super::traits::OrderedKey) encoding in declaration order, so every
/// partition field of a table must be one.
pub trait KeyNaming: PartitionKeySupport {
    /// Write the name of a key from its values, the buffer emptied first
    ///
    /// # Arguments
    ///
    /// * `values` - The key's values
    /// * `id` - The key's identity
    /// * `out` - Where its name is written
    fn encode_key(values: &Self::PartitionKey, id: u64, out: &mut Vec<u8>);

    /// Write the name of this row's key, the buffer emptied first
    ///
    /// # Arguments
    ///
    /// * `id` - The row's partition's identity
    /// * `out` - Where its name is written
    fn key_name(&self, id: u64, out: &mut Vec<u8>);

    /// Write the name of a row's key where the row lies archived, the same bytes its row writes, the buffer
    /// emptied first
    ///
    /// # Arguments
    ///
    /// * `row` - The archived row
    /// * `id` - The row's partition's identity
    /// * `out` - Where its name is written
    fn key_name_archived(row: &<Self as Archive>::Archived, id: u64, out: &mut Vec<u8>);
}

/// What a table's plain intents name their keys by: nothing for a table that declares no order, whose plain
/// intents keep the bytes they had before item 453, and its keys' order encodings for one that does
pub trait KeyNamesSupport:
    RkyvSupport<
        Archived: for<'a> rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        > + rkyv::Deserialize<Self, Strategy<Pool, rkyv::rancor::Error>>,
    > + Debug
    + Clone
    + Default
    + PartialEq
{
    /// The names a plain intent carries of the names its query carried
    ///
    /// # Arguments
    ///
    /// * `names` - The query's names
    fn from_query(names: &KeyEncodings) -> Self;

    /// The names a plain intent's row is judged by, none where a plain intent names nothing
    fn judged(&self) -> Option<&KeyEncodings>;
}

/// The names of one key, as an exists, an update or a delete carries them
///
/// # Arguments
///
/// * `values` - The key's values
/// * `id` - The key's identity
#[must_use]
pub fn name_key<R: KeyNaming>(values: &<R as PartitionKeySupport>::PartitionKey, id: u64) -> KeyEncodings {
    // the key's name written in a buffer the thread keeps, then kept beside its identity
    super::order::with_scratch(|key| {
        R::encode_key(values, id, key);
        KeyEncodings::one(id, key)
    })
}

/// The names of every key a get names, each beside its identity, in order
///
/// # Arguments
///
/// * `keys` - Each key's values and its identity
#[must_use]
pub fn name_keys<'a, R>(keys: impl IntoIterator<Item = (&'a <R as PartitionKeySupport>::PartitionKey, u64)>) -> KeyEncodings
where
    R: KeyNaming,
    <R as PartitionKeySupport>::PartitionKey: 'a,
{
    // every key's name written in a buffer the thread keeps, pushed beside its identity
    let mut names = KeyEncodings::default();
    super::order::with_scratch(|key| {
        for (values, id) in keys {
            R::encode_key(values, id, key);
            names.push(id, key);
        }
    });
    // then put in order, each exact repeat dropped
    names.in_order()
}

/// A table that declares no order logs no names in its plain intents, which keep the bytes they had
impl KeyNamesSupport for () {
    /// Nothing, whatever the query named
    ///
    /// # Arguments
    ///
    /// * `names` - The query's names
    fn from_query(names: &KeyEncodings) -> Self {
        let _ = names;
    }

    /// A plain intent of a table that declares no order is judged by nothing
    fn judged(&self) -> Option<&KeyEncodings> {
        None
    }
}

/// The order encodings a declared table's query names its keys by, each beside its identity
///
/// Three flat buffers, so a get of many keys allocates three times: the identities, sorted, each
/// name's end in the bytes, and the bytes. Built by [`KeyEncodings::push`] and then
/// [`KeyEncodings::in_order`], which sorts the names and drops exact repeats.
#[derive(Debug, Clone, Default, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct KeyEncodings {
    /// Each name's identity, ascending once finished
    ids: Vec<u64>,
    /// Where each name ends in `bytes`, so each begins where the one before it ends
    ends: Vec<u32>,
    /// Every name's encoding, one after another
    bytes: Vec<u8>,
}

impl RkyvSupport for KeyEncodings {}

impl KeyEncodings {
    /// Names of one key, as a write's names are
    ///
    /// # Arguments
    ///
    /// * `id` - The key's identity
    /// * `key` - The key's order encoding
    #[must_use]
    pub fn one(id: u64, key: &[u8]) -> Self {
        // a single name is already in order
        let mut names = KeyEncodings::default();
        names.push(id, key);
        names
    }

    /// Add the name of a key, which [`KeyEncodings::in_order`] puts in order with the rest
    ///
    /// # Arguments
    ///
    /// * `id` - The key's identity
    /// * `key` - The key's order encoding
    pub fn push(&mut self, id: u64, key: &[u8]) {
        // the encoding after the ones before it, and where it ends
        self.bytes.extend_from_slice(key);
        // a query's names fit its frame, which a u32 counts, so a longer one is cut to name nothing
        let end = u32::try_from(self.bytes.len()).unwrap_or(u32::MAX);
        self.ids.push(id);
        self.ends.push(end);
    }

    /// Put every name in order of its identity and its bytes, each exact repeat dropped
    #[must_use]
    pub fn in_order(self) -> Self {
        // names already in order with no repeat are left as they are, which a single key's always are
        let ordered = (1..self.ids.len()).all(|at| match (self.name(at - 1), self.name(at)) {
            (Some(before), Some(after)) => (self.ids[at - 1], before) < (self.ids[at], after),
            _ => false,
        });
        if ordered {
            return self;
        }
        // every name that holds together, sorted and deduplicated
        let mut names: Vec<(u64, &[u8])> = (0..self.ids.len())
            .filter_map(|at| Some((*self.ids.get(at)?, self.name(at)?)))
            .collect();
        names.sort_unstable();
        names.dedup();
        // written again into buffers of their own
        let mut sorted = KeyEncodings {
            ids: Vec::with_capacity(names.len()),
            ends: Vec::with_capacity(names.len()),
            bytes: Vec::with_capacity(self.bytes.len()),
        };
        for (id, key) in names {
            sorted.push(id, key);
        }
        sorted
    }

    /// How many names there are
    #[must_use]
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    /// Whether there are none
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// The bytes of a name, none if they do not lie within the buffers
    ///
    /// # Arguments
    ///
    /// * `at` - The name's place
    fn name(&self, at: usize) -> Option<&[u8]> {
        // it begins where the one before it ends, the first at the start
        let start = match at.checked_sub(1) {
            Some(before) => *self.ends.get(before)? as usize,
            None => 0,
        };
        let end = *self.ends.get(at)? as usize;
        self.bytes.get(start..end)
    }

    /// Whether the buffers hold together: a name an identity, ends ascending to the last byte, and the
    /// identities ascending
    fn holds_together(&self) -> bool {
        // one end an identity, the last at the last byte
        if self.ends.len() != self.ids.len() {
            return false;
        }
        if self.ends.last().map_or(0, |end| *end as usize) != self.bytes.len() {
            return false;
        }
        // no name ends before the one before it, and no identity comes before the one before it
        self.ends.windows(2).all(|pair| pair[0] <= pair[1]) && self.ids.windows(2).all(|pair| pair[0] <= pair[1])
    }
}

impl KeyEncodings {
    /// Whether these names hold together and name a key of every identity a query names
    ///
    /// # Arguments
    ///
    /// * `ids` - The identities a query names its partitions by
    #[must_use]
    pub fn covers(&self, ids: &[u64]) -> bool {
        // a value that does not hold together covers nothing, and a sorted one is searched
        self.holds_together() && ids.iter().all(|id| self.ids.binary_search(id).is_ok())
    }

    /// The most bytes any name holds, past every bound for one that does not lie in its buffers
    #[must_use]
    pub fn longest(&self) -> usize {
        // every name's length, a name that does not lie in the buffers past every bound
        (0..self.ids.len())
            .map(|at| self.name(at).map_or(usize::MAX, <[u8]>::len))
            .max()
            .unwrap_or(0)
    }

    /// Only the names of some identities, in the order they were kept
    ///
    /// Names that hold together are in order of their identities, as [`KeyEncodings::in_order`] leaves them
    /// and as [`KeyEncodings::covers`] requires, so each identity kept is found by a search forward from the
    /// last and only its own names are read: narrowing n names to k identities looks at about k log(n/k)
    /// identities and reads the k identities' names. A table parks each partition a get reads from disk as a
    /// get of that partition alone, narrowed to its one identity, which once read every name of the get for
    /// each: a get of 1,000 archived partitions read a million names, 40 µs a partition in a debug build and
    /// 1.2 µs in release
    /// ([O226](../../../docs/src/appendix/optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release)).
    ///
    /// Names whose identities are out of order cover nothing; narrowed, they keep only the names a search of
    /// them finds, each a name they held, so a narrowing never names a key its query did not.
    ///
    /// # Arguments
    ///
    /// * `ids` - The identities kept
    #[must_use]
    pub fn narrowed(&self, ids: &[u64]) -> Self {
        // the identities kept, in order once each: borrowed where they are already, as a parked get's one is
        let sorted: Vec<u64>;
        let kept: &[u64] = if ids.windows(2).all(|pair| pair[0] < pair[1]) {
            ids
        } else {
            let mut owned = ids.to_vec();
            owned.sort_unstable();
            owned.dedup();
            sorted = owned;
            &sorted
        };
        // each kept identity's run of names, found by a search forward from the run before it, so a few kept
        // are a search each and every one kept, as a get split to one shard keeps, one walk of the names
        let runs = || {
            let mut from = 0;
            kept.iter().map(move |id| {
                let first = from + gallop(&self.ids[from..], |named| named < id);
                let last = first + self.ids[first..].iter().take_while(|named| *named == id).count();
                from = last;
                (*id, first..last)
            })
        };
        // the bytes a run of names spans, from where the name before it ends to where its last ends, and
        // never more than the buffer holds whatever the ends say
        let span = |run: std::ops::Range<usize>| -> usize {
            // where the name at a place ends, and nothing before the first
            let end_of = |at: Option<usize>| at.and_then(|at| self.ends.get(at)).map_or(0, |end| *end as usize);
            if run.is_empty() {
                return 0;
            }
            let (start, end) = (end_of(run.start.checked_sub(1)), end_of(Some(run.end - 1)));
            end.saturating_sub(start).min(self.bytes.len())
        };
        // the buffers sized for every kept name, so each is allocated once
        let (count, spanned) = runs().fold((0, 0), |(count, spanned), (_, run)| {
            (count + run.len(), spanned + span(run))
        });
        let mut narrowed = KeyEncodings {
            ids: Vec::with_capacity(count),
            ends: Vec::with_capacity(count),
            bytes: Vec::with_capacity(spanned.min(self.bytes.len())),
        };
        for (id, run) in runs() {
            for at in run {
                // a name of an identity kept, where it lies whole
                #[cfg(test)]
                tests::NAMES_READ.with(|read| read.set(read.get() + 1));
                if let Some(name) = self.name(at) {
                    narrowed.push(id, name);
                }
            }
        }
        narrowed
    }

    /// Whether a live row of an identity is a key these names name
    ///
    /// # Arguments
    ///
    /// * `id` - The row's partition's identity
    /// * `key` - The name of the row's key
    #[must_use]
    pub fn names(&self, id: u64, key: &[u8]) -> bool {
        // the first name of this identity, then every one after it of the same identity
        let first = self.ids.partition_point(|named| *named < id);
        (first..self.ids.len())
            .take_while(|at| self.ids.get(*at) == Some(&id))
            .any(|at| self.name(at) == Some(key))
    }
}

/// Where a predicate that holds for a prefix of a slice stops holding, found by steps doubling from its start
/// and a search of the last step, so a place near the start costs a few looks and one far a search (O226)
///
/// A slice the predicate holds for in no prefix still gets a place within it, never a panic.
///
/// # Arguments
///
/// * `slice` - The slice searched
/// * `holds` - Holds for every element before the place and for none after it
fn gallop<T>(slice: &[T], holds: impl Fn(&T) -> bool) -> usize {
    // the first step whose last element the predicate fails at, doubling, and the step before it
    let (mut low, mut step) = (0, 1);
    while step <= slice.len() && holds(&slice[step - 1]) {
        low = step;
        step *= 2;
    }
    // the place lies after low and at most at the step's end
    let high = step.min(slice.len());
    low + slice[low..high].partition_point(|element| holds(element))
}

/// A declared table's plain intents carry its keys' names, as they have since item 441
impl KeyNamesSupport for KeyEncodings {
    /// The query's names, as they are
    ///
    /// # Arguments
    ///
    /// * `names` - The query's names
    fn from_query(names: &KeyEncodings) -> Self {
        names.clone()
    }

    /// A declared table's plain intent is judged by the names it carries
    fn judged(&self) -> Option<&KeyEncodings> {
        Some(self)
    }
}

#[cfg(test)]
mod tests {
    use super::{KeyEncodings, KeyNamesSupport};
    use std::cell::Cell;

    thread_local! {
        /// How many names this thread's narrowings have read, so a test can count a narrowing's work (O226)
        pub(super) static NAMES_READ: Cell<usize> = const { Cell::new(0) };
    }

    /// The names a narrowing reads, from nothing
    ///
    /// # Arguments
    ///
    /// * `narrowing` - The narrowing counted
    fn names_read<T>(narrowing: impl FnOnce() -> T) -> (T, usize) {
        // counted from nothing, on this thread
        NAMES_READ.with(|read| read.set(0));
        let narrowed = narrowing();
        (narrowed, NAMES_READ.with(Cell::get))
    }

    /// Names are put in order of their identities and bytes, each exact repeat dropped, and a row is
    /// named by any name of its identity, whichever came first
    #[test]
    fn names_are_kept_by_identity_whatever_order_they_came_in() {
        // two colliding keys of identity 7 named in either order, a repeat, and another identity
        let mut names = KeyEncodings::default();
        names.push(9, b"\x00\x01nine");
        names.push(7, b"\x00\x01second");
        names.push(7, b"\x00\x01first");
        names.push(9, b"\x00\x01nine");
        let names = names.in_order();
        assert_eq!(names.len(), 3);
        assert!(names.covers(&[7, 9]));
        assert!(names.names(7, b"\x00\x01first") && names.names(7, b"\x00\x01second"));
        assert!(names.names(9, b"\x00\x01nine"));
        // another key of a named identity, and a name of another identity, are not named
        assert!(!names.names(7, b"\x00\x01third"));
        assert!(!names.names(9, b"\x00\x01first"));
        assert!(!names.names(8, b"\x00\x01first"));
        assert!(!names.covers(&[7, 8]));
        // one key's names are in order already
        let one = KeyEncodings::one(7, b"\x00\x01first");
        assert!(one.covers(&[7]) && one.names(7, b"\x00\x01first"));
    }

    /// A query narrowed to some identities keeps every name of each, colliding names included
    #[test]
    fn narrowing_keeps_every_name_of_the_identities_kept() {
        let mut names = KeyEncodings::default();
        for (id, key) in [(3, &b"\x00\x00c"[..]), (7, b"\x00\x01a"), (7, b"\x00\x01b"), (9, b"\x00\x02n")] {
            names.push(id, key);
        }
        let names = names.in_order();
        let narrowed = names.narrowed(&[9, 7]);
        assert_eq!(narrowed.len(), 3);
        assert!(narrowed.covers(&[7, 9]) && !narrowed.covers(&[3]));
        assert!(narrowed.names(7, b"\x00\x01a") && narrowed.names(7, b"\x00\x01b"));
        assert!(narrowed.names(9, b"\x00\x02n") && !narrowed.names(3, b"\x00\x00c"));
        // and narrowed to nothing, nothing
        assert!(names.narrowed(&[]).is_empty());
    }

    /// Narrowing reads only the names of the identities kept, each found by a search, never every name: a
    /// get of 1,000 archived partitions, narrowed to each of its identities in turn as it parked them, read a
    /// million names (O226)
    #[test]
    fn narrowing_reads_only_the_names_of_the_identities_kept() {
        // ten thousand keys' names, one an identity, and a second key colliding at 5,000
        let mut names = KeyEncodings::default();
        for id in 0..10_000u64 {
            names.push(id, &id.to_be_bytes());
        }
        names.push(5_000, b"\x00\x01other");
        let names = names.in_order();
        // narrowed to one identity, as a parked get is, it reads that identity's two names alone
        let (one, read) = names_read(|| names.narrowed(&[5_000]));
        assert_eq!(read, 2, "narrowing to one identity read {read} names");
        assert_eq!(one.len(), 2);
        assert!(one.covers(&[5_000]));
        assert!(one.names(5_000, &5_000u64.to_be_bytes()) && one.names(5_000, b"\x00\x01other"));
        // narrowed to a shard's share, asked out of order with a repeat and an identity no name has, it reads
        // the three kept names alone
        let (share, read) = names_read(|| names.narrowed(&[9_999, 3, 12_000, 3, 7]));
        assert_eq!(read, 3, "narrowing to three identities read {read} names");
        assert!(share.covers(&[3, 7, 9_999]) && !share.covers(&[12_000]) && !share.covers(&[5_000]));
        // narrowed to every identity, as a get split to one shard is, it reads every name once
        let every: Vec<u64> = (0..10_000).rev().collect();
        let (all, read) = names_read(|| names.narrowed(&every));
        assert_eq!(read, 10_001, "narrowing to every identity read {read} names");
        assert_eq!(all, names);
    }

    /// A gallop finds where a prefix ends wherever it ends, and a place within any slice
    #[test]
    fn a_gallop_finds_where_a_prefix_ends() {
        // every length to a few doubling steps, and every place in it
        for len in 0..40usize {
            let slice: Vec<usize> = (0..len).collect();
            for place in 0..=len {
                assert_eq!(super::gallop(&slice, |element| *element < place), place, "{place} of {len}");
            }
        }
        // a slice out of order gets a place within it
        assert!(super::gallop(&[5, 1, 9, 0], |element| *element < 4) <= 4);
    }

    /// Narrowing names that hold together keeps exactly what a scan of every name kept, as narrowing did
    /// before O226, whatever identities collide and whichever are asked for
    #[test]
    fn narrowing_keeps_what_a_scan_of_every_name_kept() {
        // the scan narrowing was before O226: every name, in the order it lies, kept where its identity is
        let scanned = |names: &KeyEncodings, ids: &[u64]| {
            let mut narrowed = KeyEncodings::default();
            for at in 0..names.ids.len() {
                if let (Some(id), Some(name)) = (names.ids.get(at), names.name(at)) {
                    if ids.contains(id) {
                        narrowed.push(*id, name);
                    }
                }
            }
            narrowed
        };
        // names of a few identities, often colliding, some empty, from a fixed generator so a failure repeats
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            state >> 33
        };
        for _ in 0..500 {
            let mut names = KeyEncodings::default();
            for _ in 0..next() % 64 {
                let id = next() % 32;
                let key: Vec<u8> = (0..next() % 4).map(|_| (next() % 3) as u8).collect();
                names.push(id, &key);
            }
            let names = names.in_order();
            // identities asked for in any order, repeats and identities no name has among them
            let kept: Vec<u64> = (0..next() % 10).map(|_| next() % 40).collect();
            assert_eq!(names.narrowed(&kept), scanned(&names, &kept), "{names:?} narrowed to {kept:?}");
        }
    }

    /// Names whose buffers do not hold together cover nothing and name nothing, and never panic
    #[test]
    fn names_that_do_not_hold_together_name_nothing() {
        // an end past the bytes, ends out of order, an end missing, and identities out of order
        let broken = [
            KeyEncodings { ids: vec![7], ends: vec![9], bytes: b"\x00\x01a".to_vec() },
            KeyEncodings { ids: vec![7, 8], ends: vec![3, 1], bytes: b"\x00\x01a".to_vec() },
            KeyEncodings { ids: vec![7, 8], ends: vec![3], bytes: b"\x00\x01a".to_vec() },
            KeyEncodings { ids: vec![8, 7], ends: vec![2, 3], bytes: b"\x00\x01a".to_vec() },
        ];
        for names in &broken {
            assert!(!names.covers(&[7]), "{names:?} covers nothing");
            // a read never panics, whatever it answers
            let _ = names.names(7, b"\x00\x01a");
            let _ = names.narrowed(&[7, 8]);
            let _ = names.longest();
            let _ = names.clone().in_order();
        }
        // the first has a name no buffer holds whole, which is past every bound
        assert_eq!(broken[0].longest(), usize::MAX);
        // and a name's length is its bytes'
        assert_eq!(KeyEncodings::one(7, &[1; 40]).longest(), 40);
    }

    /// An undeclared table's plain intents carry no names, archived in no bytes at all, so they are what they
    /// were before item 453; a declared table's carry its query's names and are judged by them
    #[test]
    fn a_plain_intents_names_are_its_tables_own() {
        let names = KeyEncodings::one(7, b"\x00\x01first");
        // an undeclared table's are nothing, and judge nothing
        let () = <() as KeyNamesSupport>::from_query(&names);
        assert!(().judged().is_none());
        assert_eq!(std::mem::size_of::<<() as rkyv::Archive>::Archived>(), 0);
        // a declared table's are the query's own
        let kept = <KeyEncodings as KeyNamesSupport>::from_query(&names);
        assert_eq!(kept.judged(), Some(&names));
    }
}
