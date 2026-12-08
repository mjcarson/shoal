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
    /// # Arguments
    ///
    /// * `ids` - The identities kept
    #[must_use]
    pub fn narrowed(&self, ids: &[u64]) -> Self {
        // the identities kept, searched rather than scanned once there are a few
        let mut kept: Vec<u64> = ids.to_vec();
        kept.sort_unstable();
        kept.dedup();
        let mut narrowed = KeyEncodings::default();
        for at in 0..self.ids.len() {
            // a name of an identity kept, where it lies whole
            if let (Some(id), Some(name)) = (self.ids.get(at), self.name(at)) {
                if kept.binary_search(id).is_ok() {
                    narrowed.push(*id, name);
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
