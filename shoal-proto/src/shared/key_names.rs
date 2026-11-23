//! What a declared table's queries name their keys by beside their identities
//! ([item 441](../../../docs/src/appendix/resolved/key-named-beside-its-identity.md))
//!
//! A table that declares an order gives a partition the identity of its placement's tablet over the low
//! bits of its whole key's hash ([`ordered_identity`](super::order::ordered_identity)), so two keys of one
//! tablet can share an identity, and an insert of the second is refused `KeyCollision`. A get, an exists,
//! an update or a delete names its partition by that identity, so each also names its key by the bytes
//! the key's index entry is kept by, its order encoding: a node then answers or changes a partition only
//! where its live row is the key the query named. An undeclared table names nothing, in a type of no
//! size, so its queries' and its intents' bytes are what they were.
//!
//! # Invariants
//!
//! **Names are kept by identity, never by a query's position**: a get's keys are deduplicated by
//! identity before a table reads them, so a get naming two colliding keys reads their partition once and
//! answers with its row if either name is its key.
//!
//! **A name is the bytes [`ShoalUnsortedTable::order_key`](super::traits::ShoalUnsortedTable::order_key)
//! writes for its row**, its tablet's two bytes first, so a row is held to it by one comparison.
//!
//! **A malformed value names nothing and never panics**: every read of a name is checked against the
//! buffers it lies in, and [`KeyNamesSupport::covers`] says whether a value holds together at all.

use std::fmt::Debug;

use rkyv::de::Pool;
use rkyv::rancor::Strategy;
use rkyv::{Archive, Deserialize, Serialize};

use super::traits::{PartitionKeySupport, RkyvSupport, ShoalUnsortedTable};

/// What a query names its keys by beside their identities: nothing for a table that declares no order,
/// and its keys' order encodings for one that does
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
    /// Whether these names hold together and name a key of every one of these identities
    ///
    /// # Arguments
    ///
    /// * `ids` - The identities a query names its partitions by
    fn covers(&self, ids: &[u64]) -> bool;

    /// The most bytes any name holds, past every bound for one that does not lie in its buffers
    fn longest(&self) -> usize;

    /// Only the names of some identities, for a query narrowed to them
    ///
    /// # Arguments
    ///
    /// * `ids` - The identities kept
    #[must_use]
    fn narrowed(&self, ids: &[u64]) -> Self;

    /// Whether a live row of an identity is a key these names name
    ///
    /// # Arguments
    ///
    /// * `id` - The row's partition's identity
    /// * `key` - The row's key's order encoding
    fn names(&self, id: u64, key: &[u8]) -> bool;

    /// These names put in order once every key is named, as a query carries them
    #[must_use]
    fn finish(self) -> Self;
}

/// The names of one key, as an exists, an update or a delete carries them
///
/// # Arguments
///
/// * `values` - The key's values
/// * `id` - The key's identity
#[must_use]
pub fn name_key<R: ShoalUnsortedTable>(values: &<R as PartitionKeySupport>::PartitionKey, id: u64) -> R::KeyNames {
    // a table that declares no order names nothing, decided at compile time
    let mut names = R::KeyNames::default();
    if R::DECLARED_ORDER {
        R::name_key(values, id, &mut names);
    }
    names.finish()
}

/// The names of every key a get names, each beside its identity, in order
///
/// # Arguments
///
/// * `keys` - Each key's values and its identity
#[must_use]
pub fn name_keys<'a, R>(
    keys: impl IntoIterator<Item = (&'a <R as PartitionKeySupport>::PartitionKey, u64)>,
) -> R::KeyNames
where
    R: ShoalUnsortedTable,
    <R as PartitionKeySupport>::PartitionKey: 'a,
{
    // a table that declares no order names nothing, and walks no key to say so
    let mut names = R::KeyNames::default();
    if R::DECLARED_ORDER {
        for (values, id) in keys {
            R::name_key(values, id, &mut names);
        }
    }
    names.finish()
}

/// A table that declares no order names nothing, and every row is the key its identity names
impl KeyNamesSupport for () {
    /// Nothing to hold together, and every identity is its own key
    ///
    /// # Arguments
    ///
    /// * `ids` - The identities a query names its partitions by
    fn covers(&self, ids: &[u64]) -> bool {
        let _ = ids;
        true
    }

    /// No name, so none of any length
    fn longest(&self) -> usize {
        0
    }

    /// Nothing to narrow
    ///
    /// # Arguments
    ///
    /// * `ids` - The identities kept
    fn narrowed(&self, ids: &[u64]) -> Self {
        let _ = ids;
    }

    /// Every row is the key its identity names
    ///
    /// # Arguments
    ///
    /// * `id` - The row's partition's identity
    /// * `key` - The row's key's order encoding
    fn names(&self, id: u64, key: &[u8]) -> bool {
        let _ = (id, key);
        true
    }

    /// Nothing to put in order
    fn finish(self) -> Self {}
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

impl KeyNamesSupport for KeyEncodings {
    /// Whether these names hold together and name a key of every identity a query names
    ///
    /// # Arguments
    ///
    /// * `ids` - The identities a query names its partitions by
    fn covers(&self, ids: &[u64]) -> bool {
        // a value that does not hold together covers nothing, and a sorted one is searched
        self.holds_together() && ids.iter().all(|id| self.ids.binary_search(id).is_ok())
    }

    /// The most bytes any name holds, past every bound for one that does not lie in its buffers
    fn longest(&self) -> usize {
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
    fn narrowed(&self, ids: &[u64]) -> Self {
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
    /// * `key` - The row's key's order encoding
    fn names(&self, id: u64, key: &[u8]) -> bool {
        // the first name of this identity, then every one after it of the same identity
        let first = self.ids.partition_point(|named| *named < id);
        (first..self.ids.len())
            .take_while(|at| self.ids.get(*at) == Some(&id))
            .any(|at| self.name(at) == Some(key))
    }

    /// Every name in order of its identity and its bytes, each exact repeat dropped
    fn finish(self) -> Self {
        self.in_order()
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

    /// An undeclared table's names are nothing: they cover, name and narrow everything, and archive to
    /// no bytes at all
    #[test]
    fn an_undeclared_tables_names_are_nothing() {
        assert!(().covers(&[1, 2]) && ().longest() == 0 && ().names(1, b"anything"));
        assert_eq!(std::mem::size_of::<<() as rkyv::Archive>::Archived>(), 0);
    }
}
