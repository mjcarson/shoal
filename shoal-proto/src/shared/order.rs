//! A declared order: where its partitions live and what its index's entries hold
//! ([F163](../../../docs/src/features/declared-order.md))
//!
//! A table that declares an order names placement fields, which choose its partitions' tablets, and
//! order fields, which order one placement value's partitions in each tablet's order index
//! ([W8](../../../docs/src/future-work/scans/declared-order.md)). This module is what both peers
//! agree about it: a partition's identity, the bytes of an index entry and their bounds, and the
//! [`OrderedTable`] a declared table's derive implements.
//!
//! # Invariants
//!
//! **A declared table's identity is its placement's tablet over its whole key's hash**: the top
//! [`TABLET_BITS`] of the placement fields' hash, and below them the whole key's, so every partition
//! of one placement value (and one spread bucket) is in one tablet, and a get, an insert or a delete
//! still routes by one key. A client and a node compute it with the same derived code. Two keys of one
//! tablet may share it, so every query of a declared table names its key's encoding beside it
//! ([`key_names`](super::key_names), item 441).
//!
//! **An entry's encoding is its tablet's two bytes, then its placement fields', then its order
//! fields'**, at most [`MAX_ORDER_KEY`] bytes, so one tablet's entries lie together in a shard's
//! index and one placement value's together in its tablet.

use std::cell::RefCell;
use std::fmt::Debug;

use super::placement::{tablet_of, TABLET_BITS, TABLET_COUNT};
use super::traits::ordered_key::OrderedKeyError;
use super::traits::ShoalUnsortedTable;

/// The most bytes of an entry's order encoding: the order index's key bound, and a scan cursor
/// position's, so an encoding always fits where a page carries one
pub const MAX_ORDER_KEY: usize = 1024;

/// The most bytes of an entry's covered fields
pub const MAX_ORDER_COVER: usize = 255;

/// The most bytes of a bound an ordered page names: an encoding, or the least bound past one, which
/// is the encoding and a zero byte
pub const MAX_ORDER_BOUND: usize = MAX_ORDER_KEY + 1;

/// The most tablets a spread scatters one placement value over: every tablet
pub const MAX_SPREAD: u32 = TABLET_COUNT as u32;

/// The bytes of an encoding's tablet, at its head
pub const ORDER_TABLET_BYTES: usize = 2;

/// The version of a declared table's queries' and intents' archived bytes, moved by hand and mixed into
/// a declared row's fingerprint after its spread
///
/// A declared table's queries name their keys beside their identities, which an undeclared table's do
/// not, so their archived bytes are a declared table's own. Moving this moves every declared table's
/// fingerprint and nothing else, so a client, a peer, a committed schema or a backup from a build that
/// archives them otherwise is refused by name rather than misread. **Move it with any change to what a
/// declared table's queries or intents archive as** ([item 441](../../../docs/src/appendix/resolved/key-named-beside-its-identity.md)).
pub const DECLARED_LAYOUT_VERSION: u64 = 1;

/// The bits of a partition's identity below its tablet's
const LOW_BITS: u64 = u64::MAX >> TABLET_BITS;

/// The seed a spread's bucket is hashed with, apart from every other hash of an encoding
const SPREAD_SEED: i64 = 0x0163_5b2e_ad00;

/// Why a row of a declared order could not be given its entry
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderEntryError {
    /// Its order encoding is past [`MAX_ORDER_KEY`] bytes, this many
    KeyTooLong(usize),
    /// Its covered fields are past [`MAX_ORDER_COVER`] bytes, this many
    CoverTooLong(usize),
    /// A query of a declared table names some key it reads or writes by no order encoding, or names its
    /// keys in buffers that do not hold together ([item 441](../../../docs/src/appendix/resolved/key-named-beside-its-identity.md))
    KeyUnnamed,
}

impl std::fmt::Display for OrderEntryError {
    /// Say which bound the entry passed, and by how much
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OrderEntryError::KeyTooLong(bytes) => write!(
                f,
                "a row's order encoding is {bytes} bytes, past the {MAX_ORDER_KEY} a declared order keeps"
            ),
            OrderEntryError::CoverTooLong(bytes) => write!(
                f,
                "a row's covered fields are {bytes} bytes, past the {MAX_ORDER_COVER} an entry covers"
            ),
            OrderEntryError::KeyUnnamed => write!(
                f,
                "a query of a table that declares an order names a key by no order encoding beside its identity"
            ),
        }
    }
}

impl std::error::Error for OrderEntryError {}

/// The identity of a partition of a declared order: its placement hash's tablet over its whole key's
/// hash
///
/// # Arguments
///
/// * `placement` - The hash of its placement fields, and its bucket under a spread
/// * `whole` - The hash of its whole key, as an undeclared table's identity is
#[must_use]
pub const fn ordered_identity(placement: u64, whole: u64) -> u64 {
    // the tablet's bits from the placement, the rest from the whole key
    (placement & !LOW_BITS) | (whole & LOW_BITS)
}

/// The bucket a spread puts a partition in, from its order fields' encoding
///
/// A spread of one puts everything in bucket zero, and its placement hash leaves the bucket out.
///
/// # Arguments
///
/// * `order` - The order fields' encoding, without the tablet's bytes or the placement's
/// * `spread` - The table's spread, a power of two
#[must_use]
pub fn spread_bucket(order: &[u8], spread: u32) -> u32 {
    // one bucket needs no hash
    if spread <= 1 {
        return 0;
    }
    // the low bits of the encoding's hash, the spread being a power of two
    #[allow(clippy::cast_possible_truncation)]
    let hash = gxhash::gxhash64(order, SPREAD_SEED) as u32;
    hash & (spread - 1)
}

/// Write an encoding's tablet at its head
///
/// # Arguments
///
/// * `id` - The partition's identity, whose top bits are its tablet
/// * `out` - The encoding, emptied first
pub fn start_encoding(id: u64, out: &mut Vec<u8>) {
    // the tablet's two bytes, big-endian, so tablets order as their numbers
    out.clear();
    #[allow(clippy::cast_possible_truncation)]
    let tablet = tablet_of(id) as u16;
    out.extend_from_slice(&tablet.to_be_bytes());
}

/// The tablet an encoding names at its head
///
/// # Arguments
///
/// * `encoding` - The encoding
#[must_use]
pub fn tablet_of_encoding(encoding: &[u8]) -> Option<u16> {
    // two bytes, and a tablet there is
    let head: [u8; ORDER_TABLET_BYTES] = encoding.get(..ORDER_TABLET_BYTES)?.try_into().ok()?;
    let tablet = u16::from_be_bytes(head);
    (usize::from(tablet) < TABLET_COUNT).then_some(tablet)
}

/// The least bound past every encoding that begins with a prefix, none if no bound is
///
/// # Arguments
///
/// * `prefix` - The prefix
#[must_use]
pub fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    // the prefix with its trailing 0xff bytes taken off and its last byte raised by one
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last != 0xff {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// Run a closure with a buffer this thread keeps, so a key's encoding allocates nothing once warm
///
/// A closure that asks again from inside itself is given a fresh buffer rather than the kept one.
///
/// # Arguments
///
/// * `work` - What to do with the buffer, emptied first
pub fn with_scratch<T>(work: impl FnOnce(&mut Vec<u8>) -> T) -> T {
    thread_local! {
        /// The buffer kept for this thread's encodings
        static SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    }
    SCRATCH.with(|scratch| match scratch.try_borrow_mut() {
        // the kept buffer, emptied
        Ok(mut buffer) => {
            buffer.clear();
            work(&mut buffer)
        }
        // asked again from inside itself, so a buffer of its own
        Err(_) => work(&mut Vec::new()),
    })
}

/// A table that declares an order: its placement, order and entry types and their encodings, which
/// the table derive implements and a client's ordered scan reads by
pub trait OrderedTable: ShoalUnsortedTable {
    /// The placement fields, which an ordered scan names
    type Placement: Clone + Debug + PartialEq + Send + Sync + 'static;
    /// The order fields, which bound an ordered scan
    type Order: Clone + Debug + Send + Sync + 'static;
    /// What an ordered scan hands out by default: the placement, order and covered fields
    type Entry: Clone + Debug + Send + 'static;

    /// The table's spread, the tablets one placement value is scattered over
    const SPREAD: u32;

    /// The hash whose top bits are a placement value's tablet in a bucket
    ///
    /// # Arguments
    ///
    /// * `placement` - The placement value
    /// * `bucket` - The bucket, below the spread; left out of the hash at a spread of one
    fn placement_hash(placement: &Self::Placement, bucket: u32) -> u64;

    /// Append a placement value's encoding, as an entry holds it after its tablet's bytes
    ///
    /// # Arguments
    ///
    /// * `placement` - The placement value
    /// * `out` - The buffer to append to
    fn encode_placement(placement: &Self::Placement, out: &mut Vec<u8>);

    /// Append an order value's encoding, as an entry holds it after its placement's
    ///
    /// # Arguments
    ///
    /// * `order` - The order value
    /// * `out` - The buffer to append to
    fn encode_order(order: &Self::Order, out: &mut Vec<u8>);

    /// Read an entry back from its encoding, past its tablet's bytes, and its cover
    ///
    /// # Arguments
    ///
    /// * `encoding` - The encoding after its tablet's two bytes
    /// * `cover` - Its covered fields' bytes
    ///
    /// # Errors
    ///
    /// Bytes no entry of this table writes, every byte of each read.
    /// Bind an ordered SCAN's clauses to this table's fields: its placement value, and its order bounds
    /// where `FROM` or `TO` names any ([F169](../../../docs/src/features/shql-ordered-scan.md))
    ///
    /// # Arguments
    ///
    /// * `ordered` - The statement's clauses
    /// * `query` - The statement, for pointing at errors
    ///
    /// # Errors
    ///
    /// A clause naming another field, a field left out, or a value its field cannot hold.
    #[allow(clippy::type_complexity)]
    fn shql_bind(
        ordered: &crate::shared::queries::parser::ParsedOrdered,
        query: &str,
    ) -> Result<(Self::Placement, Option<Self::Order>, Option<Self::Order>), crate::client::ShqlParseError>;

    /// The headers an entry's values come under: its placement, order and covered fields (F169)
    fn entry_headers() -> Vec<&'static str>;

    /// An entry's values as text, each field as a row's are shown (F169)
    ///
    /// # Arguments
    ///
    /// * `entry` - The entry
    fn entry_values(entry: &Self::Entry) -> Vec<String>;

    fn decode_entry(encoding: &[u8], cover: &[u8]) -> Result<Self::Entry, OrderedKeyError>;

    /// An entry's placement value, which a client holds to the one it asked
    ///
    /// # Arguments
    ///
    /// * `entry` - The entry
    fn entry_placement(entry: &Self::Entry) -> Self::Placement;

    /// The tablets a placement value's partitions lie in, each once and ascending
    ///
    /// A spread's buckets may share a tablet, so there may be fewer than the spread.
    ///
    /// # Arguments
    ///
    /// * `placement` - The placement value
    fn placement_tablets(placement: &Self::Placement) -> Vec<u16> {
        // every bucket's tablet, each once
        let buckets = Self::SPREAD.max(1);
        #[allow(clippy::cast_possible_truncation)]
        let mut tablets: Vec<u16> = (0..buckets)
            .map(|bucket| tablet_of(Self::placement_hash(placement, bucket)) as u16)
            .collect();
        tablets.sort_unstable();
        tablets.dedup();
        tablets
    }
}

#[cfg(test)]
mod tests {
    use super::{ordered_identity, prefix_end, spread_bucket, tablet_of_encoding, start_encoding};
    use crate::shared::placement::tablet_of;

    /// A declared identity takes its tablet from its placement and the rest from its whole key
    #[test]
    fn an_identity_is_its_placements_tablet_over_its_whole_keys_bits() {
        // every bit of the tablet from the first hash, every other from the second
        let id = ordered_identity(u64::MAX, 0);
        assert_eq!(tablet_of(id), 4095);
        assert_eq!(id << 12, 0);
        let id = ordered_identity(0, u64::MAX);
        assert_eq!(tablet_of(id), 0);
        assert_eq!(id, u64::MAX >> 12);
        // and an encoding's head names that tablet back
        let mut encoding = Vec::new();
        start_encoding(ordered_identity(0xabc0_0000_0000_0000, 7), &mut encoding);
        assert_eq!(tablet_of_encoding(&encoding), Some(0xabc));
        assert_eq!(tablet_of_encoding(&[0x10, 0]), None);
    }

    /// A spread's bucket stays below the spread, and one bucket needs no hash
    #[test]
    fn a_spreads_bucket_is_below_its_spread() {
        assert_eq!(spread_bucket(b"anything", 1), 0);
        for spread in [2u32, 4, 64, 4096] {
            for day in 0u32..200 {
                assert!(spread_bucket(&day.to_be_bytes(), spread) < spread);
            }
        }
    }

    /// The end of a prefix is the least bound past every encoding it begins
    #[test]
    fn a_prefixs_end_is_past_every_encoding_it_begins() {
        assert_eq!(prefix_end(&[1, 2]), Some(vec![1, 3]));
        assert_eq!(prefix_end(&[1, 0xff, 0xff]), Some(vec![2]));
        assert_eq!(prefix_end(&[0xff]), None);
        // every encoding the prefix begins is below it, and the prefix's successor is not
        let end = prefix_end(&[7, 0xfe]).expect("an end");
        assert!([7u8, 0xfe, 0xff, 0xff].as_slice() < end.as_slice());
        assert!([7u8, 0xff].as_slice() >= end.as_slice());
    }
}
