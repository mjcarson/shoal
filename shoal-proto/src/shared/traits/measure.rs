//! What a value's archive measures, counted without writing it, the same on every copy that holds the
//! value ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
//!
//! An update is refused when the row it leaves would pass its node's row bound, and on a cluster every copy
//! has to decide that alike. rkyv's exact length is not certain to be the same on every copy: a hash map
//! archives its entries in the buckets its own hash places them in, but two entries whose probes meet take
//! their buckets in the order the map iterated them, which differs between processes, and the padding
//! before each entry's out-of-line bytes depends on where the bytes before it ended. So the count here
//! rounds every write up
//! to [`COUNT_ALIGN`] and keeps its position at a multiple of it, so rkyv never pads: the count is the sum
//! of the writes' rounded lengths, which no order of the writes moves. It is never under the archive's own
//! length while every alignment the value archives at is at most [`COUNT_ALIGN`]: before each write the
//! archive's position is at or under the count's, which is a multiple of the write's alignment, so the
//! archive pads to at most the count's position, and the write advances both by its length or more.

use rkyv::api::high::HighSerializer;
use rkyv::rancor::Error;
use rkyv::ser::allocator::ArenaHandle;
use rkyv::ser::{Positional, Writer};
use rkyv::Serialize;

/// The alignment every write's length is rounded up to: the largest any archived primitive has, a
/// `u128`'s or an `i128`'s
pub const COUNT_ALIGN: usize = 16;

/// A writer that keeps nothing and counts what an archive of the values written through it takes, every
/// write rounded up to [`COUNT_ALIGN`]
#[derive(Debug, Default, Clone, Copy)]
pub struct ArchiveCount {
    /// The bytes counted so far, always a multiple of [`COUNT_ALIGN`]
    pos: usize,
}

impl ArchiveCount {
    /// The bytes counted so far
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.pos
    }
}

impl Positional for ArchiveCount {
    /// The count so far, where rkyv takes the next write to land
    fn pos(&self) -> usize {
        self.pos
    }
}

impl<E> Writer<E> for ArchiveCount {
    /// Count a write's bytes rounded up to [`COUNT_ALIGN`], keeping none of them
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes rkyv would write
    fn write(&mut self, bytes: &[u8]) -> Result<(), E> {
        // the write's length rounded up, so the next one lands aligned and nothing is padded
        self.pos = self.pos.saturating_add(bytes.len().next_multiple_of(COUNT_ALIGN));
        Ok(())
    }
}

/// What a value's archive measures, at least its exact length and the same on every copy that holds it,
/// counted on this thread's arena with nothing written
///
/// A string's or a primitive slice's bytes are counted in one write, never copied, so this costs a pass
/// over the value's fields and containers, not its bytes.
///
/// # Arguments
///
/// * `value` - The value to measure
///
/// # Errors
///
/// A value whose archive cannot be written, as [`RkyvSupport::serialize`](super::RkyvSupport::serialize)
/// would refuse it.
pub fn archived_len<T>(value: &T) -> Result<usize, Error>
where
    T: for<'a> Serialize<HighSerializer<ArchiveCount, ArenaHandle<'a>, Error>>,
{
    // serialize into a writer that only counts, on the thread's arena as every archive here is made
    rkyv::api::high::to_bytes_in::<_, Error>(value, ArchiveCount::default()).map(|count| count.bytes())
}

#[cfg(test)]
mod tests {
    use super::{archived_len, COUNT_ALIGN};
    use std::collections::HashMap;

    /// A row of the shapes a table row is made of
    #[derive(Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    struct Shapes {
        /// A small number
        small: u8,
        /// A string past an archived string's inline bytes
        text: String,
        /// A slice of the most aligned primitive
        wide: Vec<u128>,
        /// Strings of every length, each out of line or inline
        many: Vec<String>,
        /// A hash map, archived in its iteration order
        map: HashMap<String, Vec<u64>>,
        /// An optional field
        maybe: Option<Vec<u8>>,
    }

    /// A row's measure is at least its archive's exact length, whatever order its hash map was filled in,
    /// and the same for every order ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    #[test]
    fn a_rows_measure_bounds_its_archive_whatever_its_order() {
        // entries of every length, so their out-of-line bytes end at every alignment
        let entries: Vec<(String, Vec<u64>)> =
            (0..64u64).map(|i| ("k".repeat(i as usize + 1), (0..i % 7).collect())).collect();
        let mut counts = Vec::new();
        for order in 0..8usize {
            // the same entries, put in a fresh map in another order each time
            let mut map = HashMap::new();
            for index in 0..entries.len() {
                let (key, value) = &entries[(index * 7 + order * 13) % entries.len()];
                map.insert(key.clone(), value.clone());
            }
            let row = Shapes {
                small: 3,
                text: "t".repeat(1000),
                wide: (0..33).collect(),
                many: (0..50).map(|i| "s".repeat(i)).collect(),
                map,
                maybe: Some(vec![7; 13]),
            };
            // never under the archive's own length
            let exact = rkyv::to_bytes::<rkyv::rancor::Error>(&row).expect("a row archives").len();
            let counted = archived_len(&row).expect("a row is measured");
            assert!(counted >= exact, "counted {counted} under the archive's {exact}");
            assert_eq!(counted % COUNT_ALIGN, 0);
            counts.push(counted);
        }
        // and the same whatever order its map iterates in
        assert!(counts.windows(2).all(|pair| pair[0] == pair[1]), "counts moved with the map's order: {counts:?}");
        // a string's bytes are counted once, rounded: within a write's rounding of its length
        let text = "x".repeat(1 << 20);
        let counted = archived_len(&text).expect("a string is measured");
        assert!(counted >= 1 << 20 && counted <= (1 << 20) + 4 * COUNT_ALIGN, "a mebibyte string counted {counted}");
    }
}
