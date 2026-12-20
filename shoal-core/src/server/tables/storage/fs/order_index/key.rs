//! An order index's entries in memory: an encoding and what it says of its partition, held inline while
//! they are small ([F162](../../../../../../../docs/src/features/order-index-storage.md))
//!
//! X21's spike kept a delta entry as a boxed key and a boxed cover, two allocations an apply, and its
//! apply cost a microsecond on europa and three on a Zen1 host. An encoding of a declared order is
//! its tablet's two bytes and its placement and order fields, fourteen bytes for a `u64` placing and
//! a `u32` ordering, and a cover is a field or two, so both fit inline in the tree's own slots and a
//! put allocates nothing beyond the tree's nodes.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

/// The longest encoding an entry may have, which a page always holds whole with its cover
pub const MAX_KEY: usize = 1024;

/// The longest cover an entry may carry, its length a byte on a page
pub const MAX_COVER: usize = 255;

/// The longest encoding held inline, so a key is 32 bytes whatever it holds
const KEY_INLINE: usize = 30;

/// The longest cover held inline, so a value is 32 bytes whatever it holds
const COVER_INLINE: usize = 22;

/// Why an entry was refused before it was kept
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderRefusal {
    /// The encoding is longer than [`MAX_KEY`]
    KeyTooLong {
        /// Its length
        len: usize,
    },
    /// The cover is longer than [`MAX_COVER`]
    CoverTooLong {
        /// Its length
        len: usize,
    },
}

impl fmt::Display for OrderRefusal {
    /// Say what was refused and the bound it passed
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // the length and the bound, by name
        match self {
            OrderRefusal::KeyTooLong { len } => {
                write!(f, "an order encoding of {len} bytes is past the index's bound of {MAX_KEY}")
            }
            OrderRefusal::CoverTooLong { len } => {
                write!(f, "a cover of {len} bytes is past the index's bound of {MAX_COVER}")
            }
        }
    }
}

impl std::error::Error for OrderRefusal {}

/// Whether an encoding and a cover are within the bounds a page holds
///
/// # Arguments
///
/// * `key` - The encoding
/// * `cover` - The cover, empty for a removal
pub fn admit(key: &[u8], cover: &[u8]) -> Result<(), OrderRefusal> {
    // the encoding first, then the cover
    if key.len() > MAX_KEY {
        return Err(OrderRefusal::KeyTooLong { len: key.len() });
    }
    if cover.len() > MAX_COVER {
        return Err(OrderRefusal::CoverTooLong { len: cover.len() });
    }
    Ok(())
}

/// An encoding, the bytes an order index orders its entries by
///
/// Ordered, compared and hashed as its bytes alone, and borrowed as them, so a tree of these is
/// sought by a `&[u8]`.
#[derive(Clone)]
pub enum OrderKey {
    /// An encoding of at most [`KEY_INLINE`] bytes, in place
    Inline {
        /// How many of the bytes are the encoding's
        len: u8,
        /// The encoding, then zeros
        bytes: [u8; KEY_INLINE],
    },
    /// A longer encoding, one allocation
    Heap(Box<[u8]>),
}

// a key is the tree's slot, so it never grows past two words of payload and its tag
const _: () = assert!(std::mem::size_of::<OrderKey>() == 32);

impl OrderKey {
    /// A key holding an encoding, inline if it is short enough
    ///
    /// # Arguments
    ///
    /// * `key` - The encoding, already held to [`MAX_KEY`]
    #[must_use]
    pub fn new(key: &[u8]) -> Self {
        // inline when it fits, which is what a declared order's encodings are
        if key.len() <= KEY_INLINE {
            let mut bytes = [0u8; KEY_INLINE];
            bytes[..key.len()].copy_from_slice(key);
            // truncation cannot happen: the length is at most KEY_INLINE
            #[allow(clippy::cast_possible_truncation)]
            let len = key.len() as u8;
            OrderKey::Inline { len, bytes }
        } else {
            OrderKey::Heap(key.into())
        }
    }

    /// A key holding an encoding in place, if it is short enough to need no allocation, for what keeps a copy of a
    /// map's least and greatest encodings beside the map
    /// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md))
    ///
    /// # Arguments
    ///
    /// * `key` - The encoding, already held to [`MAX_KEY`]
    #[must_use]
    pub fn inline(key: &[u8]) -> Option<Self> {
        // only what fits in place
        (key.len() <= KEY_INLINE).then(|| OrderKey::new(key))
    }

    /// The encoding's bytes
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        // the inline bytes up to their length, or the allocation's
        match self {
            OrderKey::Inline { len, bytes } => &bytes[..usize::from(*len)],
            OrderKey::Heap(bytes) => bytes,
        }
    }

    /// The bytes a key of an encoding would hold beyond its slot, without making it
    ///
    /// # Arguments
    ///
    /// * `key` - The encoding
    #[must_use]
    pub fn heap_bytes_of(key: &[u8]) -> usize {
        // only a key past the inline bound allocates, its bytes exactly
        if key.len() <= KEY_INLINE {
            0
        } else {
            key.len()
        }
    }

}

impl fmt::Debug for OrderKey {
    /// The encoding's bytes in hex
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // each byte as two hex digits
        for byte in self.as_bytes() {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl PartialEq for OrderKey {
    /// Two keys are equal when their encodings are
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn eq(&self, other: &Self) -> bool {
        // the bytes alone, whichever way each is held
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for OrderKey {}

impl PartialOrd for OrderKey {
    /// Keys order as their encodings' bytes do
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        // a total order
        Some(self.cmp(other))
    }
}

impl Ord for OrderKey {
    /// Keys order as their encodings' bytes do, byte by byte
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn cmp(&self, other: &Self) -> Ordering {
        // the bytes alone, which is what `Borrow<[u8]>` promises
        self.as_bytes().cmp(other.as_bytes())
    }
}

impl Hash for OrderKey {
    /// A key hashes as its encoding's bytes
    ///
    /// # Arguments
    ///
    /// * `state` - The hasher
    fn hash<H: Hasher>(&self, state: &mut H) {
        // the bytes alone, as a `[u8]` would
        self.as_bytes().hash(state);
    }
}

impl Borrow<[u8]> for OrderKey {
    /// The encoding's bytes, which a tree of keys is sought by
    fn borrow(&self) -> &[u8] {
        // ordered, compared and hashed as these bytes, so the borrow agrees with them
        self.as_bytes()
    }
}

/// A live entry's covered fields' bytes, inline while they are short
#[derive(Clone, PartialEq, Eq)]
pub enum Cover {
    /// A cover of at most [`COVER_INLINE`] bytes, in place
    Inline {
        /// How many of the bytes are the cover's
        len: u8,
        /// The cover, then zeros
        bytes: [u8; COVER_INLINE],
    },
    /// A longer cover, one allocation
    Heap(Box<[u8]>),
}

impl Cover {
    /// A cover holding some bytes, inline if they are short enough
    ///
    /// # Arguments
    ///
    /// * `cover` - The bytes, already held to [`MAX_COVER`]
    #[must_use]
    pub fn new(cover: &[u8]) -> Self {
        // inline when it fits, which a field or two does
        if cover.len() <= COVER_INLINE {
            let mut bytes = [0u8; COVER_INLINE];
            bytes[..cover.len()].copy_from_slice(cover);
            // truncation cannot happen: the length is at most COVER_INLINE
            #[allow(clippy::cast_possible_truncation)]
            let len = cover.len() as u8;
            Cover::Inline { len, bytes }
        } else {
            Cover::Heap(cover.into())
        }
    }

    /// The cover's bytes
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        // the inline bytes up to their length, or the allocation's
        match self {
            Cover::Inline { len, bytes } => &bytes[..usize::from(*len)],
            Cover::Heap(bytes) => bytes,
        }
    }
}

/// What an entry says of its partition
#[derive(Clone, PartialEq, Eq)]
pub enum OrderValue {
    /// A live partition, its identity and its covered fields
    Live {
        /// The partition's identity
        id: u64,
        /// Its covered fields' bytes
        cover: Cover,
    },
    /// The partition's last row was removed
    Removed,
}

// a value is the tree's other slot, the cover's tag giving room for the removal
const _: () = assert!(std::mem::size_of::<OrderValue>() == 32);

impl OrderValue {
    /// The bytes this value holds beyond its slot
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        // only a long cover allocates
        match self {
            OrderValue::Live {
                cover: Cover::Heap(bytes),
                ..
            } => bytes.len(),
            _ => 0,
        }
    }

    /// This value as an entry a page or a range reads
    #[must_use]
    pub fn as_entry(&self) -> EntryRef<'_> {
        // the identity and the cover's bytes, or a removal
        match self {
            OrderValue::Live { id, cover } => EntryRef::Live {
                id: *id,
                cover: cover.as_bytes(),
            },
            OrderValue::Removed => EntryRef::Removed,
        }
    }
}

impl fmt::Debug for OrderValue {
    /// The identity and the cover's length, or a removal
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // the identity in hex, as partition keys are logged
        match self {
            OrderValue::Live { id, cover } => write!(f, "Live({id:016x}, {} cover bytes)", cover.as_bytes().len()),
            OrderValue::Removed => write!(f, "Removed"),
        }
    }
}

/// An entry borrowed from wherever it lies: a delta's tree, a page in a run, or a range's answer
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryRef<'a> {
    /// A live partition, its identity and its covered fields' bytes
    Live {
        /// The partition's identity
        id: u64,
        /// Its covered fields' bytes
        cover: &'a [u8],
    },
    /// The partition's last row was removed
    Removed,
}

impl EntryRef<'_> {
    /// The cover's bytes, empty for a removal
    #[must_use]
    pub fn cover(&self) -> &[u8] {
        // a removal carries none
        match self {
            EntryRef::Live { cover, .. } => cover,
            EntryRef::Removed => &[],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{admit, Cover, OrderKey, OrderRefusal, MAX_COVER, MAX_KEY};
    use std::collections::BTreeMap;

    /// A key orders, compares and is sought as its bytes, held inline or not
    #[test]
    fn a_key_orders_as_its_bytes_held_inline_or_not() {
        // keys either side of the inline bound, and prefixes of each other
        let samples: Vec<Vec<u8>> = vec![
            vec![],
            vec![0],
            vec![0, 0],
            vec![1],
            vec![0xff; 30],
            vec![0xff; 31],
            vec![0x10; 29],
            (0..40).collect(),
            (0..30).collect(),
            vec![7; 1024],
        ];
        for a in &samples {
            for b in &samples {
                let (ka, kb) = (OrderKey::new(a), OrderKey::new(b));
                assert_eq!(ka.cmp(&kb), a.as_slice().cmp(b.as_slice()), "{a:?} against {b:?}");
                assert_eq!(ka == kb, a == b);
            }
        }
        // a tree of keys is sought by bytes
        let tree: BTreeMap<OrderKey, usize> = samples.iter().enumerate().map(|(at, key)| (OrderKey::new(key), at)).collect();
        for (at, key) in samples.iter().enumerate() {
            assert_eq!(tree.get(key.as_slice()), Some(&at));
        }
        // and a short key allocates nothing beyond its slot
        assert_eq!(OrderKey::heap_bytes_of(&[1; 30]), 0);
        assert_eq!(OrderKey::heap_bytes_of(&[1; 31]), 31);
        assert!(matches!(OrderKey::new(&[1; 30]), OrderKey::Inline { .. }));
        assert!(matches!(OrderKey::new(&[1; 31]), OrderKey::Heap(_)));
        assert_eq!(Cover::new(&[2; 22]).as_bytes(), &[2; 22]);
    }

    /// An encoding or a cover past its bound is refused by name
    #[test]
    fn an_entry_past_its_bounds_is_refused_by_name() {
        // the bounds themselves are admitted
        assert_eq!(admit(&[0; MAX_KEY], &[0; MAX_COVER]), Ok(()));
        // one past either is refused, saying which
        assert_eq!(
            admit(&[0; MAX_KEY + 1], &[]),
            Err(OrderRefusal::KeyTooLong { len: MAX_KEY + 1 })
        );
        assert_eq!(
            admit(&[0; 4], &[0; MAX_COVER + 1]),
            Err(OrderRefusal::CoverTooLong { len: MAX_COVER + 1 })
        );
    }
}
