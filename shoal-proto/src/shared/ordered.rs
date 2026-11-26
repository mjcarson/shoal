//! An ordered scan's page as both ends agree on it: the bounds it names, what an entry it answers with
//! holds, the layout those archive in, and the fingerprint the page names
//! ([M27](../../../docs/src/future-work/scans/milestones.md#m27-ordered-scans-by-declared-order),
//! [F166](../../../docs/src/features/ordered-pages.md))
//!
//! An ordered page is a scan page of target kind 3 naming a table that declares an order, one tablet a
//! page. Its spec section is an [`OrderedSpec`]: the encodings it reads from and to, and, for a page that
//! asks for whole rows, the table's own row spec. It is answered from the tablet's order index, each live
//! entry as an [`OrderedEntry`] in chunks of kind 5 whose roots are a `GetRows` of them, a group an entry
//! naming its partition, or with whole rows in chunks of kind 1 in the index's order. Its fingerprint
//! ([`ordered_fingerprint`]) is the table's mixed with [`ORDERED_LAYOUT`].
//!
//! # Invariants
//!
//! **A change to what an entry or its chunk's root archives as moves [`ORDERED_LAYOUT_VERSION`].** The golden test
//! `an_ordered_entrys_bytes_are_pinned` fails until it does, and every ordered page's fingerprint moves
//! with the layout.
//!
//! **A spec is judged whole before anything is sized by it**: its bounds' lengths are capped at
//! [`MAX_ORDER_BOUND`], it fills its section exactly, and its bounds lie in one tablet, the lower below the
//! upper.

use rkyv::{Archive, Deserialize, Serialize};

use crate::shared::order::{tablet_of_encoding, MAX_ORDER_BOUND, MAX_ORDER_COVER, MAX_ORDER_KEY, ORDER_TABLET_BYTES};
use crate::shared::partitions::BYTE_ORDER;
use crate::shared::placement::tablet_of;
use crate::shared::protocol::fingerprint::{mix_str, mix_type, mix_u64, SEED};
use crate::shared::responses::ArchivedGetRows;

/// The version of [`ORDERED_LAYOUT`] that is moved by hand
///
/// Moved for any change to what an [`OrderedEntry`] or a chunk's root of them archives as that keeps every
/// archived size and alignment the layout hashes.
pub const ORDERED_LAYOUT_VERSION: u64 = 1;

/// The layout an ordered page's entries are archived in, which every ordered page's fingerprint mixes in
pub const ORDERED_LAYOUT: u64 = {
    // the hand moved version first, so a change that keeps every size still moves this
    let hash = mix_u64(mix_str(SEED, "shoal-ordered-layout"), ORDERED_LAYOUT_VERSION);
    // the byte order, which changes every archived integer
    let hash = mix_u64(hash, BYTE_ORDER as u64);
    // then an entry and a chunk's root of them, by what each archives to
    let hash = mix_type(
        hash,
        "OrderedEntry",
        size_of::<ArchivedOrderedEntry>(),
        align_of::<ArchivedOrderedEntry>(),
    );
    mix_type(
        hash,
        "GetRows<OrderedEntry>",
        size_of::<ArchivedGetRows<OrderedEntry>>(),
        align_of::<ArchivedGetRows<OrderedEntry>>(),
    )
};

/// The fingerprint an ordered page names and a node judges it by: its table's, which covers the order its
/// entries are made in and the row a page of whole rows reads, mixed with [`ORDERED_LAYOUT`]
///
/// # Arguments
///
/// * `table` - The table's fingerprint
#[must_use]
pub const fn ordered_fingerprint(table: u64) -> u64 {
    // the table's fingerprint, then the entries' layout
    mix_u64(mix_u64(mix_str(SEED, "shoal-ordered"), table), ORDERED_LAYOUT)
}

/// One live partition of a declared table as an ordered page hands it out from its index
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Default,
    Archive,
    Serialize,
    Deserialize,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug))]
pub struct OrderedEntry {
    /// Its order encoding: its tablet's two bytes, then its placement and order fields' encodings
    pub encoding: Vec<u8>,
    /// Its partition's identity, whose top bits are the encoding's tablet
    pub id: u64,
    /// Its covered fields' bytes, as the table's derive writes them
    pub cover: Vec<u8>,
}

impl OrderedEntry {
    /// The bytes an entry holds in a page's answer, for its bounds
    #[must_use]
    pub fn weight(&self) -> u64 {
        Self::weight_of(self.encoding.len(), self.cover.len())
    }

    /// The bytes an entry of an encoding and a cover of these lengths holds in a page's answer, for its bounds, which
    /// a shard reckons from its index's bytes without making the entry
    /// ([item 461](../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md))
    ///
    /// # Arguments
    ///
    /// * `encoding` - Its encoding's length
    /// * `cover` - Its cover's length
    #[must_use]
    pub const fn weight_of(encoding: usize, cover: usize) -> u64 {
        // its encoding, its cover, and what its archived shape holds around them
        (encoding + cover + 24) as u64
    }
}

impl ArchivedOrderedEntry {
    /// Why an entry is one no index could hold, if it is: an encoding with no tablet or past its bound, a
    /// cover past its bound, or an identity in another tablet than its encoding's
    ///
    /// # Errors
    ///
    /// Why, by name.
    pub fn check(&self) -> Result<(), &'static str> {
        if self.encoding.len() <= ORDER_TABLET_BYTES || self.encoding.len() > MAX_ORDER_KEY {
            return Err("an ordered entry's encoding is empty past its tablet or past an encoding's bound");
        }
        if self.cover.len() > MAX_ORDER_COVER {
            return Err("an ordered entry's cover is past a cover's bound");
        }
        let Some(tablet) = tablet_of_encoding(&self.encoding) else {
            return Err("an ordered entry's encoding names no tablet");
        };
        if tablet_of(self.id.to_native()) != usize::from(tablet) {
            return Err("an ordered entry's identity is in another tablet than its encoding");
        }
        Ok(())
    }
}

/// What an ordered page asks of its tablet: the encodings it reads from, inclusive, and to, exclusive,
/// and for whole rows its table's row spec
///
/// ```text
/// spec [flags u8][reserved 3][lower len u16][upper len u16][row spec len u32][lower][upper][row spec]
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OrderedSpec {
    /// The least encoding the page hands out
    pub lower: Vec<u8>,
    /// The least encoding past what the page hands out
    pub upper: Vec<u8>,
    /// For a page of whole rows, its table's archived filter and projection, which every row it reads is
    /// held to; none for a page of entries
    pub rows: Option<Vec<u8>>,
}

/// The bytes of an ordered spec before its bounds
const SPEC_HEAD: usize = 12;

/// The flag of a spec that asks for whole rows
const SPEC_ROWS: u8 = 1;

/// The most bytes of a page of whole rows' row spec, which no table's filter and projection come near
pub const MAX_ORDERED_ROW_SPEC: usize = 64 * 1024;

impl OrderedSpec {
    /// The spec's bytes, as a page's spec section carries them
    ///
    /// # Panics
    ///
    /// Never for a spec whose bounds and row spec are within their bounds, which every caller holds.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let rows = self.rows.as_deref().unwrap_or_default();
        let mut bytes = Vec::with_capacity(SPEC_HEAD + self.lower.len() + self.upper.len() + rows.len());
        bytes.push(if self.rows.is_some() { SPEC_ROWS } else { 0 });
        bytes.extend_from_slice(&[0u8; 3]);
        // every length was held to its bound, which fits its field
        #[allow(clippy::cast_possible_truncation)]
        {
            bytes.extend_from_slice(&(self.lower.len() as u16).to_le_bytes());
            bytes.extend_from_slice(&(self.upper.len() as u16).to_le_bytes());
            bytes.extend_from_slice(&(rows.len() as u32).to_le_bytes());
        }
        bytes.extend_from_slice(&self.lower);
        bytes.extend_from_slice(&self.upper);
        bytes.extend_from_slice(rows);
        bytes
    }

    /// Read a page's spec section, judged whole: its lengths capped before anything is sized by them,
    /// filling the section exactly, its bounds in one tablet and the lower below the upper
    ///
    /// # Arguments
    ///
    /// * `bytes` - The section
    ///
    /// # Errors
    ///
    /// Why it cannot be right, by name.
    pub fn decode(bytes: &[u8]) -> Result<Self, &'static str> {
        let Some(head) = bytes.get(..SPEC_HEAD) else {
            return Err("an ordered page's spec is shorter than its head");
        };
        let flags = head[0];
        if flags & !SPEC_ROWS != 0 || head[1..4] != [0, 0, 0] {
            return Err("an ordered page's spec sets a flag or a reserved byte this build does not read");
        }
        let lower = usize::from(u16::from_le_bytes([head[4], head[5]]));
        let upper = usize::from(u16::from_le_bytes([head[6], head[7]]));
        let rows = u32::from_le_bytes([head[8], head[9], head[10], head[11]]) as usize;
        if lower > MAX_ORDER_BOUND || upper > MAX_ORDER_BOUND || rows > MAX_ORDERED_ROW_SPEC {
            return Err("an ordered page's bound or row spec is past its bound");
        }
        if (flags & SPEC_ROWS == 0) != (rows == 0) {
            return Err("an ordered page names a row spec exactly when it asks for whole rows");
        }
        if bytes.len() != SPEC_HEAD + lower + upper + rows {
            return Err("an ordered page's spec does not fill its section exactly");
        }
        let lower_end = SPEC_HEAD + lower;
        let upper_end = lower_end + upper;
        let spec = OrderedSpec {
            lower: bytes[SPEC_HEAD..lower_end].to_vec(),
            upper: bytes[lower_end..upper_end].to_vec(),
            rows: (flags & SPEC_ROWS != 0).then(|| bytes[upper_end..].to_vec()),
        };
        spec.judge()?;
        Ok(spec)
    }

    /// The tablet its bounds lie in
    #[must_use]
    pub fn tablet(&self) -> Option<u16> {
        tablet_of_encoding(&self.lower)
    }

    /// Why a spec's bounds are none a page could read, if they are: a lower bound with no tablet, an upper
    /// not above it, or one past its tablet's end
    ///
    /// # Errors
    ///
    /// Why, by name.
    pub fn judge(&self) -> Result<(), &'static str> {
        let Some(tablet) = self.tablet() else {
            return Err("an ordered page's lower bound names no tablet");
        };
        if self.upper <= self.lower {
            return Err("an ordered page's upper bound is not above its lower");
        }
        // the upper bound is within the tablet, or the least encoding of the next
        let next = u32::from(tablet) + 1;
        let end = [(next >> 8) as u8, next as u8];
        if self.upper.as_slice() > end.as_slice() {
            return Err("an ordered page's upper bound is past its tablet");
        }
        Ok(())
    }

    /// Where a page reads from: its lower bound, or past the last encoding a page before it covered
    ///
    /// # Arguments
    ///
    /// * `position` - The last encoding a page before it covered, empty for none
    #[must_use]
    pub fn from(&self, position: &[u8]) -> Vec<u8> {
        // the least encoding above the position is it followed by a zero byte
        if position.is_empty() {
            return self.lower.clone();
        }
        let mut past = position.to_vec();
        past.push(0);
        past.max(self.lower.clone())
    }

    /// Whether a position a page carries is one a page of this spec could have left: in its tablet, at
    /// or past its lower bound and below its upper
    ///
    /// # Arguments
    ///
    /// * `position` - The position
    #[must_use]
    pub fn holds(&self, position: &[u8]) -> bool {
        position.len() <= MAX_ORDER_KEY
            && tablet_of_encoding(position) == self.tablet()
            && position >= self.lower.as_slice()
            && position < self.upper.as_slice()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared::protocol::fingerprint::mix_bytes;
    use crate::shared::responses::{GetRows, RowGroup};

    /// An entry of tablet 7 and its identity
    fn entry(day: u8) -> OrderedEntry {
        OrderedEntry {
            encoding: vec![0, 7, 1, 2, day],
            id: (7u64 << 52) | u64::from(day),
            cover: vec![day; 3],
        }
    }

    /// A change to what an entry or its chunk archives as fails here until `ORDERED_LAYOUT_VERSION` moves
    #[test]
    fn an_ordered_entrys_bytes_are_pinned() {
        let root = GetRows {
            rows: vec![entry(1), entry(2)],
            groups: vec![
                RowGroup { partition: entry(1).id, len: 1 },
                RowGroup { partition: entry(2).id, len: 1 },
            ],
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&root).expect("entries archive");
        let frozen = [
            ("length", bytes.len() as u64, 112),
            ("bytes", mix_bytes(SEED, &bytes), 3_383_650_559_099_378_469),
            ("layout", ORDERED_LAYOUT, 16_186_799_344_901_730_375),
            ("fingerprint", ordered_fingerprint(42), 7_356_287_976_268_176_338),
            // version 1 (F166): an ordered page's entries as M27 first answered them
            ("version", ORDERED_LAYOUT_VERSION, 1),
        ];
        // every value that moved, so one run names all of them
        let moved: Vec<String> = frozen
            .iter()
            .filter(|(_, now, then)| now != then)
            .map(|(name, now, then)| format!("{name}: {now} (frozen at {then})"))
            .collect();
        assert!(moved.is_empty(), "the ordered page's layout moved: {moved:#?}");
    }

    /// An ordered page's fingerprint follows its table's, and differs from the table's own and a listing's
    #[test]
    fn an_ordered_pages_fingerprint_mixes_in_its_layout() {
        assert_eq!(ordered_fingerprint(42), ordered_fingerprint(42));
        assert_ne!(ordered_fingerprint(42), ordered_fingerprint(43));
        assert_ne!(ordered_fingerprint(42), 42);
        assert_ne!(ordered_fingerprint(42), crate::shared::listing::listing_fingerprint(42));
    }

    /// An entry no index could hold is refused by name, and one it could passes
    #[test]
    fn an_entry_no_index_could_hold_is_refused() {
        let check = |entry: &OrderedEntry| {
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(entry).expect("an entry archives");
            rkyv::access::<ArchivedOrderedEntry, rkyv::rancor::Error>(&bytes).expect("it validates").check()
        };
        assert_eq!(check(&entry(3)), Ok(()));
        let mut wrong = entry(3);
        wrong.id = 8u64 << 52;
        assert!(check(&wrong).is_err(), "an identity in another tablet");
        let mut bare = entry(3);
        bare.encoding.truncate(2);
        assert!(check(&bare).is_err(), "an encoding of its tablet alone");
        let mut long = entry(3);
        long.encoding.resize(MAX_ORDER_KEY + 1, 9);
        assert!(check(&long).is_err(), "an encoding past its bound");
        let mut covered = entry(3);
        covered.cover = vec![0; MAX_ORDER_COVER + 1];
        assert!(check(&covered).is_err(), "a cover past its bound");
        let mut nowhere = entry(3);
        nowhere.encoding[0] = 0x10;
        assert!(check(&nowhere).is_err(), "an encoding past every tablet");
    }

    /// A spec round trips, and every spec that cannot be right is refused before anything is sized by it
    #[test]
    fn an_ordered_spec_round_trips_and_refuses_what_cannot_be_right() {
        let spec = OrderedSpec {
            lower: vec![0, 7, 1],
            upper: vec![0, 7, 2],
            rows: None,
        };
        assert_eq!(OrderedSpec::decode(&spec.encode()), Ok(spec.clone()));
        let rows = OrderedSpec {
            rows: Some(vec![1, 2, 3]),
            ..spec.clone()
        };
        assert_eq!(OrderedSpec::decode(&rows.encode()), Ok(rows.clone()));
        // to the next tablet's least encoding, and not past it
        let to_end = OrderedSpec {
            upper: vec![0, 8],
            ..spec.clone()
        };
        assert!(OrderedSpec::decode(&to_end.encode()).is_ok());
        let refused = [
            ("past its tablet", OrderedSpec { upper: vec![0, 8, 0], ..spec.clone() }.encode()),
            ("upper below lower", OrderedSpec { upper: vec![0, 7, 0], ..spec.clone() }.encode()),
            ("no tablet", OrderedSpec { lower: vec![0x10, 0], upper: vec![0x10, 1], rows: None }.encode()),
            ("a short head", vec![0u8; 5]),
        ];
        for (why, bytes) in refused {
            assert!(OrderedSpec::decode(&bytes).is_err(), "a spec with {why} was read");
        }
        // a flag, a reserved byte, a length past its bound, and a section not filled exactly
        let mut flagged = spec.encode();
        flagged[0] = 2;
        assert!(OrderedSpec::decode(&flagged).is_err());
        let mut reserved = spec.encode();
        reserved[2] = 1;
        assert!(OrderedSpec::decode(&reserved).is_err());
        let mut long = spec.encode();
        long[4..6].copy_from_slice(&((MAX_ORDER_BOUND + 1) as u16).to_le_bytes());
        assert!(OrderedSpec::decode(&long).is_err());
        let mut extra = spec.encode();
        extra.push(0);
        assert!(OrderedSpec::decode(&extra).is_err());
        let mut rows_unflagged = rows.encode();
        rows_unflagged[0] = 0;
        assert!(OrderedSpec::decode(&rows_unflagged).is_err());
    }

    /// A page reads past its position, never below its lower bound, and a position is held to its spec
    #[test]
    fn a_page_reads_on_past_its_position() {
        let spec = OrderedSpec {
            lower: vec![0, 7, 5],
            upper: vec![0, 7, 9],
            rows: None,
        };
        assert_eq!(spec.from(&[]), vec![0, 7, 5]);
        assert_eq!(spec.from(&[0, 7, 6]), vec![0, 7, 6, 0]);
        assert_eq!(spec.from(&[0, 7, 4]), vec![0, 7, 5]);
        assert!(spec.holds(&[0, 7, 6]));
        assert!(!spec.holds(&[0, 7, 9]));
        assert!(!spec.holds(&[0, 7, 4]));
        assert!(!spec.holds(&[0, 8, 6]));
    }
}
