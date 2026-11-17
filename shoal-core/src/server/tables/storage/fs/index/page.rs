//! A page of a run: partitions' entries in key order, in four kibibytes
//!
//! A page is a header, then a fixed size slot for every entry in key order, then the records
//! after the base of the entries that have any: their pieces, then their fragments. Every slot is
//! the same length, so a lookup is a binary search of the page as it was read, and nothing is
//! decoded but the entry found ([F76](../../../../../../../docs/src/features/paged-archive-map.md)).
//!
//! ```text
//! header   [checksum u64][entries u16][fragments u16][reserved u32]
//! entry    [key u64][offset u64][archive u32][size u32][first fragment u16][fragments u8][flags u8]
//! fragment [offset u64][archive u32][size u32]
//! ```
//!
//! An entry's `fragments` counts every record after its base, and the top seven bits of its flags
//! how many of those are pieces, which come first: a page written before pieces holds zero there,
//! and reads as it always did ([F133](../../../../../../../docs/src/features/bounded-records.md)).
//!
//! The top bit of an entry's `first fragment` says its last later record is its fields record, the
//! partition with the bytes its row keeps apart left out, counted in `fragments` like any other
//! ([F155](../../../../../../../docs/src/features/listing-fields-apart.md)). A page holds at most 253
//! later records, so no page written before it sets that bit, and every one reads as it always did.

use gxhash::GxHasher;
use std::collections::HashMap;
use std::hash::Hasher;
use uuid::Uuid;

use crate::server::errors::ShoalError;
use crate::server::ServerError;

use super::super::map::{ArchiveEntry, ChainEntry};

/// The size of one page of a run, which is one direct read
pub const PAGE_SIZE: usize = 4096;

/// The length of a page's header: its checksum, its entry and fragment counts, and a reserved word
const HEADER_LEN: usize = 16;

/// The length of one entry's slot
const ENTRY_LEN: usize = 28;

/// The length of one fragment
const FRAGMENT_LEN: usize = 16;

/// The flag an entry carries when the partition it names was removed
const REMOVED: u8 = 1;

/// How far up an entry's flags its count of pieces sits: the seven bits above `REMOVED`
const PIECES_SHIFT: u32 = 1;

/// The most pieces an entry's flags can count
const MAX_PIECES: usize = (u8::MAX >> PIECES_SHIFT) as usize;

/// The bit of an entry's first fragment that says its last later record is its fields record (F155)
const FIELDS_BIT: u16 = 1 << 15;

// a page's later records, every slot of it a fragment's, never reach the bit
const _: () = assert!((PAGE_SIZE - HEADER_LEN) / FRAGMENT_LEN < FIELDS_BIT as usize);

// a base and the most pieces a slot counts are the most records a merge writes a partition in
const _: () = assert!(MAX_PIECES + 1 == super::super::map::MAX_BASE_RECORDS);

/// Whether a chain of a base, its pieces and its fragments fits one page, which every chain has to
///
/// Its count of records after its base is one byte, its pieces seven bits of another, and all of it
/// has to fit an empty page ([F133](../../../../../../../docs/src/features/bounded-records.md)).
///
/// # Arguments
///
/// * `pieces` - How many pieces its base continues in
/// * `fragments` - How many fragments lie over them
#[must_use]
pub fn chain_fits(pieces: usize, fragments: usize) -> bool {
    // every record after the base takes a fragment's slot of the page
    let later = pieces.saturating_add(fragments);
    pieces <= MAX_PIECES
        && later <= usize::from(u8::MAX)
        && HEADER_LEN + ENTRY_LEN + FRAGMENT_LEN.saturating_mul(later) <= PAGE_SIZE
}

/// What the index holds for a partition: where its records are, or that it was removed
///
/// A removal is held as itself until a merge reaches the oldest run, so a newer run or the delta
/// can shadow an entry an older run still holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// The partition's base record and the fragments written over it
    Set(ChainEntry),
    /// The partition has no records any more
    Removed,
}

impl Change {
    /// The bytes this change takes in a page: its slot and its fragments
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        match self {
            Change::Set(chain) => {
                ENTRY_LEN
                    + FRAGMENT_LEN
                        * (chain.pieces.len() + chain.fragments.len() + usize::from(chain.fields.is_some()))
            }
            Change::Removed => ENTRY_LEN,
        }
    }

    /// The chain this change sets, if it sets one
    #[must_use]
    pub fn chain(&self) -> Option<&ChainEntry> {
        match self {
            Change::Set(chain) => Some(chain),
            Change::Removed => None,
        }
    }

    /// The chain this change sets, taken, if it sets one
    #[must_use]
    pub fn into_chain(self) -> Option<ChainEntry> {
        match self {
            Change::Set(chain) => Some(chain),
            Change::Removed => None,
        }
    }
}

/// The archives a run's entries name, each by a number of the run's own
#[derive(Debug, Default)]
pub struct ArchiveTable {
    /// Each archive, by its number
    pub ids: Vec<Uuid>,
    /// Each archive's number
    numbers: HashMap<Uuid, u32>,
}

impl ArchiveTable {
    /// An archive's number, adding it to the table if it has none
    ///
    /// # Arguments
    ///
    /// * `archive` - The archive
    pub fn number(&mut self, archive: Uuid) -> u32 {
        // an archive already numbered keeps its number
        if let Some(number) = self.numbers.get(&archive) {
            return *number;
        }
        // otherwise it takes the next one
        let number = u32::try_from(self.ids.len()).unwrap_or(u32::MAX);
        self.ids.push(archive);
        self.numbers.insert(archive, number);
        number
    }
}

/// The entries of one page while it is built, in key order
#[derive(Debug)]
pub struct PageBuilder {
    /// The entries, each pushed with a key above the last
    entries: Vec<(u64, Change)>,
    /// The bytes they take, the header included
    used: usize,
}

impl Default for PageBuilder {
    /// An empty page
    fn default() -> Self {
        PageBuilder {
            entries: Vec::with_capacity(PAGE_SIZE / ENTRY_LEN),
            used: HEADER_LEN,
        }
    }
}

impl PageBuilder {
    /// Whether nothing has been pushed
    #[cfg(test)]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The first key of the page
    #[must_use]
    pub fn first_key(&self) -> Option<u64> {
        self.entries.first().map(|(key, _)| *key)
    }

    /// Whether a change still fits in this page
    ///
    /// # Arguments
    ///
    /// * `change` - The change
    #[must_use]
    pub fn fits(&self, change: &Change) -> bool {
        self.used + change.encoded_len() <= PAGE_SIZE
    }

    /// Whether a change fits in a page at all
    ///
    /// # Arguments
    ///
    /// * `change` - The change
    #[must_use]
    pub fn fits_alone(change: &Change) -> bool {
        // a removal is a slot alone, and a chain has to fit as `chain_fits` says, its fields record
        // among its later records
        match change.chain() {
            Some(chain) => chain_fits(
                chain.pieces.len(),
                chain.fragments.len() + usize::from(chain.fields.is_some()),
            ),
            None => HEADER_LEN + change.encoded_len() <= PAGE_SIZE,
        }
    }

    /// Add an entry to this page, whose key is above every key pushed before it
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    /// * `change` - What the index holds for it
    pub fn push(&mut self, key: u64, change: Change) {
        debug_assert!(
            self.entries.last().is_none_or(|(last, _)| *last < key),
            "a page's keys are pushed in order"
        );
        self.used += change.encoded_len();
        self.entries.push((key, change));
    }

    /// Lay this page out as the bytes written to disk, and empty it
    ///
    /// # Arguments
    ///
    /// * `archives` - The run's archive table, which every archive named here is added to
    pub fn encode(&mut self, archives: &mut ArchiveTable) -> Vec<u8> {
        // a whole page of zeros, so the padding is always the same bytes
        let mut page = vec![0u8; PAGE_SIZE];
        // the slots come first and every fragment after the last of them
        let count = self.entries.len();
        let mut fragment_at = HEADER_LEN + count * ENTRY_LEN;
        let mut fragments = 0usize;
        for (index, (key, change)) in self.entries.drain(..).enumerate() {
            let slot = HEADER_LEN + index * ENTRY_LEN;
            page[slot..slot + 8].copy_from_slice(&key.to_le_bytes());
            match change {
                Change::Set(chain) => {
                    // the base record where the slot says, its archive by the run's number
                    page[slot + 8..slot + 16].copy_from_slice(&chain.base.offset.to_le_bytes());
                    page[slot + 16..slot + 20]
                        .copy_from_slice(&archives.number(chain.base.archive).to_le_bytes());
                    page[slot + 20..slot + 24]
                        .copy_from_slice(&saturate(chain.base.size).to_le_bytes());
                    // where its later records start among the page's, how many it has, and how
                    // many of them are pieces, which a page that fits it can count (F133), the top
                    // bit of the first saying the last of them is its fields record (F155)
                    let first = u16::try_from(fragments).unwrap_or(u16::MAX);
                    debug_assert!(first < FIELDS_BIT, "a page's later records never reach the fields bit");
                    let marked = if chain.fields.is_some() { first | FIELDS_BIT } else { first };
                    page[slot + 24..slot + 26].copy_from_slice(&marked.to_le_bytes());
                    let later = chain.pieces.len() + chain.fragments.len() + usize::from(chain.fields.is_some());
                    page[slot + 26] = u8::try_from(later).unwrap_or(u8::MAX);
                    let pieces = u8::try_from(chain.pieces.len().min(MAX_PIECES)).unwrap_or(0);
                    page[slot + 27] = pieces << PIECES_SHIFT;
                    // and each piece in sort order, then each fragment oldest first, then its fields
                    // record
                    for fragment in chain.pieces.iter().chain(chain.fragments.iter()).chain(chain.fields.iter()) {
                        page[fragment_at..fragment_at + 8]
                            .copy_from_slice(&fragment.offset.to_le_bytes());
                        page[fragment_at + 8..fragment_at + 12]
                            .copy_from_slice(&archives.number(fragment.archive).to_le_bytes());
                        page[fragment_at + 12..fragment_at + 16]
                            .copy_from_slice(&saturate(fragment.size).to_le_bytes());
                        fragment_at += FRAGMENT_LEN;
                        fragments += 1;
                    }
                }
                // a removal is its key and its flag
                Change::Removed => page[slot + 27] = REMOVED,
            }
        }
        // the counts, then the checksum over everything after it
        page[8..10].copy_from_slice(&u16::try_from(count).unwrap_or(u16::MAX).to_le_bytes());
        page[10..12].copy_from_slice(&u16::try_from(fragments).unwrap_or(u16::MAX).to_le_bytes());
        let checksum = page_checksum(&page);
        page[..8].copy_from_slice(&checksum.to_le_bytes());
        self.used = HEADER_LEN;
        page
    }
}

/// A record's size as a slot holds it
///
/// rkyv's relative pointers bound a record below 4 GiB, so this never saturates; if it did, the
/// read would come back short and be refused as a torn record
/// ([O83](../../../../../../../docs/src/appendix/optimizations.md#o83-the-partition-index-held-forty-eight-bytes-a-partition)).
///
/// # Arguments
///
/// * `size` - The record's payload length
fn saturate(size: usize) -> u32 {
    u32::try_from(size).unwrap_or(u32::MAX)
}

/// The checksum a page carries over everything after it
///
/// # Arguments
///
/// * `page` - The whole page
fn page_checksum(page: &[u8]) -> u64 {
    // seeded like every other checksum on disk
    let mut hasher = GxHasher::default();
    hasher.write(&page[8..]);
    hasher.finish()
}

/// A page as it was read, checked against its checksum
#[derive(Debug, Clone, Copy)]
pub struct PageView<'a> {
    /// The page's bytes
    bytes: &'a [u8],
    /// How many entries it holds
    count: usize,
}

impl<'a> PageView<'a> {
    /// Check a page's bytes and read its counts
    ///
    /// A page that does not hash to its checksum, or whose counts run past its end, is the map's
    /// corruption: the same error a whole map that failed its hash was before the map was paged.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The page's bytes, a whole page
    pub fn parse(bytes: &'a [u8]) -> Result<Self, ServerError> {
        // a short page is a torn one
        if bytes.len() < PAGE_SIZE {
            return Err(ServerError::Shoal(ShoalError::TruncatedIntentLog));
        }
        let bytes = &bytes[..PAGE_SIZE];
        // the checksum covers everything after it
        let expected = u64::from_le_bytes(bytes[..8].try_into()?);
        let found = page_checksum(bytes);
        if expected != found {
            return Err(ServerError::Shoal(ShoalError::MapCorruption {
                found,
                expected,
            }));
        }
        // and the counts have to fit inside the page
        let count = usize::from(u16::from_le_bytes([bytes[8], bytes[9]]));
        let fragments = usize::from(u16::from_le_bytes([bytes[10], bytes[11]]));
        if HEADER_LEN + count * ENTRY_LEN + fragments * FRAGMENT_LEN > PAGE_SIZE {
            return Err(ServerError::Shoal(ShoalError::MapCorruption {
                found,
                expected,
            }));
        }
        Ok(PageView { bytes, count })
    }

    /// How many entries this page holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.count
    }

    /// The key of one entry
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below `len`
    #[must_use]
    pub fn key(&self, index: usize) -> u64 {
        let slot = HEADER_LEN + index * ENTRY_LEN;
        u64::from_le_bytes(read8(&self.bytes[slot..slot + 8]))
    }

    /// The first entry whose key is at least a key, or `len` if none is
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn lower_bound(&self, key: u64) -> usize {
        // a binary search of the slots, which are in key order
        let (mut low, mut high) = (0, self.count);
        while low < high {
            let mid = (low + high) / 2;
            if self.key(mid) < key {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        low
    }

    /// The entry holding a key, if this page holds it
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn find(&self, key: u64) -> Option<usize> {
        let at = self.lower_bound(key);
        (at < self.count && self.key(at) == key).then_some(at)
    }

    /// What one entry holds, its archives named through the run's table
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below `len`
    /// * `archives` - The run's archive table
    #[must_use]
    pub fn change(&self, index: usize, archives: &[Uuid]) -> Change {
        let slot = HEADER_LEN + index * ENTRY_LEN;
        let key = self.key(index);
        // a removal is its key and its flag
        if self.bytes[slot + 27] & REMOVED != 0 {
            return Change::Removed;
        }
        // an archive number the table does not hold names no archive, and its read is refused
        let archive = |number: u32| archives.get(number as usize).copied().unwrap_or_default();
        let base = ArchiveEntry {
            key,
            offset: u64::from_le_bytes(read8(&self.bytes[slot + 8..slot + 16])),
            archive: archive(u32::from_le_bytes(read4(&self.bytes[slot + 16..slot + 20]))),
            size: u32::from_le_bytes(read4(&self.bytes[slot + 20..slot + 24])) as usize,
        };
        // and each record after it, from where the slot says they start: its pieces first, as
        // many as its flags count, then its fragments, then its fields record when the first's top
        // bit says it has one (F155)
        let raw = u16::from_le_bytes([self.bytes[slot + 24], self.bytes[slot + 25]]);
        let first = usize::from(raw & !FIELDS_BIT);
        let count = usize::from(self.bytes[slot + 26]);
        let has_fields = raw & FIELDS_BIT != 0 && count > 0;
        let folded = count - usize::from(has_fields);
        let pieces = usize::from(self.bytes[slot + 27] >> PIECES_SHIFT).min(folded);
        let start = HEADER_LEN + self.count * ENTRY_LEN + first * FRAGMENT_LEN;
        // one later record where its slot lies
        let later = |at: usize| {
            let fragment = start + at * FRAGMENT_LEN;
            ArchiveEntry {
                key,
                offset: u64::from_le_bytes(read8(&self.bytes[fragment..fragment + 8])),
                archive: archive(u32::from_le_bytes(read4(&self.bytes[fragment + 8..fragment + 12]))),
                size: u32::from_le_bytes(read4(&self.bytes[fragment + 12..fragment + 16])) as usize,
            }
        };
        // the records a fold takes, collected without an allocation when there are none
        let mut fragments: Vec<ArchiveEntry> = (0..folded).map(later).collect();
        let pieces = fragments.drain(..pieces).collect();
        let fields = has_fields.then(|| later(folded));
        Change::Set(ChainEntry {
            base,
            pieces,
            fragments,
            fields,
        })
    }
}

/// Eight bytes as an array, from a slice that is eight bytes long
///
/// # Arguments
///
/// * `bytes` - The slice
fn read8(bytes: &[u8]) -> [u8; 8] {
    let mut out = [0u8; 8];
    out.copy_from_slice(bytes);
    out
}

/// Four bytes as an array, from a slice that is four bytes long
///
/// # Arguments
///
/// * `bytes` - The slice
fn read4(bytes: &[u8]) -> [u8; 4] {
    let mut out = [0u8; 4];
    out.copy_from_slice(bytes);
    out
}

/// A page read and checked, owned, as the cache holds it
#[derive(Debug)]
pub struct Page {
    /// The page's bytes, a whole page
    bytes: Box<[u8]>,
}

impl Page {
    /// Check a page and keep a copy of it
    ///
    /// # Arguments
    ///
    /// * `bytes` - The page's bytes
    pub fn new(bytes: &[u8]) -> Result<Self, ServerError> {
        // checked before it is kept, so a cached page is always a good one
        PageView::parse(bytes)?;
        Ok(Page {
            bytes: bytes[..PAGE_SIZE].into(),
        })
    }

    /// The page, to search
    #[must_use]
    pub fn view(&self) -> PageView<'_> {
        // checked when it was kept, so its counts are known to fit
        let count = usize::from(u16::from_le_bytes([self.bytes[8], self.bytes[9]]));
        PageView {
            bytes: &self.bytes,
            count,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ArchiveTable, Change, Page, PageBuilder, PageView, PAGE_SIZE};
    use crate::server::tables::storage::fs::map::{ArchiveEntry, ChainEntry};
    use uuid::Uuid;

    /// A page round-trips its entries: whole records, chains of fragments, and removals
    #[test]
    fn a_page_round_trips_chains_and_removals() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let at = |key: u64, archive: Uuid, offset: u64, size: usize| ArchiveEntry {
            key,
            archive,
            offset,
            size,
        };
        let changes = vec![
            (
                3,
                Change::Set(ChainEntry {
                    base: at(3, a, 16, 700),
                    pieces: vec![],
                    fragments: vec![],
                    fields: None,
                }),
            ),
            (9, Change::Removed),
            (
                12,
                Change::Set(ChainEntry {
                    base: at(12, b, 4096, 9000),
                    pieces: vec![],
                    fragments: vec![at(12, a, 800, 40), at(12, b, 99_999, 41)],
                    fields: None,
                }),
            ),
            // a partition in pieces, and one in pieces with fragments over them (F133)
            (
                13,
                Change::Set(ChainEntry {
                    base: at(13, a, 20_000, 1 << 20),
                    pieces: vec![at(13, a, 1_068_592, 1 << 20), at(13, b, 16, 512)],
                    fragments: vec![],
                    fields: None,
                }),
            ),
            (
                14,
                Change::Set(ChainEntry {
                    base: at(14, b, 3_000_000, 1 << 20),
                    pieces: vec![at(14, b, 4_048_592, 900_000)],
                    fragments: vec![at(14, a, 7, 33), at(14, a, 77, 34), at(14, b, 777, 35)],
                    fields: None,
                }),
            ),
            (
                u64::MAX,
                Change::Set(ChainEntry {
                    base: at(u64::MAX, a, 1, 2),
                    pieces: vec![],
                    fragments: vec![],
                    fields: None,
                }),
            ),
        ];
        let mut builder = PageBuilder::default();
        for (key, change) in &changes {
            assert!(builder.fits(change));
            builder.push(*key, change.clone());
        }
        let mut archives = ArchiveTable::default();
        let bytes = builder.encode(&mut archives);
        assert_eq!(bytes.len(), PAGE_SIZE);
        assert!(builder.is_empty(), "encoding empties the builder");
        // every entry reads back as it was pushed, found by its key
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        assert_eq!(view.len(), changes.len());
        for (key, change) in &changes {
            let index = view.find(*key).expect("a key the page holds");
            assert_eq!(&view.change(index, &archives.ids), change);
        }
        // and keys it does not hold are not found
        assert_eq!(view.find(4), None);
        assert_eq!(view.find(0), None);
        assert_eq!(view.lower_bound(10), 2);
        // a chain with no pieces leaves its flags as a page before pieces did, so every page
        // written before F133 reads as it was written
        let slot = |index: usize| 16 + index * 28;
        assert_eq!(bytes[slot(0) + 27], 0, "a whole record's flags are unchanged");
        assert_eq!(bytes[slot(2) + 27], 0, "a chain of fragments' flags are unchanged");
        assert_eq!(bytes[slot(3) + 27], 2 << 1, "a chain counts its pieces in its flags");
        assert_eq!(bytes[slot(1) + 27], 1, "a removal is its flag alone");
        // a flipped byte anywhere is refused
        let mut torn = bytes.clone();
        torn[2000] ^= 1;
        assert!(PageView::parse(&torn).is_err());
    }

    /// A page fills to its size and no further, and a chain too long for any page is told apart
    #[test]
    fn a_page_holds_what_fits() {
        let entry = Change::Set(ChainEntry {
            base: ArchiveEntry {
                key: 0,
                archive: Uuid::nil(),
                offset: 0,
                size: 1,
            },
            pieces: vec![],
            fragments: vec![],
            fields: None,
        });
        let mut builder = PageBuilder::default();
        let mut key = 0;
        while builder.fits(&entry) {
            builder.push(key, entry.clone());
            key += 1;
        }
        // 4080 bytes of 28 byte slots
        assert_eq!(key, 145);
        let record = ArchiveEntry {
            key: 0,
            archive: Uuid::nil(),
            offset: 0,
            size: 1,
        };
        let chain = |pieces: usize, fragments: usize| {
            Change::Set(ChainEntry {
                base: record,
                pieces: vec![record; pieces],
                fragments: vec![record; fragments],
                fields: None,
            })
        };
        assert!(!PageBuilder::fits_alone(&chain(0, 300)));
        assert!(PageBuilder::fits_alone(&entry));
        // a base continues in at most 127 pieces, which its flags count, with room for fragments
        // after them while the page holds the whole chain (F133)
        assert!(PageBuilder::fits_alone(&chain(127, 16)));
        assert!(!PageBuilder::fits_alone(&chain(128, 0)));
        assert!(!PageBuilder::fits_alone(&chain(127, 127)));
        // a fields record is one more later record, counted as the fragments are (F155)
        let with_fields = |pieces: usize, fragments: usize| match chain(pieces, fragments) {
            Change::Set(held) => Change::Set(held.with_fields(Some(record))),
            Change::Removed => Change::Removed,
        };
        assert_eq!(with_fields(0, 0).encoded_len(), entry.encoded_len() + 16);
        assert!(PageBuilder::fits_alone(&with_fields(0, 0)));
        // a page holds 253 later records beside one slot: a fields record past them is refused
        assert!(PageBuilder::fits_alone(&chain(127, 126)));
        assert!(!PageBuilder::fits_alone(&with_fields(127, 126)));
    }

    /// A partition's fields record reads back as its fields record, beside a whole record and beside
    /// pieces and fragments, and a chain without one leaves its slot as every page before it did
    /// (F155)
    #[test]
    fn a_page_round_trips_fields_records() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let at = |key: u64, archive: Uuid, offset: u64, size: usize| ArchiveEntry {
            key,
            archive,
            offset,
            size,
        };
        let changes = vec![
            // a whole record and a fields record in another archive, the case a merge writes
            (5, Change::Set(ChainEntry::single(at(5, a, 16, 16_720)).with_fields(Some(at(5, b, 64, 336))))),
            // a whole record alone, between two that have one
            (6, Change::Set(ChainEntry::single(at(6, a, 17_000, 700)))),
            // and a chain of pieces and fragments with one, which no writer makes but the page keeps
            (
                7,
                Change::Set(
                    ChainEntry {
                        base: at(7, a, 20_000, 1 << 20),
                        pieces: vec![at(7, a, 1_068_592, 1 << 20)],
                        fragments: vec![at(7, b, 900, 41), at(7, b, 1_900, 42)],
                        fields: None,
                    }
                    .with_fields(Some(at(7, b, 5_000, 300))),
                ),
            ),
        ];
        let mut builder = PageBuilder::default();
        for (key, change) in &changes {
            assert!(builder.fits(change));
            builder.push(*key, change.clone());
        }
        let mut archives = ArchiveTable::default();
        let bytes = builder.encode(&mut archives);
        // every entry reads back as it was pushed
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        for (key, change) in &changes {
            let index = view.find(*key).expect("a key the page holds");
            assert_eq!(&view.change(index, &archives.ids), change);
        }
        // the bit is set only where a fields record lies, its count of later records counting it
        let slot = |index: usize| 16 + index * 28;
        let first = |index: usize| u16::from_le_bytes([bytes[slot(index) + 24], bytes[slot(index) + 25]]);
        assert_eq!(first(0), super::FIELDS_BIT, "a fields record is the first entry's only later record");
        assert_eq!(bytes[slot(0) + 26], 1);
        assert_eq!(first(1) & super::FIELDS_BIT, 0, "a record with no fields record sets no bit");
        assert_eq!(bytes[slot(1) + 26], 0);
        assert_eq!(first(2), super::FIELDS_BIT | 1, "the third entry's records start after the first's");
        assert_eq!(bytes[slot(2) + 26], 4);
        assert_eq!(bytes[slot(2) + 27], 1 << 1, "its pieces are counted as they were");
    }

    /// A page as a build before fields records encoded it reads back with none: its bytes, laid out
    /// by hand, are what that build wrote (F155)
    #[test]
    fn a_page_written_before_fields_records_reads_as_it_did() {
        let archive = Uuid::new_v4();
        let mut archives = ArchiveTable::default();
        let number = archives.number(archive);
        // one entry, key 9, a base at 32 of 400 bytes and one fragment at 4096 of 50
        let mut bytes = vec![0u8; PAGE_SIZE];
        bytes[8..10].copy_from_slice(&1u16.to_le_bytes());
        bytes[10..12].copy_from_slice(&1u16.to_le_bytes());
        let slot = 16;
        bytes[slot..slot + 8].copy_from_slice(&9u64.to_le_bytes());
        bytes[slot + 8..slot + 16].copy_from_slice(&32u64.to_le_bytes());
        bytes[slot + 16..slot + 20].copy_from_slice(&number.to_le_bytes());
        bytes[slot + 20..slot + 24].copy_from_slice(&400u32.to_le_bytes());
        bytes[slot + 24..slot + 26].copy_from_slice(&0u16.to_le_bytes());
        bytes[slot + 26] = 1;
        bytes[slot + 27] = 0;
        let fragment = 16 + 28;
        bytes[fragment..fragment + 8].copy_from_slice(&4096u64.to_le_bytes());
        bytes[fragment + 8..fragment + 12].copy_from_slice(&number.to_le_bytes());
        bytes[fragment + 12..fragment + 16].copy_from_slice(&50u32.to_le_bytes());
        let checksum = super::page_checksum(&bytes);
        bytes[..8].copy_from_slice(&checksum.to_le_bytes());
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        let at = |offset: u64, size: usize| ArchiveEntry {
            key: 9,
            archive,
            offset,
            size,
        };
        let expected = Change::Set(ChainEntry {
            base: at(32, 400),
            pieces: vec![],
            fragments: vec![at(4096, 50)],
            fields: None,
        });
        assert_eq!(view.change(0, &archives.ids), expected);
        // and the same chain encoded today is the same bytes
        let mut builder = PageBuilder::default();
        builder.push(9, expected);
        let mut again = ArchiveTable::default();
        again.number(archive);
        assert_eq!(builder.encode(&mut again), bytes, "a chain with no fields record encodes as it always did");
    }

    /// The most pieces a page holds for one partition read back as pieces, and its fragments after
    /// them as fragments (F133)
    #[test]
    fn a_page_reads_back_a_bases_most_pieces() {
        let archive = Uuid::new_v4();
        let at = |offset: u64| ArchiveEntry {
            key: 7,
            archive,
            offset,
            size: 1 << 20,
        };
        let change = Change::Set(ChainEntry {
            base: at(16),
            pieces: (1..=127).map(|n| at(16 + n * (1 << 21))).collect(),
            fragments: (0..16).map(|n| at(1 << 40 | n)).collect(),
            fields: None,
        });
        let mut builder = PageBuilder::default();
        assert!(builder.fits(&change));
        builder.push(7, change.clone());
        let mut archives = ArchiveTable::default();
        let bytes = builder.encode(&mut archives);
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        let index = view.find(7).expect("the key the page holds");
        assert_eq!(view.change(index, &archives.ids), change);
    }
}
