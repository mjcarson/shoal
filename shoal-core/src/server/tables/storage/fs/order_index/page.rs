//! An order index's pages: 4 KiB, slotted, checked once and walked in place
//! ([F162](../../../../../../../docs/src/features/order-index-storage.md))
//!
//! X21's spike parsed a page into owned entries, a boxed key and a boxed cover each, and its merges
//! parsed sixteen at once; a poll that did so ran to a millisecond and a half. A page here keeps its
//! entries' offsets at its end, so a page read from a device is checked once, every length and
//! offset held to the bytes it uses, and then read where it lies: a lookup binary-searches its
//! offsets, and a merge walks it entry by entry, copying an entry's bytes only into the page it writes.
//!
//! ```text
//! page     [checksum u64][count u16][used u16][kind u8][reserved 3][entry]...[zeros][offset u16]...
//! entry    [key length u16][entry kind u8][cover length u8][key][id u64, live only][cover, live only]
//! ```
//!
//! An entry's offset is at `PAGE - 2 × (index + 1)`, so the first entry's is the page's last two
//! bytes. Entries lie back to back from the head, in key order, the first at [`HEAD`]. The checksum
//! is over every byte after it.

use gxhash::GxHasher;
use std::hash::Hasher;

use super::key::{EntryRef, MAX_COVER, MAX_KEY};

/// A page's size, a device block's multiple
pub const PAGE: usize = 4096;

/// A page's head: its checksum, its count, the bytes it uses, its kind and three reserved
pub const HEAD: usize = 16;

/// A page of entries
pub const KIND_DATA: u8 = 1;

/// A page of a run's directory: the first key of each of its data pages
pub const KIND_DIRECTORY: u8 = 2;

/// A page of a run's filter's words
pub const KIND_FILTER: u8 = 3;

/// A run's last page, holding its counts
pub const KIND_TRAILER: u8 = 4;

/// An index's manifest
pub const KIND_MANIFEST: u8 = 5;

/// An index's tablets pending their entries made again ([F165](../../../../../../../docs/src/features/order-index-carried.md))
pub const KIND_PENDING: u8 = 6;

/// An entry naming a live partition
const ENTRY_LIVE: u8 = 0;

/// An entry naming a removed partition
const ENTRY_REMOVED: u8 = 1;

/// A directory's entry: a key alone
const ENTRY_KEY: u8 = 2;

/// An entry's head: its key's length, its kind and its cover's length
const ENTRY_HEAD: usize = 4;

/// The checksum of a page's bytes after its own
///
/// # Arguments
///
/// * `page` - A whole page
#[must_use]
pub fn checksum(page: &[u8]) -> u64 {
    // gxhash's fixed default, so a page written before a restart checks the same after it
    let mut hasher = GxHasher::default();
    hasher.write(&page[8..]);
    hasher.finish()
}

/// Write a page's head and checksum, its body already in place
///
/// # Arguments
///
/// * `page` - A whole page
/// * `count` - What its body counts
/// * `used` - The bytes its head and body use from its start
/// * `kind` - What kind of page it is
pub fn seal(page: &mut [u8], count: u16, used: u16, kind: u8) {
    // the head, then the checksum over everything after it
    page[8..10].copy_from_slice(&count.to_le_bytes());
    page[10..12].copy_from_slice(&used.to_le_bytes());
    page[12] = kind;
    page[13..16].fill(0);
    let sum = checksum(page);
    page[..8].copy_from_slice(&sum.to_le_bytes());
}

/// A page's head, checked against its checksum and its kind
///
/// Returns the page's count and the bytes it uses.
///
/// # Arguments
///
/// * `page` - A page's bytes
/// * `kind` - The kind it must be
pub fn check_head(page: &[u8], kind: u8) -> Result<(usize, usize), &'static str> {
    // a whole page, its checksum over everything after it
    if page.len() != PAGE {
        return Err("a page that is not 4 KiB");
    }
    let stored = u64::from_le_bytes([page[0], page[1], page[2], page[3], page[4], page[5], page[6], page[7]]);
    if checksum(page) != stored {
        return Err("a page whose checksum fails");
    }
    // the kind it was asked for, and nothing in its reserved bytes
    if page[12] != kind {
        return Err("a page of another kind");
    }
    if page[13..16] != [0, 0, 0] {
        return Err("a page whose reserved bytes are not zero");
    }
    // its count and the bytes it uses, the second within the page
    let count = usize::from(u16::from_le_bytes([page[8], page[9]]));
    let used = usize::from(u16::from_le_bytes([page[10], page[11]]));
    if !(HEAD..=PAGE).contains(&used) {
        return Err("a page that says it uses more bytes than it has");
    }
    Ok((count, used))
}

/// A slotted page that was checked, read where it lies
#[derive(Debug, Clone, Copy)]
pub struct PageView<'a> {
    /// The page's bytes
    bytes: &'a [u8],
    /// How many entries it holds
    count: usize,
}

impl<'a> PageView<'a> {
    /// Check a slotted page whole before anything is read of it
    ///
    /// Every offset and length is held to the bytes the page says it uses, its entries must lie back
    /// to back from its head in strictly ascending key order, and each must be of a kind its page
    /// holds, so a page that passes can be read by index without any further bound.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The page
    /// * `kind` - [`KIND_DATA`] or [`KIND_DIRECTORY`]
    pub fn check(bytes: &'a [u8], kind: u8) -> Result<Self, &'static str> {
        // its head and checksum first
        let (count, used) = check_head(bytes, kind)?;
        // the offsets at the page's end, below which the entries must end
        if used + 2 * count > PAGE {
            return Err("a page whose entries and offsets overlap");
        }
        let mut expected = HEAD;
        let mut previous: Option<&[u8]> = None;
        for index in 0..count {
            // each entry starts where the one before it ended
            let at = PAGE - 2 * (index + 1);
            let offset = usize::from(u16::from_le_bytes([bytes[at], bytes[at + 1]]));
            if offset != expected || offset + ENTRY_HEAD > used {
                return Err("an entry that does not start where the one before it ended");
            }
            // its head's lengths, held to their bounds and to the page
            let key_len = usize::from(u16::from_le_bytes([bytes[offset], bytes[offset + 1]]));
            let (entry_kind, cover_len) = (bytes[offset + 2], usize::from(bytes[offset + 3]));
            if key_len > MAX_KEY {
                return Err("a key past its bound");
            }
            let body = match (kind, entry_kind) {
                (KIND_DATA, ENTRY_LIVE) => 8 + cover_len,
                (KIND_DATA, ENTRY_REMOVED) | (KIND_DIRECTORY, ENTRY_KEY) if cover_len == 0 => 0,
                _ => return Err("an entry of a kind its page does not hold"),
            };
            if cover_len > MAX_COVER {
                return Err("a cover past its bound");
            }
            let end = offset + ENTRY_HEAD + key_len + body;
            if end > used {
                return Err("an entry past the bytes its page uses");
            }
            // keys strictly ascending, or the page is not one a writer made
            let key = &bytes[offset + ENTRY_HEAD..offset + ENTRY_HEAD + key_len];
            if previous.is_some_and(|previous| previous >= key) {
                return Err("a page whose keys are not in order");
            }
            previous = Some(key);
            expected = end;
        }
        // the entries end exactly where the page says it stops using bytes
        if expected != used {
            return Err("a page whose entries do not fill what it says it uses");
        }
        Ok(PageView { bytes, count })
    }

    /// A page that was checked before, read again without checking it
    ///
    /// # Arguments
    ///
    /// * `bytes` - A page [`PageView::check`] passed
    #[must_use]
    pub fn trusted(bytes: &'a [u8]) -> Self {
        // the count from its head, which its check held to its bytes
        debug_assert_eq!(bytes.len(), PAGE);
        let count = usize::from(u16::from_le_bytes([bytes[8], bytes[9]]));
        PageView { bytes, count }
    }

    /// How many entries it holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.count
    }

    /// Where an entry starts
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below the page's count
    fn offset(&self, index: usize) -> usize {
        // its offset's two bytes, counted back from the page's end
        let at = PAGE - 2 * (index + 1);
        usize::from(u16::from_le_bytes([self.bytes[at], self.bytes[at + 1]]))
    }

    /// An entry's key, where it lies
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below the page's count
    #[must_use]
    pub fn key(&self, index: usize) -> &'a [u8] {
        // its length, then its bytes after the entry's head
        let offset = self.offset(index);
        let key_len = usize::from(u16::from_le_bytes([self.bytes[offset], self.bytes[offset + 1]]));
        &self.bytes[offset + ENTRY_HEAD..offset + ENTRY_HEAD + key_len]
    }

    /// An entry's key and what it says, where they lie
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below the page's count
    #[must_use]
    pub fn entry(&self, index: usize) -> (&'a [u8], EntryRef<'a>) {
        // the head's lengths, then the key, then the identity and cover of a live one
        let offset = self.offset(index);
        let key_len = usize::from(u16::from_le_bytes([self.bytes[offset], self.bytes[offset + 1]]));
        let (kind, cover_len) = (self.bytes[offset + 2], usize::from(self.bytes[offset + 3]));
        let key_end = offset + ENTRY_HEAD + key_len;
        let key = &self.bytes[offset + ENTRY_HEAD..key_end];
        let entry = if kind == ENTRY_LIVE {
            let mut id = [0u8; 8];
            id.copy_from_slice(&self.bytes[key_end..key_end + 8]);
            EntryRef::Live {
                id: u64::from_le_bytes(id),
                cover: &self.bytes[key_end + 8..key_end + 8 + cover_len],
            }
        } else {
            EntryRef::Removed
        };
        (key, entry)
    }

    /// The first entry whose key is at or above a key, or the count if none is
    ///
    /// # Arguments
    ///
    /// * `key` - The key sought
    #[must_use]
    pub fn lower_bound(&self, key: &[u8]) -> usize {
        // a binary search over the offsets, comparing keys where they lie
        let (mut low, mut high) = (0, self.count);
        while low < high {
            let middle = low + (high - low) / 2;
            if self.key(middle) < key {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// The entry holding a key, if this page holds it
    ///
    /// # Arguments
    ///
    /// * `key` - The key sought
    #[must_use]
    pub fn find(&self, key: &[u8]) -> Option<usize> {
        // the lower bound, if it is the key itself
        let at = self.lower_bound(key);
        (at < self.count && self.key(at) == key).then_some(at)
    }
}

/// A slotted page being filled, its buffer kept from page to page
#[derive(Debug)]
pub struct PageBuilder {
    /// The page's bytes, its entries from the head and its offsets from the end
    buf: Vec<u8>,
    /// What kind of page it builds
    kind: u8,
    /// The entries pushed
    count: usize,
    /// Where the next entry goes
    end: usize,
}

impl PageBuilder {
    /// An empty page of a kind
    ///
    /// # Arguments
    ///
    /// * `kind` - [`KIND_DATA`] or [`KIND_DIRECTORY`]
    #[must_use]
    pub fn new(kind: u8) -> Self {
        // one page's buffer, kept for every page this builds
        PageBuilder {
            buf: vec![0u8; PAGE],
            kind,
            count: 0,
            end: HEAD,
        }
    }

    /// Whether nothing was pushed since the last page was taken
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Whether an entry of these lengths fits beside what was pushed
    ///
    /// # Arguments
    ///
    /// * `key_len` - Its key's length
    /// * `body` - The bytes it carries after its key
    fn fits(&self, key_len: usize, body: usize) -> bool {
        // its bytes and one more offset, below the offsets already written
        self.end + ENTRY_HEAD + key_len + body + 2 * (self.count + 1) <= PAGE
    }

    /// Push an entry above every one pushed before it, if it fits; false if the page is full
    ///
    /// # Arguments
    ///
    /// * `key` - Its key, held to [`MAX_KEY`]
    /// * `entry` - What it says, its cover held to [`MAX_COVER`]
    pub fn push(&mut self, key: &[u8], entry: EntryRef<'_>) -> bool {
        // what it carries after its key
        let (kind, body, cover) = match entry {
            EntryRef::Live { cover, .. } => (ENTRY_LIVE, 8 + cover.len(), cover),
            EntryRef::Removed => (ENTRY_REMOVED, 0, &[][..]),
        };
        if !self.fits(key.len(), body) {
            return false;
        }
        // its head, its key, then its identity and cover if it is live
        let at = self.write_head(key, kind, cover.len());
        if let EntryRef::Live { id, cover } = entry {
            self.buf[at..at + 8].copy_from_slice(&id.to_le_bytes());
            self.buf[at + 8..at + 8 + cover.len()].copy_from_slice(cover);
        }
        self.end = at + body;
        true
    }

    /// Push a directory's key above every one pushed before it, if it fits; false if the page is full
    ///
    /// # Arguments
    ///
    /// * `key` - The key, held to [`MAX_KEY`]
    pub fn push_key(&mut self, key: &[u8]) -> bool {
        // a key alone
        if !self.fits(key.len(), 0) {
            return false;
        }
        self.end = self.write_head(key, ENTRY_KEY, 0);
        true
    }

    /// Write an entry's head, key and offset, returning where its body goes
    ///
    /// # Arguments
    ///
    /// * `key` - Its key
    /// * `kind` - Its entry kind
    /// * `cover_len` - Its cover's length
    fn write_head(&mut self, key: &[u8], kind: u8, cover_len: usize) -> usize {
        // its offset at the page's end, counted back by its index
        let at = PAGE - 2 * (self.count + 1);
        // truncation cannot happen: an offset is within a page, a key within MAX_KEY, a cover within a byte
        #[allow(clippy::cast_possible_truncation)]
        {
            self.buf[at..at + 2].copy_from_slice(&(self.end as u16).to_le_bytes());
            self.buf[self.end..self.end + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
            self.buf[self.end + 2] = kind;
            self.buf[self.end + 3] = cover_len as u8;
        }
        let key_at = self.end + ENTRY_HEAD;
        self.buf[key_at..key_at + key.len()].copy_from_slice(key);
        self.count += 1;
        key_at + key.len()
    }

    /// The first key pushed since the last page was taken
    #[must_use]
    pub fn first_key(&self) -> &[u8] {
        // the first entry starts at the head
        if self.count == 0 {
            return &[];
        }
        let key_len = usize::from(u16::from_le_bytes([self.buf[HEAD], self.buf[HEAD + 1]]));
        &self.buf[HEAD + ENTRY_HEAD..HEAD + ENTRY_HEAD + key_len]
    }

    /// The page's bytes, its head written, the gap between its entries and offsets zeroed and its
    /// checksum over the rest
    pub fn seal(&mut self) -> &[u8] {
        // zeros between the entries and the offsets, so a page's bytes are a function of its entries
        let offsets = PAGE - 2 * self.count;
        self.buf[self.end..offsets].fill(0);
        // truncation cannot happen: a count and an end are within a page
        #[allow(clippy::cast_possible_truncation)]
        seal(&mut self.buf, self.count as u16, self.end as u16, self.kind);
        &self.buf
    }

    /// Empty the page for the next, its buffer kept
    pub fn reset(&mut self) {
        // the bytes are overwritten as entries are pushed and zeroed at the seal
        self.count = 0;
        self.end = HEAD;
    }
}

#[cfg(test)]
mod tests {
    use super::{check_head, seal, PageBuilder, PageView, KIND_DATA, KIND_DIRECTORY, PAGE};
    use crate::server::tables::storage::fs::order_index::key::{EntryRef, MAX_COVER, MAX_KEY};

    /// A page of entries of every shape: live with and without a cover, removed, and long keys
    fn sample() -> Vec<u8> {
        let mut page = PageBuilder::new(KIND_DATA);
        for at in 0..60u32 {
            let key = [vec![0, 7], u64::from(at).to_be_bytes().to_vec()].concat();
            let entry = match at % 3 {
                0 => EntryRef::Live {
                    id: u64::from(at) << 8,
                    cover: &[1, 2, 3, 4, 5, 6, 7, 8],
                },
                1 => EntryRef::Live { id: 9, cover: &[] },
                _ => EntryRef::Removed,
            };
            assert!(page.push(&key, entry), "entry {at} fits");
        }
        page.seal().to_vec()
    }

    /// A page reads back every entry it was given, found by key and walked in order
    #[test]
    fn a_page_reads_back_every_entry_where_it_lies() {
        let bytes = sample();
        let view = PageView::check(&bytes, KIND_DATA).expect("a page a builder made");
        assert_eq!(view.len(), 60);
        for at in 0..60u32 {
            let key = [vec![0, 7], u64::from(at).to_be_bytes().to_vec()].concat();
            let index = view.find(&key).expect("its key");
            assert_eq!(index, at as usize);
            let (found, entry) = view.entry(index);
            assert_eq!(found, key.as_slice());
            match at % 3 {
                0 => assert_eq!(entry, EntryRef::Live { id: u64::from(at) << 8, cover: &[1, 2, 3, 4, 5, 6, 7, 8] }),
                1 => assert_eq!(entry, EntryRef::Live { id: 9, cover: &[] }),
                _ => assert_eq!(entry, EntryRef::Removed),
            }
        }
        // a key between two entries is not found, and its lower bound is the next
        let between = [vec![0, 7], 5u64.to_be_bytes().to_vec(), vec![0]].concat();
        assert_eq!(view.find(&between), None);
        assert_eq!(view.lower_bound(&between), 6);
        assert_eq!(view.lower_bound(&[0xff]), 60);
        assert_eq!(view.lower_bound(&[]), 0);
    }

    /// Every flipped byte of a page is refused, by its checksum or its checks, and none panics
    #[test]
    fn every_flipped_byte_of_a_page_is_refused() {
        let bytes = sample();
        for at in 0..PAGE {
            let mut flipped = bytes.clone();
            flipped[at] ^= 0x5a;
            assert!(PageView::check(&flipped, KIND_DATA).is_err(), "a page flipped at byte {at} was read");
        }
        // and a page of another kind is refused as one
        assert!(PageView::check(&bytes, KIND_DIRECTORY).is_err());
        assert!(PageView::check(&bytes[..PAGE - 1], KIND_DATA).is_err());
    }

    /// Bytes that pass the checksum but were never a page are refused without a panic
    ///
    /// Each case is a sample page with its head or an offset rewritten and its checksum made again, so
    /// only the page's own checks stand between it and a read past its bounds.
    #[test]
    fn a_page_whose_checksum_passes_is_still_held_to_its_bounds() {
        let base = sample();
        // a cheap deterministic stream of bytes, so the cases are the same on every run
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for case in 0..20_000 {
            let mut page = base.clone();
            // rewrite a few bytes of the head, the entries or the offsets
            for _ in 0..1 + case % 4 {
                // truncation cannot happen: a page is 4 KiB
                #[allow(clippy::cast_possible_truncation)]
                let at = (next() % PAGE as u64) as usize;
                page[at] = (next() & 0xff) as u8;
            }
            // with a count and a use taken from the stream now and then too
            if case % 5 == 0 {
                page[8..10].copy_from_slice(&((next() % 2_100) as u16).to_le_bytes());
                page[10..12].copy_from_slice(&((next() % 4_200) as u16).to_le_bytes());
            }
            let count = u16::from_le_bytes([page[8], page[9]]);
            let used = u16::from_le_bytes([page[10], page[11]]);
            seal(&mut page, count, used, KIND_DATA);
            // anything it says is read only if it holds together
            if let Ok(view) = PageView::check(&page, KIND_DATA) {
                for index in 0..view.len() {
                    let _ = view.entry(index);
                }
                let _ = view.lower_bound(&[0, 7, 0]);
            }
        }
    }

    /// A page holds an entry at both bounds, and a directory's keys alone
    #[test]
    fn a_page_holds_an_entry_at_its_bounds() {
        // the longest key and cover, three to a page
        let mut page = PageBuilder::new(KIND_DATA);
        let cover = vec![0xab; MAX_COVER];
        for at in 0..3u8 {
            let key = vec![at; MAX_KEY];
            assert!(page.push(&key, EntryRef::Live { id: 1, cover: &cover }));
        }
        assert!(!page.push(&[9; MAX_KEY], EntryRef::Removed), "a fourth fits nowhere");
        let bytes = page.seal().to_vec();
        let view = PageView::check(&bytes, KIND_DATA).expect("a page at its bounds");
        assert_eq!(view.entry(2).1, EntryRef::Live { id: 1, cover: &cover });
        assert_eq!(view.key(1), vec![1; MAX_KEY].as_slice());
        // a directory page holds keys alone, and a reset builder starts a fresh page
        page.reset();
        assert!(page.is_empty());
        let mut directory = PageBuilder::new(KIND_DIRECTORY);
        assert!(directory.push_key(&[1, 2]));
        assert!(directory.push_key(&[1, 3]));
        assert_eq!(directory.first_key(), &[1, 2]);
        let bytes = directory.seal().to_vec();
        let view = PageView::check(&bytes, KIND_DIRECTORY).expect("a directory page");
        assert_eq!(view.key(1), &[1, 3]);
        // an empty page's head is still checked
        let mut empty = vec![0u8; PAGE];
        seal(&mut empty, 0, 16, KIND_DATA);
        assert_eq!(check_head(&empty, KIND_DATA), Ok((0, 16)));
        assert_eq!(PageView::check(&empty, KIND_DATA).map(|view| view.len()), Ok(0));
    }
}
