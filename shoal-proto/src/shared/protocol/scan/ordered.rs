//! An ordered page's entries as a client reads them ([F166](../../../../../docs/src/features/ordered-pages.md))
//!
//! An ordered page of entries is answered in rows of their own kind: each chunk's root is a `GetRows` of
//! [`OrderedEntry`]s under a chunk head of kind [`ChunkKind::OrderedEntries`], a group an entry naming its
//! partition. This is the client's reader of such a body: a [`RowsPage`] held to that kind, every entry to
//! what an index could hold, its group to its own identity, and the entries to the page's range, strictly
//! ascending.
//!
//! # Invariants
//!
//! **No entry is handed out before every chunk and every entry of its page has validated**, as
//! [`RowsPage`] holds a page of rows: an entry out of order, outside the range its page asked for, or
//! under another partition's group refuses the whole page.

use rkyv::util::AlignedVec;

use super::{ChunkKind, PageExpect, PartitionBodyError, RowsPage};
use crate::shared::ordered::{ArchivedOrderedEntry, OrderedEntry};

/// An ordered page's entries, every chunk and entry of it validated
///
/// The only way to one is [`OrderedPage::read`], which refuses the whole body if any of it is wrong.
pub struct OrderedPage {
    /// The page, as the rows of entries it is
    rows: RowsPage<OrderedEntry>,
}

impl OrderedPage {
    /// Read an ordered page's body of entries, refusing all of it unless every chunk is of ordered entries,
    /// every entry one an index could hold under its own partition's group, and the entries strictly
    /// ascending within the range the page read
    ///
    /// # Arguments
    ///
    /// * `body` - The body, landed at the start of a buffer aligned to sixteen
    /// * `expect` - What the answer's head says of it, and what its page may hold
    /// * `from` - The least encoding the page read, inclusive
    /// * `upper` - The least encoding past what the page read
    ///
    /// # Errors
    ///
    /// Every rule a page of rows is held to but its keys' order, a chunk of another kind, an entry no
    /// index could hold, one whose group names another partition, and one out of order or outside the
    /// range, by name.
    pub fn read(body: AlignedVec, expect: &PageExpect<'_>, from: &[u8], upper: &[u8]) -> Result<Self, PartitionBodyError> {
        // a page of rows of the ordered entries' kind, in its index's order, each entry what an index holds
        let rows = RowsPage::read_as(body, expect, ChunkKind::OrderedEntries, false, |_, entry: &ArchivedOrderedEntry| {
            entry.check()
        })?;
        // each entry under its own partition's group, ascending, within the range its page read
        let malformed = |why: &'static str| PartitionBodyError::Malformed {
            chunk: 0,
            offset: 0,
            why,
        };
        let mut previous: Option<&[u8]> = None;
        for (key, entry) in rows.keyed_rows() {
            let entry: &ArchivedOrderedEntry = entry;
            if key != entry.id.to_native() {
                return Err(malformed("an ordered entry is under another partition's group"));
            }
            let encoding = entry.encoding.as_slice();
            if encoding < from || encoding >= upper {
                return Err(malformed("an ordered entry is outside the range its page read"));
            }
            if previous.is_some_and(|previous| encoding <= previous) {
                return Err(malformed("an ordered page's entries are not strictly ascending"));
            }
            previous = Some(encoding);
        }
        Ok(OrderedPage { rows })
    }

    /// How many entries it hands out
    #[must_use]
    pub fn len(&self) -> u32 {
        self.rows.len()
    }

    /// Whether it hands out no entry
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Every entry it hands out, in order, read where it lies
    pub fn entries(&self) -> impl Iterator<Item = &ArchivedOrderedEntry> {
        self.rows.rows()
    }

    /// Every entry it hands out, deserialized, in order
    ///
    /// # Errors
    ///
    /// Fails if an entry cannot be deserialized, which a validated one only fails for an allocation.
    pub fn into_entries(self) -> Result<Vec<OrderedEntry>, rkyv::rancor::Error> {
        self.rows.into_rows()
    }
}

#[cfg(test)]
mod tests {
    use super::super::rows::chunk_of;
    use super::super::{ChunkHead, PageExpect, PageKeys, CHUNK_HEAD_LEN};
    use super::*;
    use crate::shared::responses::{GetRows, RowGroup};

    /// An entry of tablet 7 on a day
    fn entry(day: u8) -> OrderedEntry {
        OrderedEntry {
            encoding: vec![0, 7, 1, day],
            id: (7u64 << 52) | (u64::from(day) * 977),
            cover: vec![day],
        }
    }

    /// A body of some entries as one chunk of ordered entries, a group an entry, with what to expect of it
    ///
    /// # Arguments
    ///
    /// * `entries` - The entries
    /// * `groups` - Each entry's group's partition
    fn body_of(entries: Vec<OrderedEntry>, groups: Vec<u64>) -> (AlignedVec, PageExpect<'static>) {
        let count = entries.len() as u32;
        let got = GetRows {
            rows: entries,
            groups: groups.into_iter().map(|partition| RowGroup { partition, len: 1 }).collect(),
        };
        let mut bytes = chunk_of(&got, None);
        // the head relabelled as the ordered entries' kind
        let mut head = [0u8; CHUNK_HEAD_LEN];
        head.copy_from_slice(&bytes[..CHUNK_HEAD_LEN]);
        let decoded = ChunkHead::decode(&head).expect("a head");
        let relabelled = ChunkHead {
            kind: ChunkKind::OrderedEntries,
            ..decoded
        };
        bytes[..CHUNK_HEAD_LEN].copy_from_slice(&relabelled.encode());
        let mut body = AlignedVec::new();
        body.extend_from_slice(&bytes);
        let expect = PageExpect {
            layout: 0,
            body_len: body.len() as u64,
            chunks: 1,
            partitions: count,
            rows: count,
            reached: Some(7u64 << 52),
            max_body: 1 << 20,
            cut: false,
            keys: PageKeys::ANY,
        };
        (body, expect)
    }

    /// A page's entries in order, inside its range, are handed out whole
    #[test]
    fn an_ordered_page_hands_out_its_entries_in_order() {
        let entries = vec![entry(1), entry(4), entry(9)];
        let groups = entries.iter().map(|entry| entry.id).collect();
        let (body, expect) = body_of(entries.clone(), groups);
        let page = OrderedPage::read(body, &expect, &[0, 7, 1], &[0, 7, 2]).expect("the page reads");
        assert_eq!(page.len(), 3);
        assert_eq!(page.into_entries().expect("entries"), entries);
    }

    /// An entry out of order, outside its page's range, under another partition's group, or no index could
    /// hold refuses the whole page
    #[test]
    fn an_ordered_page_that_cannot_be_right_hands_out_nothing() {
        let read = |entries: Vec<OrderedEntry>, groups: Option<Vec<u64>>, from: &[u8], upper: &[u8]| {
            let groups = groups.unwrap_or_else(|| entries.iter().map(|entry| entry.id).collect());
            let (body, expect) = body_of(entries, groups);
            OrderedPage::read(body, &expect, from, upper).map(|_| ())
        };
        let range = (&[0u8, 7, 1][..], &[0u8, 7, 2][..]);
        assert!(read(vec![entry(4), entry(1)], None, range.0, range.1).is_err(), "out of order");
        assert!(read(vec![entry(4), entry(4)], None, range.0, range.1).is_err(), "twice");
        assert!(read(vec![entry(4)], None, &[0, 7, 1, 5], range.1).is_err(), "below its range");
        assert!(read(vec![entry(4)], None, range.0, &[0, 7, 1, 4]).is_err(), "at its upper bound");
        assert!(read(vec![entry(4)], Some(vec![entry(5).id]), range.0, range.1).is_err(), "another group");
        let mut stray = entry(4);
        stray.id = 8u64 << 52;
        assert!(read(vec![stray.clone()], Some(vec![stray.id]), range.0, range.1).is_err(), "another tablet");
    }

    /// An ordered page's entries of its tablet are refused whole when its page asked another tablet, or
    /// its answer refused the one it asked, and read when it asked theirs (item 431)
    #[test]
    fn an_ordered_page_holding_an_entry_outside_what_it_asked_hands_out_nothing() {
        use super::super::{ScanRefusal, TabletSet};
        use crate::shared::protocol::error::ErrorCode;
        let read = |tablets: &TabletSet, refusals: &[ScanRefusal]| {
            let entries = vec![entry(1), entry(4)];
            let groups = entries.iter().map(|entry| entry.id).collect();
            let (body, expect) = body_of(entries, groups);
            let expect = PageExpect {
                keys: PageKeys {
                    tablets,
                    refusals,
                    cursors: &[],
                },
                ..expect
            };
            match OrderedPage::read(body, &expect, &[0, 7, 1], &[0, 7, 2]) {
                Ok(page) => Ok(page.len()),
                Err(PartitionBodyError::Malformed { why, .. }) => Err(why),
                Err(other) => panic!("refused for another reason than a key: {other}"),
            }
        };
        let (seven, eight): (TabletSet, TabletSet) = ([7u16].into_iter().collect(), [8u16].into_iter().collect());
        let refused = [ScanRefusal {
            tablet: 7,
            code: ErrorCode::HostedElsewhere,
        }];
        assert_eq!(read(&seven, &[]), Ok(2));
        assert_eq!(read(&eight, &[]), Err("a row's partition is in a tablet its page did not ask"));
        assert_eq!(read(&seven, &refused), Err("a row's partition is in a tablet its answer refused"));
    }

    /// Every byte of an ordered page's body flipped is refused or read, and never panics
    #[test]
    fn every_byte_of_an_ordered_pages_body_flipped_never_panics() {
        let entries = vec![entry(1), entry(4)];
        let groups = entries.iter().map(|entry| entry.id).collect();
        let (body, expect) = body_of(entries, groups);
        for at in 0..body.len() {
            let mut flipped = AlignedVec::new();
            flipped.extend_from_slice(&body);
            flipped[at] ^= 0x41;
            let _ = OrderedPage::read(flipped, &expect, &[0, 7, 1], &[0, 7, 2]);
        }
    }
}
