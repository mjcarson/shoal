//! A scan's answer in rows, as a client reads it
//! ([F143](../../../../../docs/src/features/scan-rows.md))
//!
//! A scan is answered in rows unless it asks for partitions: each chunk's root is a get's answer,
//! [`GetRows`], the rows of some partitions and which partition each run of them came from, its
//! filter and its projection applied on the shard. This is the client's reader of such a body,
//! the twin of [`PartitionPage`](super::PartitionPage), held to the same rule.
//!
//! # Invariants
//!
//! **No byte of a body is read before its length is checked, and no row is handed out before
//! every chunk of its page has validated.** A [`RowsPage`] exists only once the whole body passed.
//!
//! **A root is validated as exactly its own bytes**, its depth bounded, and held to its head:
//! its rows are the head's, its groups cover exactly its rows, and its partitions' keys never
//! step back, within a chunk or across them, nor pass the last key its page covered.
//!
//! **Every key is one its page asked** ([`PageKeys`](super::PageKeys)): in a tablet the page asked
//! and its answer did not refuse, and on a keyed page never before its tablet's cursor
//! ([item 431](../../../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md)).

use std::marker::PhantomData;

use rkyv::bytecheck::CheckBytes;
use rkyv::util::AlignedVec;
use rkyv::Archive;

use super::{
    validate, ChunkHead, ChunkKind, PageExpect, PartitionBodyError, Root, CHUNK_ALIGN,
    CHUNK_HEAD_LEN, CHUNK_MIN_BYTES, PARTITION_MAX_DEPTH,
};
use crate::shared::partitions::PartitionValidator;
use crate::shared::responses::ArchivedGetRows;
#[cfg(test)]
use crate::shared::responses::GetRows;

/// A page's answer in rows, every chunk of it validated
///
/// The only way to one is [`RowsPage::read`], which refuses the whole body if any of it is wrong,
/// so holding one means every row in it may be handed out. Its rows are read where they lie in
/// the body, never copied.
pub struct RowsPage<P: Archive> {
    /// The body
    body: AlignedVec,
    /// Each chunk's root, in order
    roots: Vec<Root>,
    /// The rows it hands out
    rows: u32,
    /// The distinct partitions its rows came from
    partitions: u32,
    /// What its rows are
    row: PhantomData<P>,
}

impl<P> RowsPage<P>
where
    P: Archive,
    ArchivedGetRows<P>: rkyv::Portable + for<'a> CheckBytes<PartitionValidator<'a>>,
{
    /// Read a body in rows, refusing all of it unless every chunk is right
    ///
    /// # Arguments
    ///
    /// * `body` - The body, landed at the start of a buffer aligned to sixteen
    /// * `expect` - What the answer's head says of it, and what its page may hold
    ///
    /// # Errors
    ///
    /// Refuses a layout named for rows, the body's length and every chunk that breaks a rule, by
    /// name and by where, and every root that does not validate.
    pub fn read(body: AlignedVec, expect: &PageExpect<'_>) -> Result<Self, PartitionBodyError> {
        // a table's rows, each as its table's validation left it
        Self::read_as(body, expect, ChunkKind::Rows, true, |_, _| Ok(()))
    }

    /// Read a body in rows of an ordered page, whose partitions come in their order index's order rather
    /// than by key, refusing all of it unless every chunk is right
    /// ([F166](../../../../../docs/src/features/ordered-pages.md))
    ///
    /// Every rule [`RowsPage::read`] holds but the partitions' key order and the last key the page covered,
    /// which an ordered page's progress is not: its caller holds each row to its page's bounds by the
    /// encoding its table's derive makes of it.
    ///
    /// # Arguments
    ///
    /// * `body` - The body, landed at the start of a buffer aligned to sixteen
    /// * `expect` - What the answer's head says of it, and what its page may hold
    ///
    /// # Errors
    ///
    /// As [`RowsPage::read`].
    pub fn read_ordered(body: AlignedVec, expect: &PageExpect<'_>) -> Result<Self, PartitionBodyError> {
        // a table's rows, in the order their page read them
        Self::read_as(body, expect, ChunkKind::Rows, false, |_, _| Ok(()))
    }

    /// Read a body of chunks of one kind of rows, each row held to a check of its own, refusing all
    /// of it unless every chunk and every row is right
    ///
    /// What a listing's entries are read by too, as chunks of their own kind
    /// ([F158](../../../../../docs/src/features/bucket-listing-on-the-shard.md)).
    ///
    /// # Arguments
    ///
    /// * `body` - The body, landed at the start of a buffer aligned to sixteen
    /// * `expect` - What the answer's head says of it, and what its page may hold
    /// * `kind` - The kind every chunk of it is
    /// * `keyed` - Whether its partitions come in key order, within the last key its page covered; an
    ///   ordered page's come in its index's order instead (F166)
    /// * `check` - What each row is held to once its chunk validated, given its partition's key
    ///
    /// # Errors
    ///
    /// As [`RowsPage::read`], and a row its check refuses, by name and by where.
    #[allow(clippy::too_many_lines)]
    pub(super) fn read_as(
        body: AlignedVec,
        expect: &PageExpect<'_>,
        kind: ChunkKind,
        keyed: bool,
        check: impl Fn(u64, &<P as Archive>::Archived) -> Result<(), &'static str>,
    ) -> Result<Self, PartitionBodyError> {
        // an answer in rows names no partition layout: its rows' layout is its table's own
        if expect.layout != 0 {
            return Err(PartitionBodyError::UnknownLayout {
                layout: expect.layout,
            });
        }
        // the body's length, against what its page may hold and what its answer declared
        if expect.body_len > expect.max_body {
            return Err(PartitionBodyError::TooLarge {
                length: expect.body_len,
                bound: expect.max_body,
            });
        }
        let len = body.len() as u64;
        let malformed = |chunk: u32, offset: u64, why: &'static str| {
            Err(PartitionBodyError::Malformed { chunk, offset, why })
        };
        if len != expect.body_len {
            return malformed(0, 0, "the body is not the length its answer declared");
        }
        if len % CHUNK_ALIGN as u64 != 0 {
            return malformed(0, 0, "the body is not a whole number of sixteen byte blocks");
        }
        // what may be allocated is bounded by the body, never by a count alone
        if u64::from(expect.chunks) > len / CHUNK_MIN_BYTES as u64 {
            return malformed(0, 0, "the answer declares more chunks than its body can hold");
        }
        let mut roots = Vec::with_capacity(expect.chunks as usize);
        // the last partition a row came from, and how many distinct ones there were
        let mut previous: Option<u64> = None;
        let mut partitions: u64 = 0;
        let mut rows: u64 = 0;
        let mut offset: u64 = 0;
        let mut chunk: u32 = 0;
        while offset < len {
            if chunk == expect.chunks {
                return malformed(chunk, offset, "the body holds more chunks than its answer declared");
            }
            // the head, inside the body; every offset is below the body's length, so it fits a usize
            let start = offset as usize;
            let Some(head) = body.get(start..start + CHUNK_HEAD_LEN) else {
                return malformed(chunk, offset, "a chunk's head runs past the body");
            };
            let mut raw = [0u8; CHUNK_HEAD_LEN];
            raw.copy_from_slice(head);
            let head = match ChunkHead::decode(&raw) {
                Ok(head) => head,
                Err(why) => return malformed(chunk, offset, why),
            };
            // the root and its padding, inside the body
            if head.length == 0 {
                return malformed(chunk, offset, "a chunk's root is empty");
            }
            let root_start = offset + CHUNK_HEAD_LEN as u64;
            let root_end = root_start + u64::from(head.length);
            let end = root_start + head.padded();
            if end > len {
                return malformed(chunk, offset, "a chunk's root runs past the body");
            }
            let (root_start, root_end, end) = (root_start as usize, root_end as usize, end as usize);
            if body[root_end..end].iter().any(|byte| *byte != 0) {
                return malformed(chunk, offset, "a chunk's padding is not zero");
            }
            // what the head says of itself: the answer's kind of rows, never a partition, a piece of
            // one, or rows of another kind
            if head.kind != kind {
                return malformed(chunk, offset, "a chunk of another kind than its answer's");
            }
            if head.rows == 0 {
                return malformed(chunk, offset, "a chunk holds no rows");
            }
            if head.is_more() {
                return malformed(chunk, offset, "a chunk of rows says more of a piece follows");
            }
            if !head.is_through() && head.through != 0 {
                return malformed(chunk, offset, "a chunk names a key it does not end");
            }
            // the root, validated as exactly its own bytes, its depth bounded
            let got = match validate::<ArchivedGetRows<P>>(&body[root_start..root_end], PARTITION_MAX_DEPTH) {
                Ok(got) => got,
                Err(error) => {
                    return Err(PartitionBodyError::Invalid {
                        chunk,
                        offset,
                        error,
                    })
                }
            };
            // its rows are the head's, and its groups cover exactly them
            if got.rows.len() as u64 != u64::from(head.rows) {
                return malformed(chunk, offset, "a chunk's rows are not the rows its root holds");
            }
            let mut covered: u64 = 0;
            for group in got.groups.iter() {
                let (key, group_len) = (group.partition.to_native(), group.len.to_native());
                if group_len == 0 {
                    return malformed(chunk, offset, "a chunk names a partition it holds no row of");
                }
                // partitions come in key order, one that continues from the chunk before first, but an
                // ordered page's, which come in its index's order (F166)
                if keyed && previous.is_some_and(|previous| key < previous) {
                    return malformed(chunk, offset, "a page's rows are out of their partitions' key order");
                }
                if keyed && expect.reached.is_some_and(|reached| key > reached) {
                    return malformed(chunk, offset, "a row's partition is past the last key its page covered");
                }
                // and in a tablet its page asked and its answer did not refuse, from its cursor on (item 431)
                if let Err(why) = expect.keys.hold(key, keyed) {
                    return malformed(chunk, offset, why);
                }
                if previous != Some(key) {
                    partitions += 1;
                }
                previous = Some(key);
                covered = match covered.checked_add(group_len) {
                    Some(covered) => covered,
                    None => return malformed(chunk, offset, "a chunk's groups cover more rows than can be"),
                };
            }
            if covered != u64::from(head.rows) {
                return malformed(chunk, offset, "a chunk's groups do not cover exactly its rows");
            }
            // and every row to what its kind may hold under its partition's key, the groups covering
            // exactly the rows in order
            let mut rows_of_chunk = got.rows.iter();
            for group in got.groups.iter() {
                let key = group.partition.to_native();
                // the groups cover exactly the rows, so every count fits the rows there are
                let len = usize::try_from(group.len.to_native()).unwrap_or(usize::MAX);
                for row in rows_of_chunk.by_ref().take(len) {
                    if let Err(why) = check(key, row) {
                        return malformed(chunk, offset, why);
                    }
                }
            }
            // a chunk that ends a partition names the last one it holds rows of
            if head.is_through() && previous != Some(head.through) {
                return malformed(chunk, offset, "a chunk ends a key that is not its last partition's");
            }
            rows += u64::from(head.rows);
            roots.push(Root {
                start: root_start,
                len: root_end - root_start,
            });
            offset = end as u64;
            chunk += 1;
        }
        // and the body as a whole, against its answer
        if chunk != expect.chunks {
            return malformed(chunk, offset, "the body holds fewer chunks than its answer declared");
        }
        if partitions != u64::from(expect.partitions) {
            return malformed(chunk, offset, "the body's partitions are not those its answer declared");
        }
        if rows != u64::from(expect.rows) {
            return malformed(chunk, offset, "the body's rows are not those its answer declared");
        }
        Ok(RowsPage {
            body,
            roots,
            rows: expect.rows,
            partitions: expect.partitions,
            row: PhantomData,
        })
    }

    /// How many rows it hands out
    #[must_use]
    pub fn len(&self) -> u32 {
        self.rows
    }

    /// Whether it hands out no row
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// The chunks it was read from
    #[must_use]
    pub fn chunks(&self) -> usize {
        self.roots.len()
    }

    /// How many distinct partitions its rows came from
    #[must_use]
    pub fn partitions(&self) -> u32 {
        self.partitions
    }

    /// Every chunk's rows and groups, in order, read where they lie
    fn roots(&self) -> impl Iterator<Item = &ArchivedGetRows<P>> {
        self.roots.iter().map(|root| {
            // SAFETY: `read` validated exactly these bytes as `ArchivedGetRows<P>`, and the body
            // is owned here and never written after, so the root is still valid
            unsafe { rkyv::access_unchecked::<ArchivedGetRows<P>>(&self.body[root.start..root.start + root.len]) }
        })
    }

    /// Every row it hands out, in its partitions' order, read where it lies
    pub fn rows(&self) -> impl Iterator<Item = &<P as Archive>::Archived> {
        self.roots().flat_map(|got| got.rows.iter())
    }

    /// Every row it hands out beside the key of the partition it came from, in order
    pub fn keyed_rows(&self) -> impl Iterator<Item = (u64, &<P as Archive>::Archived)> {
        self.roots().flat_map(|got| {
            // each group's key, once for each row the group covers
            let keys = got
                .groups
                .iter()
                .flat_map(|group| std::iter::repeat_n(group.partition.to_native(), group.len.to_native() as usize));
            keys.zip(got.rows.iter())
        })
    }
}

impl<P> RowsPage<P>
where
    P: Archive,
    ArchivedGetRows<P>: rkyv::Portable + for<'a> CheckBytes<PartitionValidator<'a>>,
    <P as Archive>::Archived: rkyv::Deserialize<P, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    /// Every row it hands out, deserialized, in order
    ///
    /// # Errors
    ///
    /// Fails if a row cannot be deserialized, which a validated row only fails for an allocation.
    pub fn into_rows(self) -> Result<Vec<P>, rkyv::rancor::Error> {
        // as many rows as the page counted, each deserialized from where it lies
        let mut rows = Vec::with_capacity(self.rows as usize);
        for row in self.rows() {
            rows.push(rkyv::deserialize::<P, rkyv::rancor::Error>(row)?);
        }
        Ok(rows)
    }
}

/// The body a server writes of some rows as one chunk, for a test of the reader
///
/// # Arguments
///
/// * `rows` - The rows and their groups
/// * `through` - The key the chunk ends, if it ends one
#[cfg(test)]
pub(super) fn chunk_of<T>(rows: &GetRows<T>, through: Option<u64>) -> Vec<u8>
where
    T: Archive,
    GetRows<T>: for<'a> rkyv::Serialize<rkyv::api::high::HighSerializer<AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, rkyv::rancor::Error>>,
{
    let root = rkyv::to_bytes::<rkyv::rancor::Error>(rows).expect("rows archive");
    // truncation cannot happen: a test's chunk is a few hundred bytes
    #[allow(clippy::cast_possible_truncation)]
    let head = ChunkHead::rows(root.len() as u32, rows.rows.len() as u32, through);
    let mut bytes = head.encode().to_vec();
    bytes.extend_from_slice(&root);
    bytes.resize(bytes.len() + super::padding_of(root.len()), 0);
    bytes
}

#[cfg(test)]
mod tests {
    use super::super::PageKeys;
    use super::*;
    use crate::shared::responses::RowGroup;

    /// A body of some chunks, in a buffer aligned as a client's is
    ///
    /// # Arguments
    ///
    /// * `chunks` - The chunks' bytes
    fn body_of(chunks: &[Vec<u8>]) -> AlignedVec {
        let mut body = AlignedVec::new();
        for chunk in chunks {
            body.extend_from_slice(chunk);
        }
        body
    }

    /// What an answer's head says of a body of rows
    ///
    /// # Arguments
    ///
    /// * `body` - The body
    /// * `chunks` - Its chunks
    /// * `partitions` - Its distinct partitions
    /// * `rows` - Its rows
    /// * `reached` - The last key its page covered
    fn expect_of(body: &AlignedVec, chunks: u32, partitions: u32, rows: u32, reached: u64) -> PageExpect<'static> {
        PageExpect {
            layout: 0,
            body_len: body.len() as u64,
            chunks,
            partitions,
            rows,
            reached: Some(reached),
            max_body: body.len() as u64,
            cut: false,
            keys: PageKeys::ANY,
        }
    }

    /// Rows of some partitions, each a string
    ///
    /// # Arguments
    ///
    /// * `groups` - Each partition's key and its rows
    fn rows_of(groups: &[(u64, &[&str])]) -> GetRows<String> {
        GetRows {
            rows: groups.iter().flat_map(|(_, rows)| rows.iter().map(|row| (*row).to_owned())).collect(),
            groups: groups
                .iter()
                .map(|(partition, rows)| RowGroup {
                    partition: *partition,
                    len: rows.len() as u64,
                })
                .collect(),
        }
    }

    /// A body in rows hands its rows out in order, each beside its partition's key, a partition
    /// that spans two chunks counted once
    #[test]
    fn a_page_of_rows_hands_out_its_rows_in_order() {
        let first = chunk_of(&rows_of(&[(10, &["a", "b"]), (20, &["c"])]), None);
        let second = chunk_of(&rows_of(&[(20, &["d"]), (30, &["e"])]), Some(30));
        let body = body_of(&[first, second]);
        let expect = expect_of(&body, 2, 3, 5, 30);
        let page = RowsPage::<String>::read(body, &expect).expect("a body a client reads");
        assert_eq!((page.len(), page.chunks(), page.partitions()), (5, 2, 3));
        let keyed: Vec<(u64, String)> = page.keyed_rows().map(|(key, row)| (key, row.as_str().to_owned())).collect();
        assert_eq!(
            keyed,
            vec![
                (10, "a".to_owned()),
                (10, "b".to_owned()),
                (20, "c".to_owned()),
                (20, "d".to_owned()),
                (30, "e".to_owned())
            ]
        );
        assert_eq!(page.into_rows().unwrap(), vec!["a", "b", "c", "d", "e"]);
    }

    /// Every rule a body in rows is held to refuses the whole page when it is broken
    #[test]
    fn a_page_of_rows_that_breaks_a_rule_hands_out_none() {
        let good = || {
            vec![
                chunk_of(&rows_of(&[(10, &["a", "b"]), (20, &["c"])]), Some(20)),
                chunk_of(&rows_of(&[(30, &["e"])]), Some(30)),
            ]
        };
        let read = |chunks: &[Vec<u8>], change: fn(&mut PageExpect<'static>)| {
            let body = body_of(chunks);
            let mut expect = expect_of(&body, 2, 3, 4, 30);
            change(&mut expect);
            RowsPage::<String>::read(body, &expect).is_ok()
        };
        assert!(read(&good(), |_| {}));
        // what its answer says of it
        assert!(!read(&good(), |expect| expect.layout = 7));
        assert!(!read(&good(), |expect| expect.rows = 5));
        assert!(!read(&good(), |expect| expect.partitions = 2));
        assert!(!read(&good(), |expect| expect.chunks = 3));
        assert!(!read(&good(), |expect| expect.chunks = 1));
        assert!(!read(&good(), |expect| expect.max_body -= 16));
        assert!(!read(&good(), |expect| expect.body_len += 16));
        assert!(!read(&good(), |expect| expect.reached = Some(25)));
        // a head that lies: another kind, a count, a flag, a key it does not end
        for (at, value) in [(8usize, 2u8), (4, 9), (9, 2), (16, 9)] {
            let mut chunks = good();
            chunks[0][at] = value;
            assert!(!read(&chunks, |_| {}), "head byte {at}");
        }
        // partitions out of key order across chunks
        let mut chunks = good();
        chunks.swap(0, 1);
        assert!(!read(&chunks, |_| {}));
        // groups that do not cover their rows, and a group of no rows
        let lying = GetRows {
            rows: vec!["a".to_owned(), "b".to_owned()],
            groups: vec![RowGroup { partition: 10, len: 1 }],
        };
        assert!(!read(&[chunk_of(&lying, Some(10)), good().remove(1)], |expect| expect.rows = 3));
        let empty = GetRows {
            rows: vec!["a".to_owned()],
            groups: vec![RowGroup { partition: 10, len: 1 }, RowGroup { partition: 20, len: 0 }],
        };
        assert!(!read(&[chunk_of(&empty, Some(20)), good().remove(1)], |expect| expect.rows = 2));
        // padding that is not zero, and a body cut short
        let mut chunks = good();
        let last = chunks[0].len() - 1;
        chunks[0][last] = 1;
        assert!(!read(&chunks, |_| {}));
    }

    /// Why a body of one row a key is refused under what the fixture page asked, if it is
    ///
    /// # Arguments
    ///
    /// * `keys` - Each row's partition's key, ascending
    /// * `keyed` - Whether to read it as a keyed page's, or as an ordered page's
    fn held(keys: &[u64], keyed: bool) -> Result<(), &'static str> {
        let (page, answer) = super::super::held_page();
        // a row a key, the last chunk ending the last
        let rows: Vec<(u64, &[&str])> = keys.iter().map(|key| (*key, &["row"][..])).collect();
        let body = body_of(&[chunk_of(&rows_of(&rows), keys.last().copied())]);
        // truncation cannot happen: a test's page holds a few rows
        #[allow(clippy::cast_possible_truncation)]
        let expect = PageExpect {
            keys: PageKeys::of(&page, &answer),
            ..expect_of(&body, 1, keys.len() as u32, keys.len() as u32, answer.reached.unwrap())
        };
        let read = if keyed {
            RowsPage::<String>::read(body, &expect)
        } else {
            RowsPage::<String>::read_ordered(body, &expect)
        };
        match read {
            Ok(_) => Ok(()),
            Err(PartitionBodyError::Malformed { why, .. }) => Err(why),
            Err(other) => panic!("refused for another reason than a key: {other}"),
        }
    }

    /// A body holding a key in a tablet its page did not ask, or one its answer refused, or before its
    /// tablet's cursor, hands out none of its rows, and one at a cursor that cut its partition reads
    /// (item 431)
    #[test]
    fn a_page_holding_a_key_outside_what_it_asked_hands_out_none() {
        use crate::shared::placement::tablet_range;
        let (three, four, five, seven) = (tablet_range(3).0, tablet_range(4).0, tablet_range(5).0, tablet_range(7).0);
        // the fixture's answer is one its page could have
        let (page, answer) = super::super::held_page();
        answer.check_against(&page, u64::MAX).expect("the answer checks against its page");
        // past each cursor, and at the key of the partition the cut cursor left part way
        assert_eq!(held(&[three + 6, seven + 5, seven + 9], true), Ok(()));
        // a tablet the page did not ask, or one its answer refused, refused whole
        assert_eq!(held(&[three + 6, four + 1, seven + 9], true), Err("a row's partition is in a tablet its page did not ask"));
        assert_eq!(held(&[three + 6, five + 1, seven + 9], true), Err("a row's partition is in a tablet its answer refused"));
        // a key before its tablet's cursor, and the key of the partition its cursor ended
        assert_eq!(held(&[three + 4, seven + 9], true), Err("a row's partition is before its tablet's cursor"));
        assert_eq!(held(&[three + 5, seven + 9], true), Err("a row's partition is one its tablet's cursor already ended"));
        assert_eq!(held(&[seven + 4, seven + 9], true), Err("a row's partition is before its tablet's cursor"));
        // an ordered page's rows are held to its tablets, never to a key's cursor, which is no key of theirs
        assert_eq!(held(&[four + 1], false), Err("a row's partition is in a tablet its page did not ask"));
        assert_eq!(held(&[five + 1], false), Err("a row's partition is in a tablet its answer refused"));
        assert_eq!(held(&[three + 4, seven + 9], false), Ok(()));
    }

    /// No byte of a body in rows, flipped, panics its reader, and none makes it hand out a page
    /// its answer did not describe
    #[test]
    fn every_byte_of_a_body_in_rows_flipped_never_panics() {
        let chunks = vec![
            chunk_of(&rows_of(&[(10, &["alpha", "beta"]), (20, &["gamma"])]), Some(20)),
            chunk_of(&rows_of(&[(30, &["delta"])]), Some(30)),
        ];
        let clean = body_of(&chunks);
        let expect = expect_of(&clean, 2, 3, 4, 30);
        for at in 0..clean.len() {
            for bit in 0..8 {
                let mut body = AlignedVec::new();
                body.extend_from_slice(&clean);
                body[at] ^= 1 << bit;
                if let Ok(page) = RowsPage::<String>::read(body, &expect) {
                    // what still reads is a page of the rows and partitions its answer named
                    assert_eq!(page.len(), 4);
                    assert_eq!(page.rows().count(), 4);
                    assert_eq!(page.keyed_rows().count(), 4);
                }
            }
        }
    }
}
