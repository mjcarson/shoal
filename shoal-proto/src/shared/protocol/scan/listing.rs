//! A bucket's listing as a client reads it ([F158](../../../../../docs/src/features/bucket-listing-on-the-shard.md))
//!
//! A listing's page is answered in rows of its own kind: each chunk's root is a [`GetRows`] of
//! [`ListedObject`]s, the entries of some `ObjectMeta` rows and which row each run of them came from,
//! under a chunk head of kind [`ChunkKind::Entries`]. This is the client's reader of such a body, a
//! [`RowsPage`] held to that kind and every entry to what a put admits.
//!
//! # Invariants
//!
//! **No entry is handed out before every chunk and every entry of its page has validated**, as
//! [`RowsPage`] holds a page of rows, and a chunk of a table's rows in a listing's answer, or of
//! entries in a table's, refuses the whole page.
//!
//! [`GetRows`]: crate::shared::responses::GetRows

use rkyv::util::AlignedVec;

use super::{ChunkKind, PageExpect, PartitionBodyError, RowsPage};
use crate::shared::listing::{ArchivedListedObject, ListedObject};

/// A listing's page, every chunk and entry of it validated
///
/// The only way to one is [`ListingPage::read`], which refuses the whole body if any of it is wrong,
/// so holding one means every entry in it may be handed out.
pub struct ListingPage {
    /// The page, as the rows of entries it is
    rows: RowsPage<ListedObject>,
}

impl ListingPage {
    /// Read a listing's body, refusing all of it unless every chunk is of entries and every entry is
    /// one a put could have made
    ///
    /// # Arguments
    ///
    /// * `body` - The body, landed at the start of a buffer aligned to sixteen
    /// * `expect` - What the answer's head says of it, and what its page may hold
    ///
    /// # Errors
    ///
    /// Every rule a page of rows is held to, a chunk of another kind, and an entry with an empty
    /// path, or a path or a content type past what a put admits, by name and by where.
    pub fn read(body: AlignedVec, expect: &PageExpect) -> Result<Self, PartitionBodyError> {
        // a page of rows of the listing's kind, each entry held to what a put admits
        let rows = RowsPage::read_as(body, expect, ChunkKind::Entries, true, ArchivedListedObject::check)?;
        Ok(ListingPage { rows })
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

    /// How many rows its entries came from
    #[must_use]
    pub fn rows(&self) -> u32 {
        self.rows.partitions()
    }

    /// Every entry it hands out, in its rows' key order, read where it lies
    pub fn entries(&self) -> impl Iterator<Item = &ArchivedListedObject> {
        self.rows.rows()
    }

    /// Every entry it hands out, deserialized, in order
    ///
    /// # Errors
    ///
    /// Fails if an entry cannot be deserialized, which a validated entry only fails for an allocation.
    pub fn into_entries(self) -> Result<Vec<ListedObject>, rkyv::rancor::Error> {
        self.rows.into_rows()
    }
}

#[cfg(test)]
mod tests {
    use super::super::{padding_of, ChunkHead};
    use super::*;
    use crate::shared::objects::MAX_PATH_BYTES;
    use crate::shared::responses::{GetRows, RowGroup};

    /// An entry of a path
    ///
    /// # Arguments
    ///
    /// * `path` - Its path
    fn listed(path: &str) -> ListedObject {
        ListedObject {
            path: path.to_owned(),
            object: 7,
            content_version: 1,
            size: 10,
            created_ms: 1,
            modified_ms: 2,
            content_type: "text/plain".to_owned(),
        }
    }

    /// The bytes a node writes of some rows' entries as one chunk of a kind
    ///
    /// # Arguments
    ///
    /// * `groups` - Each row's key and its entries' paths
    /// * `through` - The key the chunk ends, if it ends one
    /// * `kind` - The chunk's kind
    fn chunk(groups: &[(u64, &[&str])], through: Option<u64>, kind: ChunkKind) -> Vec<u8> {
        let rows = GetRows {
            rows: groups
                .iter()
                .flat_map(|(_, paths)| paths.iter().map(|path| listed(path)))
                .collect::<Vec<_>>(),
            groups: groups
                .iter()
                .map(|(key, paths)| RowGroup {
                    partition: *key,
                    len: paths.len() as u64,
                })
                .collect(),
        };
        let root = rkyv::to_bytes::<rkyv::rancor::Error>(&rows).expect("entries archive");
        // truncation cannot happen: a test's chunk is a few hundred bytes
        #[allow(clippy::cast_possible_truncation)]
        let mut head = ChunkHead::entries(root.len() as u32, rows.rows.len() as u32, through);
        head.kind = kind;
        let mut bytes = head.encode().to_vec();
        bytes.extend_from_slice(&root);
        bytes.resize(bytes.len() + padding_of(root.len()), 0);
        bytes
    }

    /// A body of chunks, aligned as a client's is, and what its answer would say of it
    ///
    /// # Arguments
    ///
    /// * `chunks` - The chunks
    /// * `rows` - The rows their entries came from
    /// * `entries` - Their entries
    /// * `reached` - The last key the page covered
    fn page(chunks: &[Vec<u8>], rows: u32, entries: u32, reached: u64) -> (AlignedVec, PageExpect) {
        let mut body = AlignedVec::new();
        for chunk in chunks {
            body.extend_from_slice(chunk);
        }
        // truncation cannot happen: a test's body has a few chunks
        #[allow(clippy::cast_possible_truncation)]
        let expect = PageExpect {
            layout: 0,
            body_len: body.len() as u64,
            chunks: chunks.len() as u32,
            partitions: rows,
            rows: entries,
            reached: Some(reached),
            max_body: body.len() as u64,
            cut: false,
        };
        (body, expect)
    }

    /// A listing's body hands out every entry of its rows in order, colliding paths both
    #[test]
    fn a_listings_page_hands_out_its_entries_in_order() {
        let chunks = [
            chunk(&[(10, &["a", "b"]), (20, &["c"])], Some(20), ChunkKind::Entries),
            chunk(&[(30, &["d"])], Some(30), ChunkKind::Entries),
        ];
        let (body, expect) = page(&chunks, 3, 4, 30);
        let read = ListingPage::read(body, &expect).expect("a listing a client reads");
        assert_eq!((read.len(), read.rows()), (4, 3));
        let paths: Vec<String> = read.into_entries().unwrap().into_iter().map(|entry| entry.path).collect();
        assert_eq!(paths, ["a", "b", "c", "d"]);
    }

    /// A listing's answer whose chunks are not entries, or whose entries do not validate, hands out
    /// no entry
    #[test]
    fn a_listing_chunk_that_does_not_validate_hands_out_no_entry() {
        // a chunk of a table's rows in a listing's answer
        let chunks = [chunk(&[(10, &["a"])], Some(10), ChunkKind::Rows)];
        let (body, expect) = page(&chunks, 1, 1, 10);
        assert!(ListingPage::read(body, &expect).is_err());
        // and a chunk of entries in a table's answer
        let chunks = [chunk(&[(10, &["a"])], Some(10), ChunkKind::Entries)];
        let (body, expect) = page(&chunks, 1, 1, 10);
        assert!(RowsPage::<ListedObject>::read(body, &expect).is_err());
        // an entry no put could make: an empty path, or a path past a put's bound
        let long = "p".repeat(MAX_PATH_BYTES + 1);
        for path in ["", long.as_str()] {
            let chunks = [chunk(&[(10, &["a", path])], Some(10), ChunkKind::Entries)];
            let (body, expect) = page(&chunks, 1, 2, 10);
            assert!(ListingPage::read(body, &expect).is_err(), "{} bytes of path", path.len());
        }
        // a count its answer did not declare
        let chunks = [chunk(&[(10, &["a"])], Some(10), ChunkKind::Entries)];
        let (body, expect) = page(&chunks, 1, 2, 10);
        assert!(ListingPage::read(body, &expect).is_err());
    }

    /// No byte of a listing's body, flipped, panics its reader, and none makes it hand out a page its
    /// answer did not describe
    #[test]
    fn every_byte_of_a_listings_body_flipped_never_panics() {
        let chunks = [
            chunk(&[(10, &["alpha", "beta"]), (20, &["gamma"])], Some(20), ChunkKind::Entries),
            chunk(&[(30, &["delta"])], Some(30), ChunkKind::Entries),
        ];
        let (clean, expect) = page(&chunks, 3, 4, 30);
        for at in 0..clean.len() {
            for bit in 0..8 {
                let mut body = AlignedVec::new();
                body.extend_from_slice(&clean);
                body[at] ^= 1 << bit;
                if let Ok(read) = ListingPage::read(body, &expect) {
                    // what still reads is a page of the entries its answer named, each one a put admits
                    assert_eq!(read.len(), 4);
                    assert!(read.entries().all(|entry| entry.check().is_ok()));
                }
            }
        }
    }
}
