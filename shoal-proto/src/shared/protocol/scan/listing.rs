//! A bucket's listing as a client reads it ([F158](../../../../../docs/src/features/bucket-listing-on-the-shard.md))
//!
//! A listing's page is answered in rows of its own kind: each chunk's root is a [`GetRows`] of
//! [`ListedObject`]s, the entries of some `ObjectMeta` rows and which row each run of them came from,
//! under a chunk head of kind [`ChunkKind::Entries`]. This is the client's reader of such a body, a
//! [`RowsPage`] held to that kind, every row to a tablet its page asked, and every entry to what a put
//! admits and to the row its path keys
//! ([item 431](../../../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md)).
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
    /// one a put could have made, under the row its path keys
    ///
    /// # Arguments
    ///
    /// * `body` - The body, landed at the start of a buffer aligned to sixteen
    /// * `expect` - What the answer's head says of it, and what its page may hold
    /// * `route_key` - The route key of the bucket's `ObjectMeta` rows' keys, which an entry's row is
    ///   named by
    ///
    /// # Errors
    ///
    /// Every rule a page of rows is held to, a chunk of another kind, an entry with an empty path, or
    /// a path or a content type past what a put admits, and an entry under a row its path does not
    /// key, by name and by where.
    pub fn read(body: AlignedVec, expect: &PageExpect<'_>, route_key: fn(u64) -> u64) -> Result<Self, PartitionBodyError> {
        // a page of rows of the listing's kind, each entry held to what a put admits and to its row
        let rows = RowsPage::read_as(body, expect, ChunkKind::Entries, true, |key, entry: &ArchivedListedObject| {
            entry.check_under(key, route_key)
        })?;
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
    use super::super::{padding_of, ChunkHead, PageKeys};
    use super::*;
    use crate::shared::objects::{path_key, MAX_PATH_BYTES};
    use crate::shared::responses::{GetRows, RowGroup};

    /// Two paths whose keys collide, found by `find_two_colliding_paths`: two entries of one row
    const COLLIDING: [&str; 2] = ["collide/22d356801e60df65", "collide/5345c5fb411b3ed4"];

    /// The route key these tests place a row by: its key as it is
    ///
    /// # Arguments
    ///
    /// * `key` - The row's key
    fn as_is(key: u64) -> u64 {
        key
    }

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

    /// The rows some paths are listed under, each keyed by its first path, in key order
    ///
    /// # Arguments
    ///
    /// * `rows` - Each row's paths
    fn keyed<'a>(rows: &[&'a [&'a str]]) -> Vec<(u64, &'a [&'a str])> {
        // each row under its first path's key, as a node keys it
        let mut keyed: Vec<(u64, &[&str])> = rows.iter().map(|paths| (path_key(paths[0]), *paths)).collect();
        keyed.sort_by_key(|(key, _)| *key);
        keyed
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
    fn page(chunks: &[Vec<u8>], rows: u32, entries: u32, reached: u64) -> (AlignedVec, PageExpect<'static>) {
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
            keys: PageKeys::ANY,
        };
        (body, expect)
    }

    /// A listing's body hands out every entry of its rows in order, colliding paths both
    #[test]
    fn a_listings_page_hands_out_its_entries_in_order() {
        let rows = keyed(&[&COLLIDING, &["c"], &["d"]]);
        let chunks = [
            chunk(&rows[..2], Some(rows[1].0), ChunkKind::Entries),
            chunk(&rows[2..], Some(rows[2].0), ChunkKind::Entries),
        ];
        let (body, expect) = page(&chunks, 3, 4, rows[2].0);
        let read = ListingPage::read(body, &expect, as_is).expect("a listing a client reads");
        assert_eq!((read.len(), read.rows()), (4, 3));
        let paths: Vec<String> = read.into_entries().unwrap().into_iter().map(|entry| entry.path).collect();
        let want: Vec<&str> = rows.iter().flat_map(|(_, paths)| paths.iter().copied()).collect();
        assert_eq!(paths, want);
    }

    /// A listing's answer whose chunks are not entries, or whose entries do not validate, hands out
    /// no entry
    #[test]
    fn a_listing_chunk_that_does_not_validate_hands_out_no_entry() {
        let row = keyed(&[&["a"]]);
        let key = row[0].0;
        // a chunk of a table's rows in a listing's answer
        let chunks = [chunk(&row, Some(key), ChunkKind::Rows)];
        let (body, expect) = page(&chunks, 1, 1, key);
        assert!(ListingPage::read(body, &expect, as_is).is_err());
        // and a chunk of entries in a table's answer
        let chunks = [chunk(&row, Some(key), ChunkKind::Entries)];
        let (body, expect) = page(&chunks, 1, 1, key);
        assert!(RowsPage::<ListedObject>::read(body, &expect).is_err());
        // an entry no put could make: an empty path, or a path past a put's bound
        let long = "p".repeat(MAX_PATH_BYTES + 1);
        for path in ["", long.as_str()] {
            let chunks = [chunk(&[(key, &["a", path])], Some(key), ChunkKind::Entries)];
            let (body, expect) = page(&chunks, 1, 2, key);
            assert!(ListingPage::read(body, &expect, as_is).is_err(), "{} bytes of path", path.len());
        }
        // a count its answer did not declare
        let chunks = [chunk(&row, Some(key), ChunkKind::Entries)];
        let (body, expect) = page(&chunks, 1, 2, key);
        assert!(ListingPage::read(body, &expect, as_is).is_err());
    }

    /// An entry under a row its path does not key hands out no entry of its page, a path whose key only
    /// is its row's included, and an entry under its own row's route key reads (item 431)
    #[test]
    fn an_entry_under_a_row_its_path_does_not_key_hands_out_none() {
        /// A route key that moves every key, as a generated table's hash does
        ///
        /// # Arguments
        ///
        /// * `key` - The row's key
        fn moved(key: u64) -> u64 {
            key.rotate_left(17) ^ 0x431
        }
        let rows = keyed(&[&["a"], &["b"]]);
        let reached = rows[1].0;
        // an entry of "b" in "a"'s row, beside "a"
        let (a, b) = (rows[0].0, rows[1].0);
        let lying = [chunk(&[(a, &["a", "b"])], Some(a), ChunkKind::Entries)];
        let (body, expect) = page(&lying, 1, 2, reached);
        match ListingPage::read(body, &expect, as_is) {
            Err(PartitionBodyError::Malformed { why, .. }) => assert_eq!(why, "a listed object's path is not its row's"),
            other => panic!("an entry under another path's row was not refused: {:?}", other.map(|page| page.len())),
        }
        // every row under its path's key, but its row placed by another route key than the bucket's
        let honest = [chunk(&rows, Some(b), ChunkKind::Entries)];
        let (body, expect) = page(&honest, 2, 2, reached);
        assert!(ListingPage::read(body, &expect, moved).is_err());
        // and under the route key the bucket places them by, they read
        let mut placed: Vec<(u64, &[&str])> = rows.iter().map(|(key, paths)| (moved(*key), *paths)).collect();
        placed.sort_by_key(|(key, _)| *key);
        let chunks = [chunk(&placed, Some(placed[1].0), ChunkKind::Entries)];
        let (body, expect) = page(&chunks, 2, 2, placed[1].0);
        assert_eq!(ListingPage::read(body, &expect, moved).expect("entries under their rows read").len(), 2);
    }

    /// No byte of a listing's body, flipped, panics its reader, and none makes it hand out a page its
    /// answer did not describe
    #[test]
    fn every_byte_of_a_listings_body_flipped_never_panics() {
        let rows = keyed(&[&COLLIDING, &["gamma"], &["delta"]]);
        let chunks = [
            chunk(&rows[..2], Some(rows[1].0), ChunkKind::Entries),
            chunk(&rows[2..], Some(rows[2].0), ChunkKind::Entries),
        ];
        let (clean, expect) = page(&chunks, 3, 4, rows[2].0);
        for at in 0..clean.len() {
            for bit in 0..8 {
                let mut body = AlignedVec::new();
                body.extend_from_slice(&clean);
                body[at] ^= 1 << bit;
                if let Ok(read) = ListingPage::read(body, &expect, as_is) {
                    // what still reads is a page of the entries its answer named, each one a put admits
                    assert_eq!(read.len(), 4);
                    assert!(read.entries().all(|entry| entry.check().is_ok()));
                }
            }
        }
    }
}
