//! A bucket's listing as both ends agree on it: what an entry holds, the layout it archives in, and
//! the fingerprint a listing's page names ([M26](../../../docs/src/future-work/scans/milestones.md#m26-listing-a-buckets-objects),
//! [F158](../../../docs/src/features/bucket-listing-on-the-shard.md))
//!
//! A listing is a scan of a bucket's `ObjectMeta` table answered in entries: each live object's
//! fields as a [`ListedObject`], never its bytes. Its page names the bucket's id, never the generated
//! table, and a fingerprint of its own ([`listing_fingerprint`]): the `ObjectMeta` table's, which
//! covers the rows a node reads the entries from, with [`LISTING_LAYOUT`], which covers the entries
//! it answers with.
//!
//! # Invariants
//!
//! **A change to what an entry archives as moves [`LISTING_LAYOUT_VERSION`].** The golden test
//! `a_listed_objects_bytes_are_pinned` fails until it does, and every listing's fingerprint moves with
//! the layout, so a node and a client whose entries differ refuse each other by name rather than read
//! each other wrong.
//!
//! **An entry never carries an object's bytes**, nor its user metadata or its tags: a listing is
//! granted by `scan`, which reads a bucket whole, and carries what a person browsing it needs.
//!
//! **Only a live entry is listed.** [`ListedObject::from_archived`] is the one place that says which
//! entries a listing hands out, and it hands out an object being written over a live one as the live
//! one.
//!
//! **A client hands out an entry only under the row its path keys**: the row whose key is the route key
//! of the path's hash ([`ArchivedListedObject::check_under`], [item 431](../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md)).
//! Two paths whose hashes collide are two entries of one row, each held to it alike.

use rkyv::{Archive, Deserialize, Serialize};

use crate::shared::objects::{etag, path_key, ArchivedObjectEntry, ObjectEntry, MAX_PATH_BYTES};
use crate::shared::partitions::BYTE_ORDER;
use crate::shared::protocol::fingerprint::{mix_str, mix_type, mix_u64, SEED};
use crate::shared::responses::ArchivedGetRows;

/// The version of [`LISTING_LAYOUT`] that is moved by hand
///
/// Moved for any change to what a [`ListedObject`] archives as that keeps every archived size and
/// alignment the layout hashes: a field renamed, reordered or retyped to one of the same size.
pub const LISTING_LAYOUT_VERSION: u64 = 1;

/// The layout a listing's entries are archived in, which every listing's fingerprint mixes in
///
/// The hand-moved version, then the byte order archives are written in, then the archived size and
/// alignment of an entry and of a chunk's root of them. A build whose entries lie otherwise names
/// another layout, and so another fingerprint for every listing.
pub const LISTING_LAYOUT: u64 = {
    // the hand moved version first, so a change that keeps every size still moves this
    let hash = mix_u64(mix_str(SEED, "shoal-listing-layout"), LISTING_LAYOUT_VERSION);
    // the byte order, which changes every archived integer
    let hash = mix_u64(hash, BYTE_ORDER as u64);
    // then an entry and a chunk's root of them, by what each archives to
    let hash = mix_type(
        hash,
        "ListedObject",
        size_of::<ArchivedListedObject>(),
        align_of::<ArchivedListedObject>(),
    );
    mix_type(
        hash,
        "GetRows<ListedObject>",
        size_of::<ArchivedGetRows<ListedObject>>(),
        align_of::<ArchivedGetRows<ListedObject>>(),
    )
};

/// The fingerprint a listing's page names and a node judges it by
///
/// Its bucket's `ObjectMeta` table's fingerprint, which covers the rows the entries are read from,
/// mixed with [`LISTING_LAYOUT`], which covers the entries themselves: a client whose build reads
/// either otherwise is refused `WrongFingerprint` by name.
///
/// # Arguments
///
/// * `objects` - The fingerprint of the bucket's `ObjectMeta` table
#[must_use]
pub const fn listing_fingerprint(objects: u64) -> u64 {
    // the table's fingerprint, then the entries' layout
    mix_u64(mix_u64(mix_str(SEED, "shoal-listing"), objects), LISTING_LAYOUT)
}

/// One object of a bucket as a listing hands it out: its fields, and none of its bytes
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
pub struct ListedObject {
    /// The object's whole path
    pub path: String,
    /// The object at the path, minted when it was created and never reused
    pub object: u128,
    /// Moved by every change to the object's content, which its ETag is derived from
    pub content_version: u64,
    /// The object's length in bytes
    pub size: u64,
    /// When the object was created, in milliseconds since the Unix epoch, for people only
    pub created_ms: u64,
    /// When the object was last changed, in milliseconds since the Unix epoch, for people only
    pub modified_ms: u64,
    /// The media type of the object's bytes, as its put said
    pub content_type: String,
}

impl ListedObject {
    /// The entry a listing hands out of an object's entry, or none when a listing hands it none
    ///
    /// Only a live entry is listed: a deleted object's entry, kept for its retired ids, is not. An
    /// object being written over a live one is listed as the live one, whose fields the entry holds.
    ///
    /// # Arguments
    ///
    /// * `entry` - The entry, archived where it lies
    #[must_use]
    pub fn from_archived(entry: &ArchivedObjectEntry) -> Option<Self> {
        // a listing names live objects alone
        if !entry.state.live {
            return None;
        }
        // the fields a person browsing a bucket reads, and nothing of its bytes
        Some(ListedObject {
            path: entry.path.as_str().to_owned(),
            object: entry.object.to_native(),
            content_version: entry.content_version.to_native(),
            size: entry.size.to_native(),
            created_ms: entry.created_ms.to_native(),
            modified_ms: entry.modified_ms.to_native(),
            content_type: entry.attributes.content_type.as_str().to_owned(),
        })
    }

    /// The entry a listing hands out of an object's entry, as [`ListedObject::from_archived`] does
    ///
    /// # Arguments
    ///
    /// * `entry` - The entry
    #[must_use]
    pub fn of(entry: &ObjectEntry) -> Option<Self> {
        // a listing names live objects alone
        if !entry.state.live {
            return None;
        }
        Some(ListedObject {
            path: entry.path.clone(),
            object: entry.object,
            content_version: entry.content_version,
            size: entry.size,
            created_ms: entry.created_ms,
            modified_ms: entry.modified_ms,
            content_type: entry.attributes.content_type.clone(),
        })
    }

    /// The bytes this entry takes in a chunk about, which a page's steps and draws are counted by
    #[must_use]
    pub fn weight(&self) -> u64 {
        // its fixed fields and its two strings
        (size_of::<ArchivedListedObject>() + self.path.len() + self.content_type.len()) as u64
    }

    /// The object's ETag, as a stat's is derived ([Q32](../../../docs/src/object-storage/contract.md))
    #[must_use]
    pub fn etag(&self) -> String {
        etag(self.object, self.content_version)
    }
}

impl ArchivedListedObject {
    /// Why this entry could not have been listed, if it could not: an empty path, or a path or a
    /// content type past what a put admits
    ///
    /// # Errors
    ///
    /// Why, by name.
    pub fn check(&self) -> Result<(), &'static str> {
        if self.path.is_empty() {
            return Err("a listed object has an empty path");
        }
        if self.path.len() > MAX_PATH_BYTES {
            return Err("a listed object's path is past what a put admits");
        }
        // a put holds a content type to a path's bound
        if self.content_type.len() > MAX_PATH_BYTES {
            return Err("a listed object's content type is past what a put admits");
        }
        Ok(())
    }

    /// Why this entry could not have been listed under a row, if it could not: any reason
    /// [`ArchivedListedObject::check`] gives, or a path whose row is another
    /// ([item 431](../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md))
    ///
    /// An object's entry lives in the `ObjectMeta` row keyed by its path's hash, and a row is placed by
    /// the route key of that key, which is the key a listing's page names the row by.
    ///
    /// # Arguments
    ///
    /// * `key` - The key of the row the page lists the entry under
    /// * `route_key` - The route key of an `ObjectMeta` row's key, the bucket's
    ///
    /// # Errors
    ///
    /// Why, by name.
    pub fn check_under(&self, key: u64, route_key: fn(u64) -> u64) -> Result<(), &'static str> {
        // what a put admits, first, so a path past its bound is never hashed
        self.check()?;
        // and the row its path keys
        if route_key(path_key(&self.path)) != key {
            return Err("a listed object's path is not its row's");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared::objects::{Attributes, ObjectState};
    use crate::shared::protocol::fingerprint::mix_bytes;
    use crate::shared::responses::{GetRows, RowGroup};

    /// A canonical entry
    fn canonical() -> ListedObject {
        ListedObject {
            path: "posters/1979/alien.png".to_owned(),
            object: 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210,
            content_version: 7,
            size: 16_384,
            created_ms: 1_700_000_000_000,
            modified_ms: 1_700_000_100_000,
            content_type: "image/png".to_owned(),
        }
    }

    /// A change to what an entry archives as fails here until `LISTING_LAYOUT_VERSION` moves
    ///
    /// If it fails, the entries changed: a client and a node of the two builds would read each
    /// other's listings wrong, so the version moves, which moves every listing's fingerprint.
    #[test]
    fn a_listed_objects_bytes_are_pinned() {
        let root = GetRows {
            rows: vec![canonical(), ListedObject::default()],
            groups: vec![RowGroup { partition: 0x0fff_0000_0000_0001, len: 2 }],
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&root).expect("entries archive");
        let frozen = [
            ("length", bytes.len() as u64, 224),
            ("bytes", mix_bytes(SEED, &bytes), 6_559_460_327_850_886_879),
            ("layout", LISTING_LAYOUT, 3_275_637_582_049_430_606),
            ("fingerprint", listing_fingerprint(42), 18_269_169_672_985_168_400),
            // version 1 (F158): a listing's entries as M26 first answered them
            ("version", LISTING_LAYOUT_VERSION, 1),
        ];
        // every value that moved, so one run names all of them
        let moved: Vec<String> = frozen
            .iter()
            .filter(|(_, now, then)| now != then)
            .map(|(name, now, then)| format!("{name}: {now} (frozen at {then})"))
            .collect();
        assert!(moved.is_empty(), "the listing's layout moved: {moved:#?}");
    }

    /// A listing's fingerprint follows its table's, and differs from the table's own
    #[test]
    fn a_listings_fingerprint_mixes_in_its_layout() {
        assert_eq!(listing_fingerprint(42), listing_fingerprint(42));
        assert_ne!(listing_fingerprint(42), listing_fingerprint(43));
        assert_ne!(listing_fingerprint(42), 42);
    }

    /// Only a live entry is listed, and an entry carries none of its object's bytes or metadata
    #[test]
    fn only_a_live_entry_is_listed_and_never_its_bytes() {
        let mut entry = ObjectEntry {
            path: "a/b".to_owned(),
            object: 9,
            content_version: 3,
            size: 4,
            created_ms: 10,
            modified_ms: 20,
            attributes: Attributes {
                content_type: "text/plain".to_owned(),
                user: vec![("owner".to_owned(), "me".to_owned())],
                ..Attributes::default()
            },
            inline: Some(b"body".to_vec()),
            state: ObjectState {
                live: true,
                ..ObjectState::default()
            },
            ..ObjectEntry::default()
        };
        let archived = rkyv::to_bytes::<rkyv::rancor::Error>(&entry).unwrap();
        let read = rkyv::access::<ArchivedObjectEntry, rkyv::rancor::Error>(&archived).unwrap();
        let listed = ListedObject::from_archived(read).expect("a live entry is listed");
        assert_eq!(Some(listed.clone()), ListedObject::of(&entry));
        assert_eq!(
            listed,
            ListedObject {
                path: "a/b".to_owned(),
                object: 9,
                content_version: 3,
                size: 4,
                created_ms: 10,
                modified_ms: 20,
                content_type: "text/plain".to_owned(),
            }
        );
        assert_eq!(listed.etag(), etag(9, 3));
        // a deleted object's entry is never listed
        entry.state.live = false;
        let archived = rkyv::to_bytes::<rkyv::rancor::Error>(&entry).unwrap();
        let read = rkyv::access::<ArchivedObjectEntry, rkyv::rancor::Error>(&archived).unwrap();
        assert_eq!(ListedObject::from_archived(read), None);
        assert_eq!(ListedObject::of(&entry), None);
    }

    /// An entry that no put could have made is refused by name
    #[test]
    fn an_entry_no_put_could_make_is_refused() {
        let check = |entry: &ListedObject| {
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(entry).unwrap();
            rkyv::access::<ArchivedListedObject, rkyv::rancor::Error>(&bytes)
                .unwrap()
                .check()
        };
        assert_eq!(check(&canonical()), Ok(()));
        let mut empty = canonical();
        empty.path.clear();
        assert!(check(&empty).is_err());
        let mut long = canonical();
        long.path = "p".repeat(MAX_PATH_BYTES + 1);
        assert!(check(&long).is_err());
        let mut typed = canonical();
        typed.content_type = "t".repeat(MAX_PATH_BYTES + 1);
        assert!(check(&typed).is_err());
    }
}
