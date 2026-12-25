//! A grouped page's answer: the groups it met, in chunks of a kind of their own
//! ([F175](../../../../../docs/src/features/grouped-aggregates.md))
//!
//! Each chunk's root is an archived `Vec<GroupEntry>` under a chunk head of kind [`ChunkKind::Groups`], whose rows
//! are the groups in it. A group is no partition's, so no chunk names a key and the answer's head hands out none.
//!
//! # Invariants
//!
//! **A body is read whole or refused whole**, every chunk of it held to its head, its padding and its validation,
//! as a body in rows is. What a group may be is its page's to say, and [`Groups::from_answer`] judges it.
//!
//! [`Groups::from_answer`]: crate::shared::groups::Groups::from_answer

use rkyv::util::AlignedVec;

use super::{
    validate, ChunkHead, ChunkKind, PartitionBodyError, CHUNK_ALIGN, CHUNK_HEAD_LEN, CHUNK_MIN_BYTES,
    PARTITION_MAX_DEPTH,
};
use crate::shared::groups::{ArchivedGroupEntry, GroupEntry};

/// Encode some groups as one chunk: its head, and its root, which its body pads to sixteen bytes
///
/// # Arguments
///
/// * `entries` - The groups, at least one
///
/// # Errors
///
/// Groups that cannot be archived, or past what a chunk can hold.
pub fn encode_groups(entries: &Vec<GroupEntry>) -> Result<(ChunkHead, AlignedVec), &'static str> {
    let root = rkyv::to_bytes::<rkyv::rancor::Error>(entries).map_err(|_| "a page's groups could not be archived")?;
    // both lengths, which a head names in 32 bits
    let length = u32::try_from(root.len()).map_err(|_| "a chunk of groups is past what a chunk can hold")?;
    let count = u32::try_from(entries.len()).map_err(|_| "a chunk of groups is past what a chunk can hold")?;
    let head = ChunkHead {
        kind: ChunkKind::Groups,
        ..ChunkHead::rows(length, count, None)
    };
    Ok((head, root))
}

/// Read a grouped page's body, refusing all of it unless every chunk is right
///
/// # Arguments
///
/// * `body` - The body, landed at the start of a buffer aligned to sixteen; empty for a page that kept no row
/// * `chunks` - The chunks its answer declared
/// * `body_len` - The bytes its answer declared, which its page's bound already held
///
/// # Errors
///
/// Every chunk that breaks a rule, by name and by where, and every root that does not validate.
pub fn read_groups(body: &AlignedVec, chunks: u32, body_len: u64) -> Result<Vec<GroupEntry>, PartitionBodyError> {
    let malformed = |chunk: u32, offset: usize, why: &'static str| {
        Err(PartitionBodyError::Malformed {
            chunk,
            offset: offset as u64,
            why,
        })
    };
    if body.len() as u64 != body_len {
        return malformed(0, 0, "the body is not the length its answer declared");
    }
    // what is read is bounded by the body, never by a count alone
    if u64::from(chunks) > body_len / CHUNK_MIN_BYTES as u64 {
        return malformed(0, 0, "the answer declares more chunks than its body can hold");
    }
    let mut entries = Vec::new();
    let mut offset = 0;
    for chunk in 0..chunks {
        // the head, inside the body
        let Some(raw) = body.get(offset..offset + CHUNK_HEAD_LEN) else {
            return malformed(chunk, offset, "a chunk's head runs past the body");
        };
        let mut head = [0u8; CHUNK_HEAD_LEN];
        head.copy_from_slice(raw);
        let head = match ChunkHead::decode(&head) {
            Ok(head) => head,
            Err(why) => return malformed(chunk, offset, why),
        };
        if head.kind != ChunkKind::Groups {
            return malformed(chunk, offset, "a chunk of another kind than its answer's");
        }
        if head.flags != 0 || head.through != 0 {
            return malformed(chunk, offset, "a chunk of groups names a key");
        }
        if head.length == 0 || head.rows == 0 {
            return malformed(chunk, offset, "a chunk holds no groups");
        }
        // its root and its padding, inside the body
        let start = offset + CHUNK_HEAD_LEN;
        let end = start + head.length as usize;
        let padded = end.next_multiple_of(CHUNK_ALIGN);
        let (Some(root), Some(padding)) = (body.get(start..end), body.get(end..padded)) else {
            return malformed(chunk, offset, "a chunk's root runs past the body");
        };
        if padding.iter().any(|byte| *byte != 0) {
            return malformed(chunk, offset, "a chunk's padding is not zero");
        }
        // the root, validated as exactly its own bytes, its depth bounded
        let invalid = |error| PartitionBodyError::Invalid {
            chunk,
            offset: offset as u64,
            error,
        };
        let found =
            validate::<rkyv::vec::ArchivedVec<ArchivedGroupEntry>>(root, PARTITION_MAX_DEPTH).map_err(invalid)?;
        if found.len() != head.rows as usize {
            return malformed(chunk, offset, "a chunk's groups are not the groups its root holds");
        }
        entries.reserve(found.len());
        for entry in found.iter() {
            entries.push(rkyv::deserialize::<GroupEntry, rkyv::rancor::Error>(entry).map_err(invalid)?);
        }
        offset = padded;
    }
    if offset != body.len() {
        return malformed(chunks, offset, "the body holds more than its answer's chunks");
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared::groups::{ColumnEntry, GroupKey};
    use crate::shared::protocol::scan::padding_of;

    /// A body of some chunks of groups
    ///
    /// # Arguments
    ///
    /// * `chunks` - Each chunk's groups
    fn body_of(chunks: &[Vec<GroupEntry>]) -> AlignedVec {
        let mut body = AlignedVec::new();
        for entries in chunks {
            let (head, root) = encode_groups(entries).expect("the groups encode");
            body.extend_from_slice(&head.encode());
            body.extend_from_slice(&root);
            body.extend_from_slice(&[0u8; 16][..padding_of(root.len())]);
        }
        body
    }

    /// A group of a name and its rows, with a distinct value
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    /// * `rows` - Its rows
    fn group(name: &str, rows: u64) -> GroupEntry {
        GroupEntry {
            key: GroupKey::Text(name.to_owned()),
            rows,
            values: Vec::new(),
            columns: vec![ColumnEntry::Distinct(vec![GroupKey::Int(7)])],
        }
    }

    /// A body reads back as the groups it was made of, over any number of chunks, none among them
    #[test]
    fn a_body_reads_back() {
        let body = body_of(&[vec![group("a", 1), group("a name past what is held inline", 2)], vec![group("b", 3)]]);
        let read = read_groups(&body, 2, body.len() as u64).expect("the body reads");
        let rows: Vec<u64> = read.iter().map(|entry| entry.rows).collect();
        assert_eq!(rows, [1, 2, 3]);
        assert_eq!(read[1].key, GroupKey::Text("a name past what is held inline".to_owned()));
        assert!(read_groups(&AlignedVec::new(), 0, 0).expect("no groups").is_empty());
    }

    /// A group of one field's value keeps the bytes it had at wire 29, whatever kind of key came after it, so a
    /// client and a node of two builds read one another's
    #[test]
    fn a_group_of_one_field_is_pinned_by_its_bytes() {
        let mut keys = vec![GroupKey::Null, GroupKey::Bool(true), GroupKey::Int(-7), GroupKey::Float(1.5f64.to_bits())];
        keys.extend([GroupKey::Text("a name past what is held inline".to_owned()), GroupKey::Uuid([7; 16])]);
        keys.push(GroupKey::Time(crate::shared::groups::TimeKind::Date, 9, 0));
        let entries = keys.into_iter().map(|key| GroupEntry { key, ..group("", 3) }).collect();
        let body = body_of(&[entries]);
        assert_eq!((body.len(), gxhash::gxhash64(&body, 0)), (864, 8_131_297_696_602_381_628));
    }

    /// Groups of six fields take no more bytes in a body than their page counted them as holding, short strings and
    /// long
    #[test]
    fn groups_of_many_fields_encode_within_what_they_are_counted_as() {
        use crate::shared::aggregates::{AggregateError, Number};
        use crate::shared::groups::{GroupAsk, GroupKeyRef, GroupRow, Groups};
        /// A row whose every field is one string
        struct Row(String);
        impl GroupRow for Row {
            /// The string
            fn key(&self, _position: u16) -> Result<GroupKeyRef<'_>, AggregateError> {
                Ok(GroupKeyRef::Text(&self.0))
            }
            /// Every field has a value
            fn is_filled(&self, _position: u16) -> Result<bool, AggregateError> {
                Ok(true)
            }
            /// No field aggregates
            fn number(&self, _position: u16) -> Result<Option<Number>, AggregateError> {
                Ok(None)
            }
        }
        for fields in [2, 6] {
            for wide in [1, 9, 40] {
                let ask = GroupAsk { by: (0..fields).collect(), columns: Vec::new() };
                let mut groups = Groups::empty(&ask, &[]);
                (0..200).for_each(|n| groups.add_row(&Row(format!("{n:0>wide$}"))).expect("the row folds"));
                let counted = groups.bytes();
                let encoded = body_of(&[groups.into_entries().collect()]).len() as u64;
                assert!(encoded <= counted, "{fields} fields of {wide} bytes: {encoded} past {counted}");
            }
        }
    }

    /// A body that cannot be right is refused: its length, its count of chunks, a head's fields, a root cut short
    #[test]
    fn a_body_that_cannot_be_right_is_refused() {
        let body = body_of(&[vec![group("a", 1)], vec![group("b", 3)]]);
        let len = body.len() as u64;
        assert!(read_groups(&body, 2, len - 16).is_err());
        assert!(read_groups(&body, 1, len).is_err());
        assert!(read_groups(&body, 3, len).is_err());
        assert!(read_groups(&body, u32::MAX, len).is_err());
        // the root's length, its groups, its kind, a flag, a reserved byte and a key
        for (at, value) in [(0, 0), (0, 8), (3, 0x7f), (4, 0), (4, 9), (8, 1), (9, 1), (10, 1), (16, 1)] {
            let mut bad = body.clone();
            bad[at] = value;
            assert!(read_groups(&bad, 2, len).is_err(), "byte {at} as {value} was taken");
        }
    }
}
