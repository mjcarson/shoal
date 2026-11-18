//! What a table's partition archives as: the engine writes it, and a client reads it
//!
//! Every archive record on disk, every snapshot a node streams and every page a walk hands out is
//! a partition archived as one of these two layouts. The engine's own partitions
//! (`shoal-core`'s `SortedPartition` and `UnsortedPartition`) archive *as* them through rkyv's
//! `as`, so there is one archived definition, and a client that links no engine reads a scan's
//! partitions through these types alone
//! ([F132](../../../docs/src/features/whole-partitions-in-answers.md)).
//!
//! # Invariants
//!
//! **A change to a partition's archived bytes moves [`PARTITION_LAYOUT_VERSION`].** The golden
//! test `the_partition_layout_is_pinned_by_its_canonical_bytes` fails until it does, and
//! `shoal-core`'s `engine_partitions_archive_to_frozen_bytes` fails too: a record written before
//! the change would no longer read, so a change here is a change of the archive format as well.
//!
//! **No table fingerprint mixes the layout in.** A fingerprint judges archives, snapshots and
//! backups; moving every one of them for a container's layout would orphan them all. A scan's
//! answer names [`PARTITION_LAYOUT`] instead, which a client checks before it reads a byte.
//!
//! **The fields are the engine's, in its order, every one public.** rkyv's `as` resolves each of
//! the engine's fields into the field of the same name here, so a field the engine adds must be
//! added here, and one reordered here moves every archive.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use deepsize2::DeepSizeOf;
use rkyv::bytecheck::CheckBytes;
use rkyv::primitive::{ArchivedU32, ArchivedUsize};
use rkyv::with::Skip;
use rkyv::{Archive, Deserialize, Portable, Serialize};

use crate::shared::protocol::fingerprint::{mix_str, mix_type, mix_u64, SEED};

/// The validator a client checks an archived partition with, as `rkyv::access` does
pub type PartitionValidator<'a> = rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>;

/// The version of [`PARTITION_LAYOUT`] that is moved by hand
///
/// Moved for any change to what a partition archives as that keeps every archived size and
/// alignment the layout hashes: a field renamed, reordered or retyped to one of the same size, a
/// variant added to [`MaybeRow`], or a new rkyv whose B-tree lies differently.
pub const PARTITION_LAYOUT_VERSION: u64 = 1;

/// The first byte of an archived `1u32`: 1 when archives are little-endian, 0 when big
pub(crate) const BYTE_ORDER: u8 = {
    // an archived one, read back as the bytes it was laid out in
    let one = ArchivedU32::from_native(1);
    // SAFETY: an archived u32 is four bytes of no padding whatever rkyv's features, and every
    // bit pattern of four bytes is a valid array of them
    let bytes = unsafe { core::mem::transmute::<ArchivedU32, [u8; 4]>(one) };
    bytes[0]
};

/// The layout an answer in partitions is written in, which a client reads only if it is its own
///
/// The hand-moved version, then the byte order and the width of a length archives are written in,
/// then the archived size and alignment of each layout over plain types. A build whose rkyv lays
/// a partition out otherwise, by another byte order or pointer width, names another layout, so a
/// node and a client of different builds refuse each other's partitions by name rather than read
/// them wrong ([F132](../../../docs/src/features/whole-partitions-in-answers.md)). The rows inside
/// a partition are the table's, which its fingerprint covers.
pub const PARTITION_LAYOUT: u64 = {
    // the hand moved version first, so a change that keeps every size still moves this
    let hash = mix_u64(
        mix_str(SEED, "shoal-partition-layout"),
        PARTITION_LAYOUT_VERSION,
    );
    // the byte order and the width of a length, which change every archived integer
    let hash = mix_u64(hash, BYTE_ORDER as u64);
    let hash = mix_type(
        hash,
        "usize",
        size_of::<ArchivedUsize>(),
        align_of::<ArchivedUsize>(),
    );
    // then each layout over plain types, by what it archives to
    let hash = mix_type(
        hash,
        "MaybeRow<u64>",
        size_of::<ArchivedMaybeRow<u64>>(),
        align_of::<ArchivedMaybeRow<u64>>(),
    );
    let hash = mix_type(
        hash,
        "UnsortedPartition<u64>",
        size_of::<ArchivedUnsortedPartitionLayout<u64>>(),
        align_of::<ArchivedUnsortedPartitionLayout<u64>>(),
    );
    mix_type(
        hash,
        "SortedPartition<u64, u64>",
        size_of::<ArchivedSortedPartitionLayout<u64, u64>>(),
        align_of::<ArchivedSortedPartitionLayout<u64, u64>>(),
    )
};

/// A row that may exist or may be a tombstone of a deleted row
#[derive(Debug, Archive, Serialize, Deserialize, DeepSizeOf)]
pub enum MaybeRow<R> {
    /// A row that still exists
    Row(R),
    /// The tombstone of a deleted row
    Tombstone,
}

/// What a partition of an unsorted table archives as: one row or its tombstone
///
/// `shoal-core`'s `UnsortedPartition` archives as this layout's archived form; this type is what
/// a test or a client builds one from.
#[derive(Debug, Archive, Serialize, Deserialize)]
pub struct UnsortedPartitionLayout<R> {
    /// The partition's key
    pub key: u64,
    /// Its row, or the tombstone of its deleted row
    pub row: MaybeRow<R>,
    /// What the engine counted it as taking in memory, which a reader never judges
    pub size: usize,
}

/// What a partition of a sorted table archives as: its rows by sort key
///
/// `shoal-core`'s `SortedPartition` archives as this layout's archived form, its sort key `S`
/// the table's and its row `R` the table's row.
#[derive(Debug, Archive, Serialize, Deserialize)]
pub struct SortedPartitionLayout<S, R> {
    /// The partition's key
    pub key: u64,
    /// Its rows and tombstones, by sort key
    pub rows: BTreeMap<S, MaybeRow<R>>,
    /// What the engine counted it as taking in memory, which a reader never judges
    pub size: usize,
    /// Whether the engine held it as new rows over an archive it had not read, never judged
    pub check_disk: bool,
    /// The engine's count of its tombstones, which no archive holds
    ///
    /// Here only because rkyv's `as` resolves every one of the engine's fields into a field of
    /// the same name: skipped, so it archives as nothing.
    #[rkyv(with = Skip)]
    pub tombstones: usize,
}

impl<S, R> ArchivedSortedPartitionLayout<S, R>
where
    S: Archive + Ord,
    <S as Archive>::Archived: Ord,
    R: Archive,
{
    /// Iterate over only the live rows in this archived partition, skipping tombstones
    pub fn live_rows(
        &self,
    ) -> impl Iterator<Item = (&<S as Archive>::Archived, &<R as Archive>::Archived)> {
        // every entry in sort order, a tombstone dropped
        self.rows.iter().filter_map(|(sort, row)| match row {
            ArchivedMaybeRow::Row(row) => Some((sort, row)),
            ArchivedMaybeRow::Tombstone => None,
        })
    }

    /// Iterate over only the live row values in this archived partition, skipping tombstones
    pub fn live_row_values(&self) -> impl Iterator<Item = &<R as Archive>::Archived> {
        // every row in sort order, a tombstone dropped
        self.rows.values().filter_map(|row| match row {
            ArchivedMaybeRow::Row(row) => Some(row),
            ArchivedMaybeRow::Tombstone => None,
        })
    }
}

/// What one pass over an archived partition found, which a reader judges it by
#[derive(Debug)]
pub struct Judged<'a, S> {
    /// Its live rows
    pub live: usize,
    /// Its tombstones
    pub tombstones: usize,
    /// Whether every sort key is above the one before it
    ///
    /// rkyv's check of an archived B-tree is of its structure, not its order, so a partition that
    /// validates may still hold its keys out of order or twice; this is what says it does not.
    pub ordered: bool,
    /// Whether the partition's stored count of entries is the entries its nodes hold
    ///
    /// rkyv's check never compares the two, and its iterator counts down from the stored count,
    /// so a count below the entries overflows it: a panic in a debug build and a wrong size in a
    /// release one. Nothing past this is counted, and nothing iterates a partition where it is
    /// false.
    pub counted: bool,
    /// Its first sort key, for a sorted partition that holds any entry
    pub first: Option<&'a S>,
    /// Its last sort key, for a sorted partition that holds any entry
    pub last: Option<&'a S>,
}

/// An archived partition a scan may hand out as it lies, read where it lies (F132)
pub trait ArchivedPartition: Portable {
    /// The archived row it holds
    type Row;
    /// Its archived sort key, nothing for a partition of one row
    type Sort: Ord;
    /// Whether a partition of this kind may be handed out in pieces: only a sorted one
    const PIECES: bool;

    /// The partition's key
    fn key(&self) -> u64;

    /// Count its rows and tombstones and check its order, in one pass over its entries
    fn judge(&self) -> Judged<'_, Self::Sort>;

    /// Its live rows in order, a tombstone skipped
    fn live_values(&self) -> impl Iterator<Item = &Self::Row>;
}

impl<R: Archive> ArchivedPartition for ArchivedUnsortedPartitionLayout<R> {
    type Row = <R as Archive>::Archived;
    type Sort = ();
    const PIECES: bool = false;

    /// The partition's key
    fn key(&self) -> u64 {
        self.key.to_native()
    }

    /// One row or one tombstone, and nothing to order
    fn judge(&self) -> Judged<'_, ()> {
        // a partition of one row is in order by definition
        let live = matches!(self.row, ArchivedMaybeRow::Row(_));
        Judged {
            live: usize::from(live),
            tombstones: usize::from(!live),
            ordered: true,
            counted: true,
            first: None,
            last: None,
        }
    }

    /// Its row, unless it is a tombstone
    fn live_values(&self) -> impl Iterator<Item = &Self::Row> {
        // the one row, if it lives
        match &self.row {
            ArchivedMaybeRow::Row(row) => Some(row),
            ArchivedMaybeRow::Tombstone => None,
        }
        .into_iter()
    }
}

impl<S, R> ArchivedPartition for ArchivedSortedPartitionLayout<S, R>
where
    S: Archive + Ord,
    <S as Archive>::Archived: Ord,
    R: Archive,
{
    type Row = <R as Archive>::Archived;
    type Sort = <S as Archive>::Archived;
    const PIECES: bool = true;

    /// The partition's key
    fn key(&self) -> u64 {
        self.key.to_native()
    }

    /// Every entry counted and each sort key compared with the one before it
    fn judge(&self) -> Judged<'_, Self::Sort> {
        // nothing seen yet
        let mut judged = Judged {
            live: 0,
            tombstones: 0,
            ordered: true,
            counted: true,
            first: None,
            last: None,
        };
        // the entries its nodes hold, walked without the stored count the iterator counts down
        let mut entries = 0usize;
        self.rows.visit(|_, _| {
            entries += 1;
            ControlFlow::<()>::Continue(())
        });
        if entries != self.rows.len() {
            judged.counted = false;
            return judged;
        }
        // the count holds, so the iterator yields every entry and never counts below none
        for (sort, row) in self.rows.iter() {
            // a key at or below the one before it is out of order, a repeat included
            if let Some(last) = judged.last {
                judged.ordered &= last < sort;
            }
            // the first key is kept once, and the last moves with every entry
            judged.first.get_or_insert(sort);
            judged.last = Some(sort);
            // count it as what it is
            match row {
                ArchivedMaybeRow::Row(_) => judged.live += 1,
                ArchivedMaybeRow::Tombstone => judged.tombstones += 1,
            }
        }
        judged
    }

    /// Its live rows in sort order
    fn live_values(&self) -> impl Iterator<Item = &Self::Row> {
        // the inherent walk the engine reads them by
        self.live_row_values()
    }
}

/// A table's row, and the archived partition a table of it archives as
///
/// The table derives implement it: a sorted row names [`ArchivedSortedPartitionLayout`] over its
/// sort key, an unsorted one [`ArchivedUnsortedPartitionLayout`]. It is not a supertrait of the
/// table traits, and no fingerprint mixes it in.
pub trait PartitionedRow: Archive + Sized {
    /// The archived partition a table of this row archives as
    type Partition: ArchivedPartition<Row = <Self as Archive>::Archived>
        + for<'a> CheckBytes<PartitionValidator<'a>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared::protocol::fingerprint::mix_bytes;

    /// A row of every shape a partition's bytes must hold aligned: a u128, a string, an option and
    /// a vector
    #[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
    struct Canonical {
        /// Laid out at sixteen bytes, which is why a body is read into a buffer aligned to sixteen
        id: u128,
        /// Out of line bytes
        name: String,
        /// A value that may be missing
        note: Option<String>,
        /// A run of values
        tags: Vec<u32>,
    }

    /// A canonical row
    ///
    /// # Arguments
    ///
    /// * `id` - Its id, which seeds the rest
    fn canonical(id: u128) -> Canonical {
        Canonical {
            id: id << 64 | id,
            name: format!("row {id}"),
            note: (id % 2 == 0).then(|| format!("note {id}")),
            tags: (0..id as u32).collect(),
        }
    }

    /// An unsorted partition of a canonical row
    fn canonical_unsorted() -> UnsortedPartitionLayout<Canonical> {
        UnsortedPartitionLayout {
            key: 0x0123_4567_89ab_cdef,
            row: MaybeRow::Row(canonical(3)),
            size: 77,
        }
    }

    /// A sorted partition of canonical rows and a tombstone between them
    fn canonical_sorted() -> SortedPartitionLayout<u64, Canonical> {
        let mut rows = BTreeMap::new();
        rows.insert(1, MaybeRow::Row(canonical(1)));
        rows.insert(2, MaybeRow::Tombstone);
        rows.insert(4, MaybeRow::Row(canonical(4)));
        SortedPartitionLayout {
            key: 0xfedc_ba98_7654_3210,
            rows,
            size: 0,
            check_disk: false,
            tombstones: 1,
        }
    }

    /// A change to what a partition archives as fails here until `PARTITION_LAYOUT_VERSION` moves
    ///
    /// If it fails, the layout changed: every archive record on disk is a partition in it, so the
    /// change is an archive format change too, and `PARTITION_LAYOUT_VERSION` and these values
    /// move together with whatever reads the old one.
    #[test]
    fn the_partition_layout_is_pinned_by_its_canonical_bytes() {
        // archive the canonical partitions, and hash what came out
        let unsorted = rkyv::to_bytes::<rkyv::rancor::Error>(&canonical_unsorted())
            .expect("an unsorted partition archives");
        let sorted = rkyv::to_bytes::<rkyv::rancor::Error>(&canonical_sorted())
            .expect("a sorted partition archives");
        let frozen = [
            ("unsorted length", unsorted.len() as u64, 112),
            (
                "unsorted bytes",
                mix_bytes(SEED, &unsorted),
                10_689_877_395_215_298_695,
            ),
            ("sorted length", sorted.len() as u64, 440),
            (
                "sorted bytes",
                mix_bytes(SEED, &sorted),
                3_143_900_283_802_916_380,
            ),
            ("byte order", u64::from(BYTE_ORDER), 1),
            ("layout", PARTITION_LAYOUT, 9_753_650_098_807_144_290),
            // version 1 (F132): the engine's partitions as they were archived before the layout
            // moved here
            ("version", PARTITION_LAYOUT_VERSION, 1),
        ];
        // every value that moved, so one run names all of them
        let moved: Vec<String> = frozen
            .iter()
            .filter(|(_, now, then)| now != then)
            .map(|(name, now, then)| format!("{name}: {now} (frozen at {then})"))
            .collect();
        assert!(moved.is_empty(), "the partition layout moved: {moved:#?}");
    }

    /// One pass counts a partition's rows and tombstones and finds its keys in order
    #[test]
    fn a_partition_is_judged_in_one_pass() {
        // a sorted partition of two rows and a tombstone
        let sorted = rkyv::to_bytes::<rkyv::rancor::Error>(&canonical_sorted()).unwrap();
        let sorted = rkyv::access::<
            ArchivedSortedPartitionLayout<u64, Canonical>,
            rkyv::rancor::Error,
        >(&sorted)
        .expect("a canonical partition validates");
        let judged = sorted.judge();
        assert_eq!(
            (
                judged.live,
                judged.tombstones,
                judged.ordered,
                judged.counted
            ),
            (2, 1, true, true)
        );
        assert_eq!(judged.first.map(|sort| sort.to_native()), Some(1));
        assert_eq!(judged.last.map(|sort| sort.to_native()), Some(4));
        // its live rows in order, the tombstone skipped
        let ids: Vec<u128> = sorted.live_values().map(|row| row.id.to_native()).collect();
        assert_eq!(ids, vec![1 << 64 | 1, 4 << 64 | 4]);
        assert_eq!(sorted.key(), 0xfedc_ba98_7654_3210);
        // an unsorted partition is one row
        let unsorted = rkyv::to_bytes::<rkyv::rancor::Error>(&canonical_unsorted()).unwrap();
        let unsorted = rkyv::access::<
            ArchivedUnsortedPartitionLayout<Canonical>,
            rkyv::rancor::Error,
        >(&unsorted)
        .expect("a canonical partition validates");
        let judged = unsorted.judge();
        assert_eq!(
            (
                judged.live,
                judged.tombstones,
                judged.ordered,
                judged.counted
            ),
            (1, 0, true, true)
        );
        assert_eq!(unsorted.live_values().count(), 1);
        assert_eq!(unsorted.key(), 0x0123_4567_89ab_cdef);
    }
}
