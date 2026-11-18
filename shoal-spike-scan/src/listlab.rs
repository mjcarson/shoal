//! M26's exit's schema: the reference cell beside two buckets to list
//! ([M26](../../docs/src/future-work/scans/milestones.md#m26-listing-a-buckets-objects))
//!
//! The cell is the scans spikes' own, a kibibyte row a partition loaded from the same `Cell.csv`, so the
//! foreground beside a listing is the one every scan before it was judged beside. The two buckets are
//! what a listing reads: [`Inline`]'s objects held inline in their `ObjectMeta` rows, and [`Striped`]'s
//! past the inline threshold, as stripes on each host's pool device. A schema of its own, apart from
//! [`ScanLab`](crate::ScanLab), since a node refuses to start with a declared bucket bound to no pool and
//! M23's other runs bind none.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::tables::Bucket;
use shoal::{FileSystem, PersistentUnsortedTable, ShoalUnsortedTable};

/// The foreground's table, as [`crate::Cell`] is: one row of about a kibibyte a partition, kept resident
#[derive(
    Debug,
    Clone,
    PartialEq,
    Archive,
    Serialize,
    Deserialize,
    serde::Deserialize,
    serde::Serialize,
    ShoalUnsortedTable,
    DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ListLab", dataset)]
pub struct Cell {
    /// The row's id, which it is partitioned by
    #[shoal(partition)]
    pub id: u64,
    /// Its bytes, so a row has the reference cell's width
    pub body: String,
}

/// Names the bucket of objects held inline in their rows
pub struct Inline;

/// Names the bucket of objects past the inline threshold, held as stripes
pub struct Striped;

/// M26's exit's schema
#[shoal::db]
pub struct ListLab {
    /// The foreground's rows
    pub cell: PersistentUnsortedTable<Cell, FileSystem>,
    /// Objects held inline, which a listing reads by their rows' fields records
    pub inline: Bucket<Inline>,
    /// Objects held as stripes, whose rows a listing reads as they are
    pub striped: Bucket<Striped>,
}
