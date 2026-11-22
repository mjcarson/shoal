//! M27's exit's schema: the reference cell beside a declared order to read in order
//! ([M27](../../docs/src/future-work/scans/milestones.md#m27-ordered-scans-by-declared-order))
//!
//! The cell is the scans spikes' own, a kibibyte row a partition loaded from the same `Cell.jsonl`, so the
//! foreground beside an ordered read is the one every scan before it was judged beside. [`Series`] is what an
//! ordered read reads: streams' values by sequence, a stream placing its partitions over four tablets and its
//! sequences ordering them, each value covered, so an ordered read of its entries is answered from the index
//! alone and one of its whole rows walks each partition. A schema of its own, apart from
//! [`ScanLab`](crate::ScanLab), so M23's runs and their fingerprints stay as they were.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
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
#[shoal_table(db = "SeriesLab", dataset)]
pub struct Cell {
    /// The row's id, which it is partitioned by
    #[shoal(partition)]
    pub id: u64,
    /// Its bytes, so a row has the reference cell's width
    pub body: String,
}

/// A stream's value at one sequence, placed by its stream over four tablets and ordered by its sequence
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
#[shoal_table(db = "SeriesLab", dataset, spread = 4)]
pub struct Series {
    /// The stream, whose hash places its partitions over four tablets
    #[shoal(partition, place)]
    pub stream: u64,
    /// The sequence, which orders a stream's partitions in each tablet's index
    #[shoal(partition, order)]
    pub seq: u64,
    /// The stream's value at it, which each entry covers
    #[shoal(cover)]
    pub value: i64,
    /// The rest of the row, which no entry covers
    pub body: String,
}

/// M27's exit's schema
#[shoal::db]
pub struct SeriesLab {
    /// The foreground's rows
    pub cell: PersistentUnsortedTable<Cell, FileSystem>,
    /// The streams an ordered read reads
    pub series: PersistentUnsortedTable<Series, FileSystem>,
}

#[cfg(test)]
mod tests {
    use super::Series;
    use shoal::shared::traits::{PartitionKeySupport, ShoalUnsortedTable};

    /// A stream's sequences encode in order, under the four tablets its spread deals them to
    #[test]
    fn a_streams_sequences_encode_in_order_over_its_spread() {
        let mut tablets = std::collections::BTreeSet::new();
        let mut last: Option<Vec<u8>> = None;
        for seq in 0..256u64 {
            let row = Series { stream: 5, seq, value: 0, body: String::new() };
            let (mut key, mut cover) = (Vec::new(), Vec::new());
            assert!(row.order_entry(row.get_partition_key(), &mut key, &mut cover).expect("an entry"));
            tablets.insert(u16::from_be_bytes([key[0], key[1]]));
            // past its tablet's two bytes, each sequence after the one before
            if let Some(last) = &last {
                assert!(key[2..] > last[2..], "sequence {seq} is out of order");
            }
            last = Some(key);
        }
        assert!(tablets.len() <= 4 && tablets.len() > 1, "{tablets:?}");
    }
}
