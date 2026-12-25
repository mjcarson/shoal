//! What each partition of a table takes, and the key of one, read without its rows
//! ([F177](../../../../docs/src/features/hot-partitions.md))
//!
//! A table's archive map holds the bytes of every record of every partition, so a pass over it sizes a table
//! and reads no row. What is resident is sized on the shard's loop, a tablet at a time, and laid over it. Only
//! the few partitions an answer names have a record read, for the key a row of it holds.
//!
//! # Invariants
//!
//! **Nothing here holds the loop for a table.** A tablet's resident partitions are the most one step takes, and
//! the map is read by a task, at its device's pace for scans and yielding as it goes.
//!
//! **A partition in memory and on disk is as large as both, only where the one lies over the other.** A partition
//! resident whole hides its archived records, which its next merge replaces.

use std::collections::HashMap;
use std::sync::Arc;

use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::Strategy;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::Archive;

use super::partitions::{ArchivedMaybeRow, SortedPartition, UnsortedPartition};
use super::storage::fs::index::RunReads;
use super::storage::fs::ArchiveMap;
use super::walk::PageMapReads;
use crate::server::errors::ShoalError;
use crate::server::partitions::Top;
use crate::server::scans::{PagePace, TablePace};
use crate::server::ServerError;
use crate::shared::protocol::partitions::PartitionWeight;
use crate::shared::queries::parser::ColumnRole;
use crate::shared::traits::{RkyvSupport, ShoalSortedTable, ShoalUnsortedTable, TableRowFormat, TableSchemaSupport};

/// How many of a map's partitions are stepped over before other tasks are let run
const YIELD_EVERY: usize = 1024;

/// How often a partition's records are looked for again where a pass moved them under a read
const LOOKS: usize = 3;

/// What a table holds in memory of one partition
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResidentSize {
    /// All of it, whatever the archives hold
    Whole(u64),
    /// Rows written over what the archives hold of it
    Over(u64),
    /// Nothing but what was deleted, which hides what the archives hold
    Deleted,
}

/// What a table in memory says of a partition's key
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResidentKey {
    /// Its values, from a row it holds
    Named(Vec<String>),
    /// Every row of it was deleted
    Deleted,
    /// It holds no row to read them from, and the archives may
    Archived,
}

/// A table's partition fields, in the order it declares them
#[must_use]
pub fn key_fields<R: TableSchemaSupport>() -> Vec<&'static str> {
    R::columns()
        .iter()
        .filter(|column| column.has_role(ColumnRole::Partition))
        .map(|column| column.name)
        .collect()
}

/// A row's partition fields, as an archived row prints them
///
/// # Arguments
///
/// * `row` - The row
///
/// # Errors
///
/// Fails if the row cannot be archived.
pub fn key_of<R>(row: &R) -> Result<Vec<String>, ServerError>
where
    R: RkyvSupport + TableSchemaSupport,
    <R as Archive>::Archived:
        TableRowFormat + for<'a> CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    // printed from its archive, as every row a client is shown is, so a key reads the same wherever it is held
    let bytes = <R as RkyvSupport>::serialize(row)?;
    Ok(<R as RkyvSupport>::access(&bytes)?.values_of(&key_fields::<R>()))
}

/// The key of the partition a record of an unsorted table is of, or none for one whose row was deleted
///
/// # Arguments
///
/// * `bytes` - The record
///
/// # Errors
///
/// Fails if the bytes do not validate as a partition of the table.
pub fn unsorted_record_key<R: ShoalUnsortedTable>(bytes: &[u8]) -> Result<Option<Vec<String>>, ServerError>
where
    <R as Archive>::Archived: TableRowFormat,
    for<'a> <UnsortedPartition<R> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    // from a boundary an archive can be read at, wherever the read left it
    let bytes = super::walk::placed(bytes);
    let partition = <UnsortedPartition<R> as RkyvSupport>::access(&bytes)?;
    Ok(match &partition.row {
        ArchivedMaybeRow::Row(row) => Some(row.values_of(&key_fields::<R>())),
        ArchivedMaybeRow::Tombstone => None,
    })
}

/// The key of the partition a record of a sorted table is of, from the first row it holds, or none for one that
/// holds none
///
/// # Arguments
///
/// * `bytes` - The record
///
/// # Errors
///
/// Fails if the bytes do not validate as a partition of the table.
pub fn sorted_record_key<R: ShoalSortedTable>(bytes: &[u8]) -> Result<Option<Vec<String>>, ServerError>
where
    <R as Archive>::Archived: TableRowFormat,
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
    for<'a> <SortedPartition<R> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    // from a boundary an archive can be read at, wherever the read left it
    let bytes = super::walk::placed(bytes);
    let partition = <SortedPartition<R> as RkyvSupport>::access(&bytes)?;
    let first = partition.live_row_values().next();
    Ok(first.map(|row| row.values_of(&key_fields::<R>())))
}

/// Reads of a table's archives and its map that keep to their device's pace for scans
pub struct SizeReads {
    /// The table's map
    map: Arc<ArchiveMap>,
    /// The pace of the device the map lies on, if this node paces its scans
    maps: Option<PagePace>,
    /// The pace of the device its archives lie on
    archives: Option<PagePace>,
}

impl SizeReads {
    /// Read a table's map and archives at the pace of the devices they lie on
    ///
    /// # Arguments
    ///
    /// * `map` - The table's map
    #[must_use]
    pub fn new(map: Arc<ArchiveMap>) -> Self {
        let paced = |pace: Option<&Arc<TablePace>>| pace.cloned().map(PagePace::new);
        SizeReads {
            maps: paced(map.maps_pace()),
            archives: paced(map.pace()),
            map,
        }
    }

    /// Size every partition of a tablet, offering each to those kept
    ///
    /// Returns whether all of it was read before it had to stop.
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `resident` - What of it is in memory
    /// * `top` - The largest so far
    /// * `stop` - Whether to stop, asked every so often
    ///
    /// # Errors
    ///
    /// Fails if the map cannot be read.
    pub async fn size_tablet(
        &mut self,
        tablet: u16,
        mut resident: HashMap<u64, ResidentSize>,
        top: &mut Top,
        stop: &impl Fn() -> bool,
    ) -> Result<bool, ServerError> {
        let mut scan = self.map.scan_tablets(&[tablet]);
        let mut reads = PageMapReads::new(self.maps.as_mut(), None);
        let mut stepped = 0usize;
        while let Some((id, chain)) = scan.next_with(&mut reads).await? {
            // what is in memory hides the archived records, or lies over them
            match resident.remove(&id) {
                None => top.offer(id, PartitionWeight::Bytes(chain.bytes())),
                Some(ResidentSize::Over(bytes)) => top.offer(id, PartitionWeight::Bytes(chain.bytes().saturating_add(bytes))),
                Some(ResidentSize::Whole(bytes)) => top.offer(id, PartitionWeight::Bytes(bytes)),
                Some(ResidentSize::Deleted) => {}
            }
            // the map's pages may all be at hand, which would hold this executor for the tablet
            stepped += 1;
            if stepped % YIELD_EVERY == 0 {
                glommio::executor().yield_now().await;
                if stop() {
                    return Ok(false);
                }
            }
        }
        offer_resident(resident, top);
        Ok(true)
    }

    /// The key of a partition the archives hold, from the first of its records with a row in it
    ///
    /// # Arguments
    ///
    /// * `id` - The partition
    /// * `key_in` - What reads a record's key, none for a record that holds no row
    ///
    /// # Errors
    ///
    /// Fails if a record cannot be read, or does not validate.
    pub async fn key(
        &mut self,
        id: u64,
        key_in: impl Fn(&[u8]) -> Result<Option<Vec<String>>, ServerError>,
    ) -> Result<Option<Vec<String>>, ServerError> {
        'looks: for _ in 0..LOOKS {
            // one the map does not name has no row
            let Some(chain) = self.map.chain_of(id).await? else {
                return Ok(None);
            };
            for record in chain.records() {
                // at the archives' device's pace, as a scan's read of a record is
                let bytes = record.size as u64;
                let mut reads = PageMapReads::new(self.archives.as_mut(), None);
                reads.admit(bytes).await?;
                let read = self.map.read_record(record).await;
                reads.done(bytes);
                match read {
                    Ok(read) => {
                        if let Some(key) = key_in(&read)? {
                            return Ok(Some(key));
                        }
                    }
                    // an archive pass moved it since the map was asked, so ask again
                    Err(ServerError::Shoal(ShoalError::ArchiveMissing { .. })) => continue 'looks,
                    Err(error) => return Err(error),
                }
            }
            return Ok(None);
        }
        // moved under every look, which leaves it unnamed rather than the answer lost
        Ok(None)
    }
}

/// Offer what is only in memory to those kept
///
/// # Arguments
///
/// * `resident` - The partitions the archives hold nothing of
/// * `top` - The largest so far
pub fn offer_resident(resident: HashMap<u64, ResidentSize>, top: &mut Top) {
    for (id, size) in resident {
        if let ResidentSize::Whole(bytes) | ResidentSize::Over(bytes) = size {
            top.offer(id, PartitionWeight::Bytes(bytes));
        }
    }
}
