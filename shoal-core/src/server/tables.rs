//! Tables are how different data is stored in Thorium
//!
//! Several different types of tables exist with different trade offs:
//!
//! - Persistent, which write every row to an intent log before answering
//! - Ephemeral, which are the same tables with a storage engine that writes nothing
//!
//! The ephemeral pair are aliases rather than their own implementations, so the two kinds cannot
//! drift apart. See the `ephemeral` module for what that costs and what it buys.
//!
//! A bucket is not a table but the two persistent unsorted tables its object metadata lives in,
//! held by the field of the schema that declares it ([F79](../../../docs/src/features/bucket-schema.md)).

mod bucket;
mod ephemeral;
mod partitions;
mod persistent;
mod resident;
pub mod saved;
pub mod sizes;
pub mod storage;
pub mod walk;

pub use bucket::Bucket;
pub use ephemeral::{EphemeralSortedTable, EphemeralUnsortedTable};
pub use partitions::{walk_validated, CheckedRecord, Look, PartitionBytes, PartitionRead, RecordBytes, SharedRecord};
pub use persistent::{
    intent_row, ApplyStep, IntentForm, PartitionLoad, PersistentSortedTable, PersistentUnsortedTable,
};
pub(crate) use persistent::order::key_collisions;
pub use resident::ResidentPartitions;

/// Crate private internals, re-exported so the benches in `shoal/benches` can reach them
///
/// A criterion bench is a separate binary that links this crate from outside, so it can only
/// see public items. The partition types are the hottest CPU bound code in the tree and are
/// exactly what a micro benchmark needs to reach, but making them public outright would
/// commit us to an API we do not want to promise.
///
/// This module is **not** a supported API. It carries no stability guarantee, it is compiled
/// only under the `bench` feature, and nothing outside `shoal/benches` should use it.
#[cfg(feature = "bench")]
#[doc(hidden)]
pub mod bench_exports {
    pub use super::partitions::{
        MaybeLoaded, MaybeRow, PartitionSupport, SeekBytes, SortedPartition, UnsortedPartition,
        ValidatedArchive,
    };
    // how a cold sorted partition is held, since F133 - a benchmark of the archived read path has
    // to build one to hold a partition as `MaybeLoaded::Accessible` (Resolved #367)
    pub use super::partitions::ValidatedPieces;
    // what a scan fills, since F27 - a scan benchmark has to build one to call `get`
    pub use super::persistent::RowSink;
}
