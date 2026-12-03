//! A scan's spec as its shard reads it: the table's filter and projection a page carried, validated and
//! read back as its table's own types
//! ([F143](../../../../../docs/src/features/scan-rows.md),
//! [O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
//!
//! # Invariants
//!
//! **Every read of a spec a peer sent goes through [`read`]**, which counts it on the thread that read
//! it, so a shard's scan figures say how many specs its pages read and how many bytes they came to.

use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::Strategy;
use rkyv::{Archive, Deserialize};

use crate::shared::partitions::PartitionValidator;
use crate::shared::queries::ScanSpec;
use crate::shared::traits::ShoalTableSupport;

thread_local! {
    /// The scan specs this thread read since it started, and their bytes (O176)
    ///
    /// A shard's admissions and its pages' tasks all run on its executor's thread, so this is the
    /// shard's.
    static SPECS_READ: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

/// Read a scan's spec a page carried as its table's, counted on this thread
///
/// # Arguments
///
/// * `bytes` - The spec's bytes, as a page carried them
///
/// # Errors
///
/// Bytes that are not a spec of this table, by name.
pub fn read<R>(bytes: &[u8]) -> Result<ScanSpec<R>, &'static str>
where
    R: ShoalTableSupport,
    <ScanSpec<R> as Archive>::Archived: rkyv::Portable
        + for<'a> CheckBytes<PartitionValidator<'a>>
        + Deserialize<ScanSpec<R>, Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    // one more spec read, and its bytes, whether or not it reads back
    SPECS_READ.with(|read| {
        let (specs, total) = read.get();
        read.set((specs + 1, total.saturating_add(bytes.len() as u64)));
    });
    ScanSpec::<R>::read(bytes)
}

/// The scan specs this thread read since it started, and their bytes (O176)
#[must_use]
pub fn specs_read() -> (u64, u64) {
    // the thread's own count, as its shard reports it
    SPECS_READ.with(std::cell::Cell::get)
}
