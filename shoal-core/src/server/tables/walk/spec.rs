//! A scan's spec as its shard reads it: the table's filter and projection a page carried, validated and
//! read back as its table's own types
//! ([F143](../../../../../docs/src/features/scan-rows.md),
//! [O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
//!
//! A page reads its spec once, at its first admission, into a [`ReadSpec`]: the table's own
//! `ScanSpec<R>` behind an `Arc`, with whether it keeps every row and every field and whether it
//! names a projection judged as it is read. The page's ask carries it through its route to another
//! executor, its wait for its copies and its task, and every walk's rows and folds take it as it is.
//!
//! # Invariants
//!
//! **Every read of a spec a peer sent goes through [`read`]**, which counts it on the thread that read
//! it, so a shard's scan figures say how many specs its pages read and how many bytes they came to.
//!
//! **A page reads its spec once.** Only an ask that holds no [`ReadSpec`] has its bytes read, and the
//! read is kept in the ask, so neither a route, a wait nor a walk reads it again.
//!
//! **A [`ReadSpec`] is read back only as the table it was read for.** [`ReadSpec::of`] refuses any
//! other by name, so a page's spec can never be taken as another table's.

use std::any::Any;
use std::sync::Arc;

use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::Strategy;
use rkyv::{Archive, Deserialize};

use crate::server::ServerError;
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

/// A scan's spec read once as its table's own types, held for its page's life
/// ([O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
#[derive(Clone)]
pub struct ReadSpec {
    /// The spec, a `ScanSpec<R>` of the table it was read for
    typed: Arc<dyn Any + Send + Sync>,
    /// Whether it keeps every row and every field, the only scan answered in partitions
    plain: bool,
    /// Whether it names a projection, which a page answered as an aggregate may not
    projected: bool,
}

impl ReadSpec {
    /// Hold a spec read as its table's, judged as it is held
    ///
    /// # Arguments
    ///
    /// * `spec` - The spec, as its table's types
    #[must_use]
    pub fn new<R>(spec: ScanSpec<R>) -> Self
    where
        R: ShoalTableSupport,
        ScanSpec<R>: Send + Sync + 'static,
    {
        // what admission asks of it, judged once
        let plain = spec.is_plain();
        let projected = spec.is_projected();
        ReadSpec {
            typed: Arc::new(spec),
            plain,
            projected,
        }
    }

    /// Whether the spec keeps every row and every field, the only scan answered in partitions (F143)
    #[must_use]
    pub fn is_plain(&self) -> bool {
        self.plain
    }

    /// Whether the spec names a projection, which a page answered as an aggregate may not (F156)
    #[must_use]
    pub fn is_projected(&self) -> bool {
        self.projected
    }

    /// The spec as the table it was read for
    ///
    /// # Errors
    ///
    /// A spec read for another table, by name: a page's spec is only ever read back as its own table's.
    pub fn of<R>(&self) -> Result<&ScanSpec<R>, ServerError>
    where
        R: ShoalTableSupport,
        ScanSpec<R>: 'static,
    {
        // the one type it was held as
        self.typed.downcast_ref::<ScanSpec<R>>().ok_or_else(|| {
            ServerError::GlommioGeneric(format!(
                "a scan's spec was read for another table than {}",
                std::any::type_name::<R>()
            ))
        })
    }
}

impl PartialEq for ReadSpec {
    /// Two specs are the same read, one page's carried to its walks and its encode steps (O188): a spec is
    /// never read twice for a page, so the same read is the same spec
    fn eq(&self, other: &Self) -> bool {
        // the one read both share
        Arc::ptr_eq(&self.typed, &other.typed)
    }
}

impl Eq for ReadSpec {}

impl std::fmt::Debug for ReadSpec {
    /// What admission judged of the spec, since its filter's values are the table's own and many
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadSpec")
            .field("plain", &self.plain)
            .field("projected", &self.projected)
            .finish_non_exhaustive()
    }
}
