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
//! Its filter's long fields are held for lookup as it is read, beside it in a [`HeldSpec`], so every
//! row the page reads is looked up in them rather than searched in a line
//! ([O207](../../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)).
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
//!
//! **A null test names a field its table has and that may be without a value, checked as its spec is read**
//! ([F180](../../../../../docs/src/features/null-tests.md)), so no row meets one it has no answer to. They are held
//! beside the spec and never in it, so whatever asks if a scan keeps every row asks [`HeldSpec::filters_rows`] or
//! [`ReadSpec::is_plain`], never the spec's filter alone.
//!
//! **A [`HeldSpec`]'s set is built from its own spec's filter, and used with no other** (O207). It holds
//! the positions of that filter's values, never the values.

use std::any::Any;
use std::sync::Arc;

use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::Strategy;
use rkyv::{Archive, Deserialize};

use crate::server::ServerError;
use crate::shared::partitions::PartitionValidator;
use crate::shared::queries::{NullTests, ScanSpec};
use crate::shared::traits::ShoalTableSupport;

thread_local! {
    /// The scan specs this thread read since it started, and their bytes (O176)
    ///
    /// A shard's admissions and its pages' tasks all run on its executor's thread, so this is the
    /// shard's.
    static SPECS_READ: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

/// Read a scan's spec a page carried as its table's, with its null tests, counted on this thread
///
/// # Arguments
///
/// * `bytes` - The spec's bytes, as a page carried them
///
/// # Errors
///
/// Bytes that are not a spec of this table, and null tests its rows have no answer to, by name.
pub fn read<R>(bytes: &[u8]) -> Result<(ScanSpec<R>, NullTests), &'static str>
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
    // its tests come after it, if it has any (F180)
    let (archive, nulls) = NullTests::split(bytes)?;
    if nulls.refusal(R::group_fields()).is_some() {
        return Err("a scan's null test names a field twice, or one its table does not have or that always has a value");
    }
    ScanSpec::<R>::read(archive).map(|spec| (spec, nulls))
}

/// The scan specs this thread read since it started, and their bytes (O176)
#[must_use]
pub fn specs_read() -> (u64, u64) {
    // the thread's own count, as its shard reports it
    SPECS_READ.with(std::cell::Cell::get)
}

/// A scan's spec as its table's own types, with its filter's long fields held for lookup
/// ([O207](../../../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
pub struct HeldSpec<R: ShoalTableSupport> {
    /// The spec as its page carried it
    pub spec: ScanSpec<R>,
    /// Its filter's long fields' values held for lookup, built once from `spec`'s filter
    pub set: R::FilterSet,
    /// The fields each row it keeps has a value for, or has none for (F180)
    nulls: NullTests,
}

impl<R: ShoalTableSupport> HeldSpec<R> {
    /// Hold a spec, its filter's long fields held for lookup
    ///
    /// # Arguments
    ///
    /// * `spec` - The spec, as its table's types
    /// * `nulls` - Its null tests, each of an optional field of the table
    #[must_use]
    pub fn new(spec: ScanSpec<R>, nulls: NullTests) -> Self {
        // built once, for every row the page reads; a spec with no filter holds nothing
        let set = spec.filters.as_ref().map(R::filter_set).unwrap_or_default();
        HeldSpec { spec, set, nulls }
    }

    /// Whether the spec may drop a row, by its filter or a null test, so that each row has to be held to it
    #[inline]
    #[must_use]
    pub fn filters_rows(&self) -> bool {
        self.spec.filters.is_some() || !self.nulls.is_empty()
    }

    /// Whether a row where it lies archived is kept by the spec's filter and its null tests, kept by a spec that names
    /// neither
    ///
    /// # Arguments
    ///
    /// * `row` - The row, archived
    #[inline]
    #[must_use]
    pub fn keeps_archived(&self, row: &<R as Archive>::Archived) -> bool {
        // whether a field has a value is read of its option alone, so it is asked first
        self.nulls.keep(|field| R::has_value(field, row))
            // the held fields looked up, the rest searched in a line
            && self
                .spec
                .filters
                .as_ref()
                .is_none_or(|filter| R::is_filtered_archived_by(filter, &self.set, row))
    }

    /// Whether a resident row is kept by the spec's filter and its null tests, kept by a spec that names neither
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    #[inline]
    #[must_use]
    pub fn keeps(&self, row: &R) -> bool {
        self.nulls.keep(|field| row.has_value_native(field))
            // the held fields looked up, the rest searched in a line
            && self
                .spec
                .filters
                .as_ref()
                .is_none_or(|filter| R::is_filtered_by(filter, &self.set, row))
    }
}

/// A scan's spec read once as its table's own types, held for its page's life
/// ([O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
#[derive(Clone)]
pub struct ReadSpec {
    /// The spec, a `HeldSpec<R>` of the table it was read for
    typed: Arc<dyn Any + Send + Sync>,
    /// Whether it keeps every row and every field, the only scan answered in partitions
    plain: bool,
    /// Whether it names a projection, which a page answered as an aggregate may not
    projected: bool,
}

impl ReadSpec {
    /// Hold a spec read as its table's, judged as it is held and its filter's long fields held for lookup
    ///
    /// # Arguments
    ///
    /// * `spec` - The spec, as its table's types
    /// * `nulls` - Its null tests, each of an optional field of the table
    #[must_use]
    pub fn new<R>(spec: ScanSpec<R>, nulls: NullTests) -> Self
    where
        R: ShoalTableSupport,
        ScanSpec<R>: Send + Sync + 'static,
    {
        // what admission asks of it, judged once
        let plain = spec.is_plain() && nulls.is_empty();
        let projected = spec.is_projected();
        ReadSpec {
            typed: Arc::new(HeldSpec::new(spec, nulls)),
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
    pub fn of<R>(&self) -> Result<&HeldSpec<R>, ServerError>
    where
        R: ShoalTableSupport,
        ScanSpec<R>: 'static,
    {
        // the one type it was held as
        self.typed.downcast_ref::<HeldSpec<R>>().ok_or_else(|| {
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
