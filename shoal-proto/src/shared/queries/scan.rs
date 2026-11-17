//! A scan of a table: what it asks of each row, and what a caller builds to start one
//! ([F143](../../../../docs/src/features/scan-rows.md))
//!
//! A scan reads a table whole, a page at a time, in no order across tablets. What it asks of
//! each row is what a get asks: the table's own filter, a set of values for each filterable
//! field, and one of the table's projections ([`ScanSpec`]). A caller builds one as a
//! [`TableScan`], which the table derives name `{Row}Scan`: a get without keys.
//!
//! # Invariants
//!
//! **A spec is the table's own types.** Its filter is `R::Filters` and its projection
//! `R::Projection`, the shapes a get carries, so its layout is covered by the table's fingerprint
//! and moves when a get's does.
//!
//! **A spec a peer sent is validated before anything of it is read**, in a buffer aligned to
//! sixteen, as exactly its own bytes, with a bound on how deep its pointers nest
//! ([`ScanSpec::read`]).

use std::marker::PhantomData;
use std::num::NonZeroUsize;

use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::Strategy;
use rkyv::util::AlignedVec;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::{Archive, Deserialize, Serialize};

use crate::shared::identity::TableId;
use crate::shared::partitions::PartitionValidator;
use crate::client::Errors;
use crate::shared::protocol::scan::{PageExpect, RowsPage, SCAN_MAX_SPEC_BYTES};
use crate::shared::responses::ArchivedGetRows;
use crate::shared::traits::{RkyvSupport, ShoalProjection, ShoalTableSupport, TableRowFormat};

/// The deepest a spec's pointers may nest: a filter is a struct of options of vectors of values
const SPEC_MAX_DEPTH: usize = 16;

/// What a scan of a table asks of each row: the table's own filter and one of its projections
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub struct ScanSpec<R: ShoalTableSupport> {
    /// The rows to keep, none for every row
    pub filters: Option<R::Filters>,
    /// The subset of each row's fields the scan is answered with
    pub projection: R::Projection,
}

impl<R: ShoalTableSupport> RkyvSupport for ScanSpec<R> where
    ScanSpec<R>: for<'a> Serialize<
        Strategy<
            rkyv::ser::Serializer<AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, rkyv::ser::sharing::Share>,
            rkyv::rancor::Error,
        >,
    >
{
}

impl<R: ShoalTableSupport> ScanSpec<R> {
    /// Whether the scan keeps every row and every field: the only scan answered in partitions
    #[must_use]
    pub fn is_plain(&self) -> bool {
        self.filters.is_none() && self.projection == R::Projection::default()
    }

    /// Whether the scan names a projection, which a page answered as an aggregate may not
    /// ([F156](../../../../docs/src/features/shard-aggregates.md))
    #[must_use]
    pub fn is_projected(&self) -> bool {
        self.projection != R::Projection::default()
    }

    /// Read a spec a peer sent, validated before anything of it is read
    ///
    /// # Arguments
    ///
    /// * `bytes` - The spec's bytes, as a page carried them
    ///
    /// # Errors
    ///
    /// Bytes that are not a spec of this table, by name.
    pub fn read(bytes: &[u8]) -> Result<Self, &'static str>
    where
        <ScanSpec<R> as Archive>::Archived: rkyv::Portable
            + for<'a> CheckBytes<PartitionValidator<'a>>
            + Deserialize<ScanSpec<R>, Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    {
        if bytes.is_empty() || bytes.len() > SCAN_MAX_SPEC_BYTES {
            return Err("a scan's spec is empty or longer than a page may carry");
        }
        // in a buffer aligned as its archive needs, whatever the frame's was
        let mut aligned = AlignedVec::<16>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);
        // exactly its own bytes, its depth bounded
        let mut validator = Validator::new(
            ArchiveValidator::with_max_depth(&aligned, NonZeroUsize::new(SPEC_MAX_DEPTH)),
            SharedValidator::new(),
        );
        let archived = rkyv::api::access_with_context::<<ScanSpec<R> as Archive>::Archived, _, rkyv::rancor::Error>(
            &aligned,
            &mut validator,
        )
        .map_err(|_| "a scan's spec is not its table's filter and projection")?;
        rkyv::deserialize::<ScanSpec<R>, rkyv::rancor::Error>(archived)
            .map_err(|_| "a scan's spec cannot be read back")
    }
}

/// A scan of a table, as a caller builds one: a get without keys
///
/// The table derives name this `{Row}Scan`. It is typed by what its rows come back as, the row
/// itself until a projection is named.
///
/// # Examples
///
/// ```ignore
/// // every released movie's title, a page at a time
/// let scan = MovieScan::new()
///     .filters(MovieFilter::default().status(vec!["Released".to_owned()]))
///     .projection::<MovieTitle>();
/// ```
pub struct TableScan<R: ShoalTableSupport, P: ShoalProjection<Row = R>> {
    /// The rows to keep, none for every row
    pub filters: Option<R::Filters>,
    /// The most rows the scan hands out, none for every row
    pub limit: Option<u64>,
    /// Whether the scan asks to be answered in its table's partitions as they lie
    pub partitions: bool,
    /// What its rows come back as
    row: PhantomData<fn() -> P>,
}

impl<R: ShoalTableSupport, P: ShoalProjection<Row = R>> Clone for TableScan<R, P> {
    /// The same scan again
    fn clone(&self) -> Self {
        TableScan {
            filters: self.filters.clone(),
            limit: self.limit,
            partitions: self.partitions,
            row: PhantomData,
        }
    }
}

impl<R: ShoalTableSupport, P: ShoalProjection<Row = R>> std::fmt::Debug for TableScan<R, P> {
    /// The scan's table, filter, limit and body
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableScan")
            .field("table", &R::name())
            .field("filters", &self.filters)
            .field("projection", &P::PROJECTION)
            .field("limit", &self.limit)
            .field("partitions", &self.partitions)
            .finish()
    }
}

impl<R: ShoalTableSupport + ShoalProjection<Row = R>> TableScan<R, R> {
    /// A scan of every row of the table, whole
    #[must_use]
    pub fn new() -> Self {
        TableScan {
            filters: None,
            limit: None,
            partitions: false,
            row: PhantomData,
        }
    }
}

impl<R: ShoalTableSupport + ShoalProjection<Row = R>> Default for TableScan<R, R> {
    /// A scan of every row of the table, whole
    fn default() -> Self {
        TableScan::new()
    }
}

impl<R: ShoalTableSupport, P: ShoalProjection<Row = R>> TableScan<R, P> {
    /// Keep only the rows a filter matches, applied where the rows are
    ///
    /// # Arguments
    ///
    /// * `filters` - The filter, built as a get's is
    #[must_use]
    pub fn filters(mut self, filters: R::Filters) -> Self {
        self.filters = Some(filters);
        self
    }

    /// Stop once this many rows have been handed out
    ///
    /// # Arguments
    ///
    /// * `limit` - The most rows to hand out
    #[must_use]
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Ask for a subset of each row's fields instead of the whole row, applied where the rows are
    ///
    /// The type parameter names the projection, so a projection of another table does not compile.
    #[must_use]
    pub fn projection<Q: ShoalProjection<Row = R>>(self) -> TableScan<R, Q> {
        TableScan {
            filters: self.filters,
            limit: self.limit,
            partitions: self.partitions,
            row: PhantomData,
        }
    }

    /// Ask to be answered in the table's partitions as they lie, which the client decodes into
    /// the same rows: the node spends less and the client more
    ///
    /// Only a scan with no filter and no projection may ask; any other is refused by name.
    #[must_use]
    pub fn partitions(mut self) -> Self {
        self.partitions = true;
        self
    }

    /// The table the scan reads
    #[must_use]
    pub fn table() -> TableId {
        TableId::of(R::name())
    }

    /// The table's name
    #[must_use]
    pub fn table_name() -> &'static str {
        R::name()
    }

    /// What the scan asks of each row
    #[must_use]
    pub fn spec(&self) -> ScanSpec<R> {
        ScanSpec {
            filters: self.filters.clone(),
            projection: P::PROJECTION,
        }
    }
}

/// A scan parsed from SHQL: its table by name and its spec in bytes, for a caller that does not
/// know the table's type
///
/// `QuerySupport::parse_scan` builds one from `SCAN <table> [WHERE ...] [LIMIT n]`
/// ([F146](../../../../docs/src/features/shql-scan.md)). It scans whole rows in the rows body, and
/// hands each row out as the strings a table of results is drawn from.
#[derive(Debug, Clone)]
pub struct ShqlScan {
    /// The table it reads
    pub table: TableId,
    /// The table's name
    pub table_name: &'static str,
    /// The name of each column a row's values come under
    pub headers: Vec<&'static str>,
    /// Its spec, archived: the table's `ScanSpec`
    pub spec: Vec<u8>,
    /// The most rows it hands out, none for every row
    pub limit: Option<u64>,
    /// What reads one page's body into its rows' values, refusing all of it unless every chunk
    /// of it is right
    pub read: fn(AlignedVec, &PageExpect) -> Result<Vec<Vec<String>>, Errors>,
}

/// Read a page's body of whole rows into each row's values as strings
///
/// What a [`ShqlScan`] of table `R` reads its pages with.
///
/// # Arguments
///
/// * `body` - The page's body, in a buffer aligned to sixteen
/// * `expect` - What the answer's head says of it, and what its page may hold
///
/// # Errors
///
/// A body that is not what its answer describes, none of its rows handed out.
pub fn shql_rows<R>(body: AlignedVec, expect: &PageExpect) -> Result<Vec<Vec<String>>, Errors>
where
    R: ShoalTableSupport + ShoalProjection<Row = R>,
    <R as Archive>::Archived: TableRowFormat,
    ArchivedGetRows<R>: rkyv::Portable + for<'a> rkyv::bytecheck::CheckBytes<PartitionValidator<'a>>,
{
    let page = RowsPage::<R>::read(body, expect)?;
    Ok(page.rows().map(TableRowFormat::row_values).collect())
}
