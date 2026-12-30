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

use crate::client::{Errors, ShqlParseError};
use crate::shared::aggregates::{
    AggregateFields, AggregateKind, AggregateOp, AggregateTerm, Partial, TermValue, MAX_AGGREGATE_TERMS,
};
use crate::shared::groups::{
    Group, GroupAsk, GroupColumn, GroupFieldInfo, GroupFields, GroupKey, GroupOp, Groups, MAX_GROUP_COLUMNS,
};
use crate::shared::identity::TableId;
use crate::shared::partitions::PartitionValidator;
use crate::shared::queries::parser::{
    aggregated_field, rename, rename_column, AggregateFunction, ColumnRole, ParsedAggregate, ParsedGroupBy,
};
use crate::shared::protocol::scan::{PageExpect, RowsPage, SCAN_MAX_SPEC_BYTES};
use crate::shared::queries::NullTests;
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
    /// The fields each row it keeps has a value for, or has none for
    /// ([F196](../../../../docs/src/features/null-tests.md))
    pub nulls: NullTests,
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
            nulls: self.nulls.clone(),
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
            .field("nulls", &self.nulls)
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
            nulls: NullTests::default(),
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

    /// Keep only the rows with no value for a field, tested where the rows are
    /// ([F196](../../../../docs/src/features/null-tests.md))
    ///
    /// Any optional field may be tested, a filter field or not. Every test and the filter have to hold of a row. A
    /// field that is not optional always has a value, so a scan that tests one is refused at its start by name.
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn is_null(mut self, field: R::Groups) -> Self {
        self.nulls.add(field.position(), true);
        self
    }

    /// Keep only the rows with a value for a field, whichever it is, tested where the rows are (F196)
    ///
    /// What [`TableScan::is_null`] says of a field holds here too.
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn is_not_null(mut self, field: R::Groups) -> Self {
        self.nulls.add(field.position(), false);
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
            nulls: self.nulls,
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

    /// What the scan asks of each row, but for its null tests, which [`TableScan::spec_bytes`] adds
    #[must_use]
    pub fn spec(&self) -> ScanSpec<R> {
        ScanSpec {
            filters: self.filters.clone(),
            projection: P::PROJECTION,
        }
    }

    /// Whether the scan keeps every row and every field: the only scan answered in partitions
    #[must_use]
    pub fn is_plain(&self) -> bool {
        self.nulls.is_empty() && self.spec().is_plain()
    }

    /// What the scan asks of each row as its pages carry it: its spec archived, then its null tests
    ///
    /// # Errors
    ///
    /// Why no node would answer it: a null test of a field that always has a value or of one tested twice, or a filter
    /// that could not be archived.
    pub fn spec_bytes(&self) -> Result<Vec<u8>, String>
    where
        ScanSpec<R>: RkyvSupport,
    {
        if let Some(why) = self.nulls.refusal(R::group_fields()) {
            return Err(why);
        }
        let archive = RkyvSupport::serialize(&self.spec())
            .map_err(|error| format!("a scan's filter could not be archived: {error}"))?;
        Ok(self.nulls.follow(&archive))
    }
}

/// A scan parsed from SHQL: its table by name and its spec in bytes, for a caller that does not
/// know the table's type
///
/// `QuerySupport::parse_scan` builds one from `SCAN [<projection> FROM] <table> [WHERE ...] [LIMIT n]`
/// ([F146](../../../../docs/src/features/shql-scan.md)). It scans whole rows, or one of the table's projections of
/// them ([F197](../../../../docs/src/features/shql-scan-projection.md)), in the rows body, and hands each out as the
/// strings a table of results is drawn from.
#[derive(Debug, Clone)]
pub struct ShqlScan {
    /// The table it reads
    pub table: TableId,
    /// The table's name
    pub table_name: &'static str,
    /// The name of each column a row's values come under
    pub headers: Vec<&'static str>,
    /// Its spec, archived: the table's `ScanSpec`, then its null tests if it has any (F196)
    pub spec: Vec<u8>,
    /// The most rows it hands out, none for every row
    pub limit: Option<u64>,
    /// What reads one page's body into its rows' values, refusing all of it unless every chunk
    /// of it is right
    pub read: fn(AlignedVec, &PageExpect<'_>) -> Result<Vec<Vec<String>>, Errors>,
    /// The aggregate it asks instead of rows, for `SCAN <aggregates> FROM <table>`, bound to the table's
    /// fields ([F156](../../../../docs/src/features/shard-aggregates.md))
    pub aggregate: Option<ShqlAggregate>,
}

/// A `SELECT` of aggregates bound to its table: the query that asks for the total, and what reads it
/// ([F195](../../../../docs/src/features/partition-totals.md))
///
/// `QuerySupport::parse_total` builds one from `SELECT <aggregates> FROM <table> WHERE <keys> [AND <filters>]`.
#[derive(Debug, Clone)]
pub struct ShqlTotal<Q> {
    /// The query for the total
    pub query: Q,
    /// The table's name
    pub table_name: &'static str,
    /// What it asks, and what each column the statement named reads of the total
    pub aggregate: ShqlAggregate,
}

/// What a column of an aggregate's total reads of it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateColumn {
    /// `COUNT(*)`: the rows the scan kept
    Count,
    /// A sum, a least or a greatest: the term at this index
    Term(usize),
    /// `AVG(field)`: the sum at this index over the rows that had a value
    Average(usize),
    /// The value of the field at this index among those grouped by, which name a group: a grouped statement's first
    /// columns (F191, [F194](../../../../docs/src/features/group-by-several-fields.md))
    Group(usize),
    /// `COUNT(field)`: the rows with a value, by the group column at this index
    Counted(usize),
    /// The rows with no value for the field the group column at this index counts
    Nulls(usize),
    /// `COUNT(DISTINCT field)`: the distinct values the group column at this index counted
    Distinct(usize),
    /// `APPROX_COUNT_DISTINCT(field)`: the estimate of the group column at this index, written `~1234`
    Approx(usize),
}

/// An aggregate a SCAN statement asks, bound to its table: the terms each page asks, and what each column
/// the statement named reads of their total (F156)
#[derive(Debug, Clone)]
pub struct ShqlAggregate {
    /// The terms each page asks, each once: an average shares its field's sum
    pub terms: Vec<AggregateTerm>,
    /// Each column the statement named, in its order
    pub columns: Vec<AggregateColumn>,
    /// Each column's heading, as the statement spelled it: `COUNT(*)`, `SUM(revenue)`
    pub headings: Vec<String>,
    /// The kind of number the table's field at a position is, if an aggregate may name it
    pub kind_of: fn(u16) -> Option<AggregateKind>,
    /// What its rows are grouped by and what is counted of a group, for a statement with a `GROUP BY`, a count of a
    /// field or of its distinct values, whose total is [`Groups`]; none for one whose total is a [`Partial`]
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md))
    pub group: Option<GroupAsk>,
    /// The table's fields, by position
    pub fields: &'static [GroupFieldInfo],
}

impl ShqlAggregate {
    /// Bind the aggregates of a `SELECT`, which are answered as one total of the partitions it names
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    ///
    /// # Arguments
    ///
    /// * `aggregates` - The aggregates
    /// * `query` - The statement's text, for pointing at what cannot be bound
    ///
    /// # Errors
    ///
    /// What [`bind`](Self::bind) refuses, and a count of a field or of its distinct values, which only a scan answers.
    pub fn bind_total<R: ShoalTableSupport>(
        aggregates: &[ParsedAggregate],
        query: &str,
    ) -> Result<Self, ShqlParseError> {
        // what a group's columns count has no place in a total
        let counted = aggregates.iter().find(|aggregate| {
            matches!(
                aggregate.function,
                AggregateFunction::CountOf | AggregateFunction::CountDistinct | AggregateFunction::ApproxCountDistinct
            )
        });
        if let Some(aggregate) = counted {
            return Err(ShqlParseError::new(
                format!(
                    "{} is asked of a SCAN alone: a SELECT takes COUNT(*), SUM, MIN, MAX and AVG",
                    aggregate.heading()
                ),
                aggregate.start,
                aggregate.end,
                query,
            ));
        }
        Self::bind::<R>(aggregates, &[], query)
    }

    /// Bind a statement's aggregates to a table's fields
    ///
    /// # Arguments
    ///
    /// * `aggregates` - The aggregates
    /// * `group_by` - The fields they are grouped by, none for one total
    /// * `query` - The statement's text, for pointing at what cannot be bound
    ///
    /// # Errors
    ///
    /// A field the table does not aggregate, does not have or cannot group by, or more terms or columns than a
    /// page carries, each pointing at what named it.
    pub fn bind<R: ShoalTableSupport>(
        aggregates: &[ParsedAggregate],
        group_by: &[ParsedGroupBy],
        query: &str,
    ) -> Result<Self, ShqlParseError> {
        let mut terms: Vec<AggregateTerm> = Vec::new();
        let mut columns = Vec::with_capacity(aggregates.len());
        let mut headings = Vec::with_capacity(aggregates.len());
        let mut ask = GroupAsk::default();
        // the group's own values first, each headed by its field (F191, F194)
        for (index, by) in group_by.iter().enumerate() {
            let span = (by.start, by.end);
            ask.by.push(Self::key_field::<R>(&by.field, "grouped by", span, span, query)?);
            columns.push(AggregateColumn::Group(index));
            headings.push(by.field.clone());
        }
        for aggregate in aggregates {
            headings.push(aggregate.heading());
            // a count is the page's own rows, a count of a field a group's column (F191), and every other names a
            // field the table aggregates
            let op = match aggregate.function {
                AggregateFunction::Count => {
                    columns.push(AggregateColumn::Count);
                    continue;
                }
                AggregateFunction::CountOf => {
                    let index = Self::group_column::<R>(&mut ask, GroupOp::Counted, aggregate, query)?;
                    // the rows with a value, and beside them those without
                    columns.extend([AggregateColumn::Counted(index), AggregateColumn::Nulls(index)]);
                    headings.push(format!("{} NULL", aggregate.field.as_deref().unwrap_or_default()));
                    continue;
                }
                AggregateFunction::CountDistinct => {
                    let index = Self::group_column::<R>(&mut ask, GroupOp::Distinct, aggregate, query)?;
                    columns.push(AggregateColumn::Distinct(index));
                    continue;
                }
                AggregateFunction::ApproxCountDistinct => {
                    let index = Self::group_column::<R>(&mut ask, GroupOp::Approx, aggregate, query)?;
                    columns.push(AggregateColumn::Approx(index));
                    continue;
                }
                AggregateFunction::Sum | AggregateFunction::Avg => AggregateOp::Sum,
                AggregateFunction::Min => AggregateOp::Min,
                AggregateFunction::Max => AggregateOp::Max,
            };
            let name = aggregate.field.as_deref().unwrap_or_default();
            let field = <R::Aggregates as AggregateFields>::from_name(name).ok_or_else(|| {
                ShqlParseError::new(
                    format!(
                        "'{name}' is no field of this table an aggregate may name: a field is marked \
                         #[shoal(aggregate)] to be summed, or its least or greatest taken"
                    ),
                    aggregate.start,
                    aggregate.end,
                    query,
                )
                .with_fix(rename_column::<R>(name, aggregated_field(aggregate, query), |column| {
                    column.has_role(ColumnRole::Aggregate)
                }))
            })?;
            let term = AggregateTerm {
                op,
                field: field.position(),
            };
            // each term once, an average sharing its field's sum
            let index = match terms.iter().position(|asked| *asked == term) {
                Some(index) => index,
                None => {
                    if terms.len() == MAX_AGGREGATE_TERMS {
                        return Err(ShqlParseError::new(
                            format!("A statement asks at most {MAX_AGGREGATE_TERMS} sums, leasts and greatests"),
                            aggregate.start,
                            aggregate.end,
                            query,
                        ));
                    }
                    terms.push(term);
                    terms.len() - 1
                }
            };
            columns.push(if aggregate.function == AggregateFunction::Avg {
                AggregateColumn::Average(index)
            } else {
                AggregateColumn::Term(index)
            });
        }
        Ok(ShqlAggregate {
            terms,
            columns,
            headings,
            kind_of: R::aggregate_kind,
            // a statement that asks nothing of a group is answered as it was, its partials in their frames
            group: (ask != GroupAsk::default()).then_some(ask),
            fields: R::group_fields(),
        })
    }

    /// The position of a field whose values are to be keys (F191)
    ///
    /// # Arguments
    ///
    /// * `name` - The field, as written
    /// * `used` - What its values are to be, for saying why they cannot
    /// * `span` - What is blamed for it in the statement
    /// * `named` - Where the field itself was written, which is replaced if it is misspelt
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// A field the table does not have, or whose type's values are no keys.
    fn key_field<R: ShoalTableSupport>(
        name: &str,
        used: &str,
        span: (usize, usize),
        named: (usize, usize),
        query: &str,
    ) -> Result<u16, ShqlParseError> {
        let refused = |why: String| ShqlParseError::new(why, span.0, span.1, query);
        // which fields' types are keys, for the nearest to one there is none of
        let keys = |name: &str| R::group_fields().iter().any(|field| field.name == name && field.kind.is_some());
        let field = <R::Groups as GroupFields>::from_name(name).ok_or_else(|| {
            let fix = rename_column::<R>(name, named, |column| keys(column.name));
            refused(format!("'{name}' is no field of this table")).with_fix(fix)
        })?;
        let position = field.position();
        // which types are keys is their own to say, whatever an alias calls them
        let keyed = R::group_fields()
            .get(usize::from(position))
            .is_some_and(|field| field.kind.is_some());
        if !keyed {
            return Err(refused(format!(
                "'{name}' cannot be {used}: a field can be if it is an integer, a float, a bool, a String, a Uuid, a \
                 time, or an Option of one"
            )));
        }
        Ok(position)
    }

    /// The place of a group's column among those a statement asks, asked once however often it is named (F191)
    ///
    /// # Arguments
    ///
    /// * `ask` - What the statement asks so far
    /// * `op` - What the column counts
    /// * `aggregate` - The aggregate that named it
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// A field the table does not have, one whose values cannot be told apart for a distinct count, or more columns
    /// than a page carries.
    fn group_column<R: ShoalTableSupport>(
        ask: &mut GroupAsk,
        op: GroupOp,
        aggregate: &ParsedAggregate,
        query: &str,
    ) -> Result<usize, ShqlParseError> {
        let name = aggregate.field.as_deref().unwrap_or_default();
        let span = (aggregate.start, aggregate.end);
        let named = aggregated_field(aggregate, query);
        // a count of rows takes a field of any type
        let field = if op == GroupOp::Counted {
            <R::Groups as GroupFields>::from_name(name)
                .ok_or_else(|| {
                    ShqlParseError::new(format!("'{name}' is no field of this table"), span.0, span.1, query)
                        .with_fix(rename_column::<R>(name, named, |_| true))
                })?
                .position()
        } else {
            Self::key_field::<R>(name, "counted by its distinct values", span, named, query)?
        };
        let column = GroupColumn { op, field };
        if let Some(index) = ask.columns.iter().position(|asked| *asked == column) {
            return Ok(index);
        }
        if ask.columns.len() == MAX_GROUP_COLUMNS {
            return Err(ShqlParseError::new(
                format!("A scan counts at most {MAX_GROUP_COLUMNS} fields"),
                span.0,
                span.1,
                query,
            ));
        }
        ask.columns.push(column);
        Ok(ask.columns.len() - 1)
    }

    /// An aggregate's total as a row of a table of results, a column a heading, `NULL` where a term
    /// counted no row
    ///
    /// # Arguments
    ///
    /// * `total` - The total
    #[must_use]
    pub fn row(&self, total: &Partial) -> Vec<String> {
        self.columns
            .iter()
            .map(|column| Self::cell(*column, total.rows, &total.values, None))
            .collect()
    }

    /// A total by group as rows of a table of results, a group a row, the largest first and those of one size in
    /// their values' order, a column a heading ([F191](../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// A statement with no `GROUP BY` is one row, of zeros when its scan kept no row.
    ///
    /// # Arguments
    ///
    /// * `total` - The total
    /// * `most` - The most groups to draw, none for every one
    #[must_use]
    pub fn rows(&self, total: &Groups, most: Option<usize>) -> Vec<Vec<String>> {
        self.rows_keyed(total, most, GroupKey::to_string)
    }

    /// A total by group as [`rows`](Self::rows) draws it, each group's value of each field written by the caller
    ///
    /// A string reading `NULL` and the group of no value are drawn alike by [`rows`](Self::rows), which a caller
    /// that has to tell them apart writes itself.
    ///
    /// # Arguments
    ///
    /// * `total` - The total
    /// * `most` - The most groups to draw, none for every one
    /// * `written` - A group's value of one field as its cell
    #[must_use]
    pub fn rows_keyed(
        &self,
        total: &Groups,
        most: Option<usize>,
        written: impl Fn(&GroupKey) -> String,
    ) -> Vec<Vec<String>> {
        let draw = |key: &GroupKey, group: &Group| -> Vec<String> {
            self.columns
                .iter()
                .map(|column| match column {
                    // the key's value of this field, a cell of its own
                    AggregateColumn::Group(index) => key.fields().get(*index).map_or_else(String::new, &written),
                    column => Self::cell(*column, group.rows, &group.values, Some(group)),
                })
                .collect()
        };
        // one total of no row is still a total
        if total.is_empty() && total.ask().by.is_empty() {
            return vec![draw(&GroupKey::Null, &Group::empty(total.ask(), total.terms()))];
        }
        total.largest(most).into_iter().map(|(key, group)| draw(key, group)).collect()
    }

    /// One cell of a total: `NULL` where a term counted no row
    ///
    /// # Arguments
    ///
    /// * `column` - What it reads
    /// * `rows` - The rows the total, or its group, is of
    /// * `values` - Its terms' values
    /// * `group` - The group, for a total by group
    fn cell(column: AggregateColumn, rows: u64, values: &[TermValue], group: Option<&Group>) -> String {
        let null = || "NULL".to_owned();
        // what a group's column counted, which a total of no groups has none of
        let counted = |index: usize| {
            group
                .and_then(|group| group.columns.get(index))
                .map(crate::shared::groups::ColumnValue::count)
        };
        match column {
            AggregateColumn::Count => rows.to_string(),
            AggregateColumn::Term(index) => values
                .get(index)
                .and_then(|value| value.value)
                .map_or_else(null, |value| value.to_string()),
            AggregateColumn::Average(index) => match values.get(index) {
                // an average over the rows that had a value, rounded as a float is
                #[allow(clippy::cast_precision_loss)]
                Some(value) if value.counted > 0 => value
                    .value
                    .map_or_else(null, |sum| (sum.as_f64() / value.counted as f64).to_string()),
                _ => null(),
            },
            // a group's values are written from its key, and a total of no groups has none
            AggregateColumn::Group(_) => null(),
            AggregateColumn::Counted(index) | AggregateColumn::Distinct(index) => {
                counted(index).map_or_else(null, |count| count.to_string())
            }
            AggregateColumn::Nulls(index) => {
                counted(index).map_or_else(null, |count| rows.saturating_sub(count).to_string())
            }
            // an estimate says it is one
            AggregateColumn::Approx(index) => counted(index).map_or_else(null, |count| format!("~{count}")),
        }
    }
}

/// Read a page's body of rows into each row's values as strings
///
/// What a [`ShqlScan`] that hands out `P` reads its pages with: a projection of its table, or the table's row, which
/// is its own ([F197](../../../../docs/src/features/shql-scan-projection.md)).
///
/// # Arguments
///
/// * `body` - The page's body, in a buffer aligned to sixteen
/// * `expect` - What the answer's head says of it, and what its page may hold
///
/// # Errors
///
/// A body that is not what its answer describes, none of its rows handed out.
pub fn shql_rows<P>(body: AlignedVec, expect: &PageExpect<'_>) -> Result<Vec<Vec<String>>, Errors>
where
    P: ShoalProjection,
    <P as Archive>::Archived: TableRowFormat,
    ArchivedGetRows<P>: rkyv::Portable + for<'a> rkyv::bytecheck::CheckBytes<PartitionValidator<'a>>,
{
    let page = RowsPage::<P>::read(body, expect)?;
    Ok(page.rows().map(TableRowFormat::row_values).collect())
}

/// A SHQL `LIST <bucket> [LIMIT n]` statement bound to a schema's bucket, each object it hands out
/// drawn as a row of [`ShqlList::HEADERS`] ([F160](../../../../docs/src/features/shql-list.md))
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShqlList {
    /// The bucket it lists
    pub bucket: crate::shared::identity::BucketId,
    /// The bucket's name, its marker's
    pub bucket_name: &'static str,
    /// The most objects it hands out, none for every one
    pub limit: Option<u64>,
}

impl ShqlList {
    /// The name of each column a listed object's values come under
    pub const HEADERS: [&'static str; 5] = ["path", "size", "etag", "modified_ms", "content_type"];

    /// Parse a `LIST` statement and bind it to one of a schema's buckets by name
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// A statement that does not parse, or names a bucket the schema does not declare, pointing at
    /// the bucket's name.
    pub fn parse<S: crate::shared::traits::QuerySupport>(query: &str) -> Result<Self, ShqlParseError> {
        let parsed = crate::shared::queries::parser::ParsedList::new(query)?;
        // the bucket by its marker's name, among those the schema declares
        let Some((bucket_name, bucket)) = S::bucket_ids()
            .into_iter()
            .find(|(name, _)| *name == parsed.bucket_name)
        else {
            let (start, end) = parsed.bucket_span;
            let known = S::bucket_names().iter().copied();
            return Err(ShqlParseError::new(
                format!("Unknown bucket '{}'", parsed.bucket_name),
                start,
                end,
                query,
            )
            .with_fix(rename(&parsed.bucket_name, parsed.bucket_span, known)));
        };
        Ok(ShqlList {
            bucket,
            bucket_name,
            limit: parsed.limit.map(|limit| limit as u64),
        })
    }

    /// A listed object as a row of [`ShqlList::HEADERS`]
    ///
    /// # Arguments
    ///
    /// * `object` - The object
    #[must_use]
    pub fn row(object: &crate::shared::listing::ListedObject) -> Vec<String> {
        vec![
            object.path.clone(),
            object.size.to_string(),
            object.etag(),
            object.modified_ms.to_string(),
            object.content_type.clone(),
        ]
    }
}
