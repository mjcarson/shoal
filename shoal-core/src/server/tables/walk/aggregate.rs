//! A scan page's aggregate, as its shard folds it ([F156](../../../../../docs/src/features/shard-aggregates.md))
//!
//! A page asked for an aggregate reads its partitions exactly as a page answered in rows does, as the walk
//! handed them out, and holds each live row to the scan's filter where it lies. It hands none of them out:
//! it counts the rows it keeps and folds each term of the aggregate, a sum, a least or a greatest of one
//! field, over them into a [`Partial`], which its answer carries in its frame.
//!
//! # Invariants
//!
//! **Every live row the walk handed out is counted once or dropped by the filter, never both**, as a page in
//! rows hands it out once: the partitions are the walk's, each key once, and a partition the walk cut holds
//! only the rows up to where it was cut.
//!
//! **The page's steps are taken for every row read, and the core offered up after every row held to a filter
//! or folded into a term**, since neither cost is in a row's bytes
//! ([Resolved #382](../../../../../docs/src/appendix/resolved/dropped-rows-stepped.md)).
//!
//! **A page that counts alone, with no filter and no term, reads no row**: its count is each partition's live
//! rows as the walk counted them, which a page in partitions hands out as its rows too. Its walk counts a
//! resident partition held whole at its capture, where it lies, within the capture's
//! [`COUNT_ROWS`](super::COUNT_ROWS), and hands it out by its rows alone with no bytes, so such a partition is
//! only ever folded here
//! ([O184](../../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)).
//! An archived partition its table counts from its entry, an unsorted table's whole record of one row, is
//! handed out the same way, its record never read, drawn or paced
//! ([O185](../../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)):
//! **an entry's count is only ever the live rows a read of its records would hand out.** Neither is handed out
//! as a partition: the walk counts them and their live rows, and [`AggregateBody::fold_counted`] folds that count
//! as the partitions it stands for would be folded, so a walk of 65,536 of them allocates nothing for them
//! ([O231](../../../../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow)).

use crate::server::steps::Steps;
use crate::server::ServerError;
use crate::shared::aggregates::{AggregateError, AggregateTerm, Number, Partial};
use crate::shared::groups::{GroupAsk, GroupEntry, GroupKeyRef, GroupRow, Groups};
use crate::shared::levels::LatencyLevel;
use crate::shared::partitions::{ArchivedPartition, PartitionedRow};
use crate::shared::protocol::scan::encode_groups;
use crate::shared::traits::ShoalTableSupport;

use super::rows::RowsBody;
use super::spec::HeldSpec;
use super::{CountedPartitions, WalkedPartition};

/// A page's aggregate being folded: a table's partitions folded into it a step at a time
pub type AggregateFold<'a> = futures::future::LocalBoxFuture<'a, Result<(), ServerError>>;

/// A page's aggregate as its shard folds it: its partial, and what it read to fold it
#[derive(Debug)]
pub struct AggregateBody {
    /// What the page's rows came to: its count, and each term's value
    partial: Partial,
    /// The groups the page's rows fell into, for a page that asks for them, whose partial then only counts
    /// ([F191](../../../../../docs/src/features/grouped-aggregates.md))
    groups: Option<Groups>,
    /// Whether the page counts its rows alone: no filter and no term, so no row is read
    count_only: bool,
    /// The rows read, before the filter
    rows_read: u64,
    /// The partitions read
    partitions_read: u32,
    /// The bytes of work its page's steps were told of while it was folded
    stepped: u64,
}

impl AggregateBody {
    /// An aggregate of no rows yet
    ///
    /// # Arguments
    ///
    /// * `terms` - The aggregate's terms, each a sum, a least or a greatest of one field
    /// * `count_only` - Whether the page counts its rows alone, its scan keeping every row and asking no term
    #[must_use]
    pub fn new(terms: &[AggregateTerm], count_only: bool) -> Self {
        AggregateBody {
            partial: Partial::empty(terms),
            groups: None,
            count_only: count_only && terms.is_empty(),
            rows_read: 0,
            partitions_read: 0,
            stepped: 0,
        }
    }

    /// An aggregate by group of no rows yet ([F191](../../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// # Arguments
    ///
    /// * `ask` - The fields to group by, and what to count of each group
    /// * `terms` - The terms of each group
    #[must_use]
    pub fn grouped(ask: &GroupAsk, terms: &[AggregateTerm]) -> Self {
        AggregateBody {
            groups: Some(Groups::empty(ask, terms)),
            // the page's own partial counts its rows, whose terms are their groups'
            ..AggregateBody::new(&[], false)
        }
    }

    /// About the bytes the page's groups hold, which its answer bound counts; none for a page of no groups
    #[must_use]
    pub fn group_bytes(&self) -> u64 {
        self.groups.as_ref().map_or(0, Groups::bytes)
    }

    /// Whether the page's rows are folded into groups
    #[must_use]
    pub fn is_grouped(&self) -> bool {
        self.groups.is_some()
    }

    /// What the page's rows came to so far
    #[must_use]
    pub fn partial(&self) -> &Partial {
        &self.partial
    }

    /// The rows kept so far
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.partial.rows
    }

    /// The rows read so far, before the filter
    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.rows_read
    }

    /// The partitions read so far
    #[must_use]
    pub fn partitions_read(&self) -> u32 {
        self.partitions_read
    }

    /// The bytes of work its page's steps were told of
    #[must_use]
    pub fn stepped(&self) -> u64 {
        self.stepped
    }

    /// Whether the page counts its rows alone, reading none
    #[must_use]
    pub fn count_only(&self) -> bool {
        self.count_only
    }

    /// Fold the partitions a count's walk counted by their live rows alone, as a count of every row folds each
    /// partition the walk hands out: each one read, and its live rows read and counted
    /// ([O231](../../../../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow))
    ///
    /// # Arguments
    ///
    /// * `counted` - The partitions the walk counted, and their live rows
    ///
    /// # Errors
    ///
    /// Fails for a page that does not count its rows alone, whose walk never counts a partition by its rows:
    /// its filter or its terms would need the rows themselves.
    pub fn fold_counted(&mut self, counted: CountedPartitions) -> Result<(), ServerError> {
        // nothing counted folds nothing, whatever the page asks
        if counted.partitions == 0 {
            return Ok(());
        }
        // only a page that counts alone is ever walked by its rows' count
        if !self.count_only {
            return Err(ServerError::GlommioGeneric(format!(
                "an aggregate that holds its rows to a filter or a term was handed {} partitions counted by their rows",
                counted.partitions
            )));
        }
        // each one read, and its live rows read and counted, as fold counts a partition handed out
        self.partitions_read = self.partitions_read.saturating_add(counted.partitions);
        self.rows_read = self.rows_read.saturating_add(counted.rows);
        self.partial.rows = self.partial.rows.saturating_add(counted.rows);
        Ok(())
    }
}

/// Fold some of a page's partitions into its aggregate: every live row held to the scan's filter, and each
/// one kept counted and folded into every term
///
/// # Arguments
///
/// * `spec` - What the scan asks of each row: its filter, and a projection it may not name
/// * `partitions` - The partitions, as the walk handed them out, in key order
/// * `body` - The page's aggregate so far
/// * `steps` - The page's steps
///
/// # Errors
///
/// Fails if a partition does not validate, a term names a field its table does not aggregate, or an
/// integer sum passes 128 bits, which no page's rows can.
pub async fn fold<R>(
    spec: &HeldSpec<R>,
    partitions: &[WalkedPartition],
    body: &mut AggregateBody,
    steps: &mut Steps,
) -> Result<(), ServerError>
where
    R: ShoalTableSupport + PartitionedRow,
{
    // a count of every row is the walk's own count of each partition's live rows, and reads none
    if body.count_only {
        for partition in partitions {
            body.partitions_read = body.partitions_read.saturating_add(1);
            body.rows_read = body.rows_read.saturating_add(u64::from(partition.rows));
            body.partial.rows = body.partial.rows.saturating_add(u64::from(partition.rows));
        }
        return Ok(());
    }
    // a page by group folds each row into its group in place of the page's one partial (F191)
    let grouped = body.groups.is_some();
    // a partition that does not validate is named by its key, and so is a fold that fails
    let named = |key: u64, error: rkyv::rancor::Error| {
        ServerError::GlommioGeneric(format!("walked partition {key:016x} does not validate as rows: {error}"))
    };
    let failed = |key: u64, error: AggregateError| {
        ServerError::GlommioGeneric(format!("an aggregate's row of partition {key:016x} did not fold: {error}"))
    };
    // whether each row is held to a filter or a null test, asked once (F196)
    let filters = spec.filters_rows();
    let folds = grouped || !body.partial.terms.is_empty();
    for partition in partitions {
        let key = partition.key;
        // an aggregate's page never has its rows held to its filter on the loop, whose answers are a page
        // in rows's alone ([O188](../../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
        if partition.kind != super::WalkedKind::Partition {
            return Err(ServerError::GlommioGeneric(format!(
                "an aggregate's partition {key:016x} was held to its filter on the loop"
            )));
        }
        body.partitions_read = body.partitions_read.saturating_add(1);
        for piece in partition.pieces() {
            // the piece as its table's archived partition where it lies: validated only if no look the
            // walk took at it kept that it was
            // ([O173](../../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
            let archived = piece.archived::<R::Partition>().map_err(|error| named(key, error))?;
            // about what one of its rows holds, which a step is counted by
            let live = archived.live_values().count().max(1) as u64;
            let each = (piece.len() as u64 / live).max(1);
            for row in archived.live_values() {
                body.rows_read += 1;
                // every row read is a step's work, kept or not (Resolved #382)
                body.stepped += each;
                // truncation cannot happen: a row's share of its piece is no more than the piece
                #[allow(clippy::cast_possible_truncation)]
                steps.take(each as usize).await;
                // a row the filter drops is read and never counted
                if filters {
                    let kept = spec.keeps_archived(row);
                    if !kept {
                        // what holding a row to a filter cost is not in its bytes
                        steps.offer().await;
                        continue;
                    }
                }
                // counted, and each term's field folded in where it lies
                body.partial
                    .add_row(|position| {
                        R::aggregate_value(position, row).ok_or(AggregateError::Mismatch(
                            "a term names a field its table does not aggregate",
                        ))
                    })
                    .map_err(|error| failed(key, error))?;
                if let Some(groups) = body.groups.as_mut() {
                    groups
                        .add_row(&TableRow::<R>(row))
                        .map_err(|error| failed(key, error))?;
                }
                // what a filter and a fold cost is not in a row's bytes either, so the core is offered up
                if filters || folds {
                    steps.offer().await;
                }
            }
        }
    }
    Ok(())
}

/// A table's archived row, as a page's groups read it by position
struct TableRow<'a, R: ShoalTableSupport>(&'a R::Archived);

impl<R: ShoalTableSupport> GroupRow for TableRow<'_, R> {
    /// The row's value for a field as a key
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position
    ///
    /// # Errors
    ///
    /// A position of no field, or of one whose values are no keys.
    fn key(&self, position: u16) -> Result<GroupKeyRef<'_>, AggregateError> {
        R::group_key(position, self.0).ok_or(AggregateError::Mismatch("a page groups by a field that is no key"))
    }

    /// Whether the row has a value for a field
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position
    ///
    /// # Errors
    ///
    /// A position of no field.
    fn is_filled(&self, position: u16) -> Result<bool, AggregateError> {
        R::has_value(position, self.0).ok_or(AggregateError::Mismatch("a page counts a field its table does not have"))
    }

    /// The row's number for a field that aggregates
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position
    ///
    /// # Errors
    ///
    /// A position that does not aggregate.
    fn number(&self, position: u16) -> Result<Option<Number>, AggregateError> {
        R::aggregate_value(position, self.0).ok_or(AggregateError::Mismatch(
            "a term names a field its table does not aggregate",
        ))
    }
}

/// About the bytes of a page's groups encoded into one chunk, a step's worth
const GROUPS_CHUNK: u64 = 64 << 10;

/// Write a page's groups into its answer's body, a chunk a step
/// ([F191](../../../../../docs/src/features/grouped-aggregates.md))
///
/// The groups are let go as they are written, and an encoded group is no larger than what it was counted as
/// holding, so what the page drew for its groups holds its body too. Returns the body, holding no draw.
///
/// # Arguments
///
/// * `body` - The page's aggregate, whose groups are taken
/// * `level` - The page's latency level, which its body's draws wait their turn at (F178)
/// * `steps` - The page's steps
///
/// # Errors
///
/// Fails if some groups cannot be archived, or come to more than a chunk can hold.
pub async fn encode_body(
    body: &mut AggregateBody,
    level: LatencyLevel,
    steps: &mut Steps,
) -> Result<RowsBody, ServerError> {
    let mut encoded = RowsBody::at(level);
    let Some(groups) = body.groups.take() else {
        return Ok(encoded);
    };
    // about what one group holds, so a chunk is cut by how many of them make a step
    let each = (groups.bytes() / (groups.len() as u64).max(1)).max(1);
    let most = usize::try_from(GROUPS_CHUNK / each).unwrap_or(usize::MAX).max(1);
    let mut entries = groups.into_entries();
    loop {
        let chunk: Vec<GroupEntry> = entries.by_ref().take(most).collect();
        if chunk.is_empty() {
            return Ok(encoded);
        }
        // one chunk of whole groups behind its head
        let (head, root) = encode_groups(&chunk).map_err(|why| ServerError::GlommioGeneric(why.into()))?;
        let made = root.len();
        encoded.push_groups(&head, root);
        // the chunk's work is a step's, and the core offered up after it
        body.stepped += made as u64;
        steps.take(made).await;
        steps.offer().await;
    }
}

#[cfg(test)]
mod tests {
    use super::{AggregateBody, CountedPartitions};
    use crate::shared::aggregates::{AggregateOp, AggregateTerm};

    /// A count of every row folds the partitions its walk counted by their rows alone as it folds those the
    /// walk hands out, each read and its rows read and counted; an aggregate that holds its rows to a filter or
    /// a term is never handed such partitions, and refuses them
    /// ([O231](../../../../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow))
    #[test]
    fn a_count_folds_its_walks_counted_partitions() {
        // a count of every row, folded from two walks' counts
        let mut count = AggregateBody::new(&[], true);
        count.fold_counted(CountedPartitions { partitions: 3, rows: 7 }).expect("a count folds its walk's count");
        count.fold_counted(CountedPartitions { partitions: 2, rows: 5 }).expect("a count folds its walk's count");
        assert_eq!((count.rows(), count.rows_read(), count.partitions_read()), (12, 12, 5));
        // a sum's body takes none, but a walk that counted nothing folds nothing whatever the page asks
        let term = AggregateTerm { op: AggregateOp::Sum, field: 0 };
        let mut sum = AggregateBody::new(&[term], true);
        sum.fold_counted(CountedPartitions::default()).expect("nothing counted folds nothing");
        assert!(sum.fold_counted(CountedPartitions { partitions: 1, rows: 1 }).is_err());
        assert_eq!((sum.rows(), sum.partitions_read()), (0, 0));
    }
}
