//! The queries a cell of a grid implies: the rows that have its value or how many there are, how many have each value of its
//! field, its partition or how many rows are in it, or the rows after its own
//!
//! Nothing here draws or sends anything. An action on a cell is a statement written out of what its row shows, for the
//! query box to hold and run. A value is read back out of its debug text by [`read_typed`], and one that cannot be is
//! refused, as an edit's is, since a key read wrong is another row's.
//!
//! **A statement is bound to the schema before it is handed out**, so none is ever run that SHQL would refuse.

use shoal::shared::queries::parser::{self, ColumnInfo, ColumnRole, Literal};
use shoal::traits::QuerySupport;

use super::edits::read_typed;
use super::grid::{Grid, Shape, Written};
use crate::components::sidebar::Opened;
use crate::keymap::Action;

/// A query that a cell implies
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Drill {
    /// Every row with this value of a filter field, or with none of an optional one, whatever its role
    /// ([F180](../../../../docs/src/features/null-tests.md))
    Filter,
    /// How many rows have this value of a filter field, have none of an optional one, or are in the partition with this row's key, which the nodes
    /// count ([F179](../../../../docs/src/features/partition-totals.md))
    Count,
    /// How many rows of the table have each value of this field, or each values together of those selected, which the
    /// nodes count
    Group,
    /// The partition with this row's key, every field of it
    Partition,
    /// The rows of this row's partition past its sort key
    NextRows,
    /// This row and those after it in the order its table declares
    Order,
}

/// Whether a column orders its table's partitions, whichever way
///
/// # Arguments
///
/// * `info` - The column
fn orders(info: &ColumnInfo) -> bool {
    info.roles.iter().any(|role| matches!(role, ColumnRole::Order { .. }))
}

/// The names of the columns with a role, as a refusal lists them
///
/// # Arguments
///
/// * `columns` - The table's columns
/// * `role` - The role
fn names(columns: &[ColumnInfo], role: ColumnRole) -> Vec<&'static str> {
    columns.iter().filter(|info| info.has_role(role)).map(|info| info.name).collect()
}

/// The fields a grid's cell is grouped by: those of every column a selection was made over, or the cell's own
/// ([F178](../../../../docs/src/features/group-by-several-fields.md))
///
/// A selection of whole rows picks rows and no column, so it groups by the cursor's as a cell alone does.
///
/// # Arguments
///
/// * `grid` - The grid
/// * `table` - The table its rows are of
/// * `columns` - Every column of that table
///
/// # Errors
///
/// A column selected that is no field of the table's.
fn grouped_by<'a>(grid: &'a Grid, table: &str, columns: &[ColumnInfo]) -> Result<Vec<&'a str>, String> {
    let (_, at) = grid.cursor();
    let picked = match grid.selection() {
        Some(selection) if matches!(selection.shape, Shape::Block | Shape::Columns) => selection.columns,
        _ => at..=at,
    };
    let fields = picked.filter_map(|at| grid.columns.get(at)).map(|column| {
        // a figure beside a table's fields may be called what one of them is
        match columns.iter().any(|info| info.name == column.name) && column.written == Written::Debug {
            true => Ok(column.name.as_str()),
            false => Err(format!("'{}' is no field of {table}", column.name)),
        }
    });
    fields.collect()
}

/// Whether a cell of an optional field holds no value
///
/// Only an option's own `None` is written so: whatever one holds is written inside a `Some`, and text in quotes.
///
/// # Arguments
///
/// * `grid` - The grid
/// * `number` - The row's number
/// * `info` - The cell's column
fn is_empty(grid: &Grid, number: u64, info: &ColumnInfo) -> bool {
    info.optional && grid.shown(number, info.name) == Some("None")
}

impl Drill {
    /// The query an action asks a cell for, if it asks for one
    ///
    /// # Arguments
    ///
    /// * `action` - The action
    #[must_use]
    pub fn of(action: Action) -> Option<Self> {
        match action {
            Action::FilterByValue => Some(Drill::Filter),
            Action::CountByValue => Some(Drill::Count),
            Action::GroupByColumn => Some(Drill::Group),
            Action::ReadPartition => Some(Drill::Partition),
            Action::ReadNextRows => Some(Drill::NextRows),
            Action::ReadInOrder => Some(Drill::Order),
            _ => None,
        }
    }

    /// Whether a column's roles, and its table's, let one of its cells be asked this
    ///
    /// # Arguments
    ///
    /// * `info` - The cell's column
    /// * `columns` - Every column of its table
    /// * `empty` - Whether the cell holds no value, which a scan tests a field of any role for
    ///
    /// # Errors
    ///
    /// Why they do not, by the column's name or by those SHQL cannot name together.
    fn fits(self, info: &ColumnInfo, columns: &[ColumnInfo], empty: bool) -> Result<(), String> {
        // the role this needs of the cell, and what it is called
        let (has, needs) = match self {
            Drill::Filter => (empty || info.has_role(ColumnRole::Filter), "only a filter field's value can be scanned for"),
            Drill::Count => (
                empty || info.has_role(ColumnRole::Filter) || info.has_role(ColumnRole::Partition),
                "only a filter or a partition field's value can be counted by",
            ),
            // a field is grouped by for its type and not its role, which binding the statement judges
            Drill::Group => (true, ""),
            Drill::Partition => (info.has_role(ColumnRole::Partition), "only a partition field's value names a partition"),
            Drill::NextRows => (info.has_role(ColumnRole::Sort), "only a sort field's value has rows after it"),
            Drill::Order => (
                info.has_role(ColumnRole::Place) || orders(info),
                "only a field of a declared order can be read on from",
            ),
        };
        if !has {
            let roles: Vec<String> = info.roles.iter().map(ToString::to_string).collect();
            let roles = if roles.is_empty() { "no role".to_owned() } else { format!("role {}", roles.join(" and ")) };
            return Err(format!("'{}' has {roles}: {needs}", info.name));
        }
        // a SELECT bounds one sort field
        let sorted = names(columns, ColumnRole::Sort);
        if self == Drill::NextRows && sorted.len() > 1 {
            return Err(format!("a SELECT cannot read past a sort key of several fields: {}", sorted.join(", ")));
        }
        Ok(())
    }

    /// The column a grid's cursor is on and every column of its table, if this can be asked of the cell
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid
    ///
    /// # Errors
    ///
    /// Why it cannot: there is no cell, it is of no table, or its field has another role.
    fn cell<S: QuerySupport>(self, grid: &Grid) -> Result<(&str, Vec<ColumnInfo>), String> {
        let (number, at) = grid.cursor();
        let Some(column) = grid.columns.get(at).filter(|_| !grid.rows.is_empty()) else {
            return Err("there is no cell to read on from".to_owned());
        };
        // a total and a bucket's listing are no rows of a table
        let described = grid.table.as_deref().and_then(|table| Some((table, S::table_columns(table)?)));
        let Some((table, columns)) = described else {
            return Err("these are no table's rows, so none of their values can be read on from".to_owned());
        };
        // a figure beside a table's fields may be called what one of them is
        let field = columns.iter().find(|info| info.name == column.name && column.written == Written::Debug);
        let Some(info) = field else {
            return Err(format!("'{}' is no field of {table}", column.name));
        };
        self.fits(info, &columns, is_empty(grid, number, info))?;
        Ok((table, columns))
    }

    /// Whether this can be asked of the cell under a grid's cursor, by what its field was declared to do
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid
    #[must_use]
    pub fn offered<S: QuerySupport>(self, grid: &Grid) -> bool {
        match self {
            // its statement names no value, so what refuses it is the field's type alone
            Drill::Group => self.statement::<S>(grid).is_ok(),
            _ => self.cell::<S>(grid).is_ok(),
        }
    }

    /// The statement that asks this of the cell under a grid's cursor
    ///
    /// Its values are those the row was shown with, whatever is staged over them.
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid
    ///
    /// # Errors
    ///
    /// Why there is none: what the cell's field is, what its row lacks, or a value SHQL cannot write.
    pub fn statement<S: QuerySupport>(self, grid: &Grid) -> Result<Opened, String> {
        let (table, columns) = self.cell::<S>(grid)?;
        let (number, at) = grid.cursor();
        // a field of the cursor's row beside its value, as a statement compares the two
        let compared = |name: &str, by: &str| -> Result<String, String> {
            Ok(format!("{name} {by} {}", shown_literal::<S>(grid, number, table, name)?))
        };
        let each = |wanted: &dyn Fn(&ColumnInfo) -> bool, between: &str| -> Result<String, String> {
            let fields: Result<Vec<_>, _> =
                columns.iter().filter(|info| wanted(info)).map(|info| compared(info.name, "=")).collect();
            Ok(fields?.join(between))
        };
        // a partition is named by every field of its key, whichever of them the cursor is on
        let partition = || each(&|info| info.has_role(ColumnRole::Partition), " AND ");
        let cell = grid.columns[at].name.as_str();
        let keyed = columns.iter().any(|info| info.name == cell && info.has_role(ColumnRole::Partition));
        // a field with no value is tested for one, since only a filter field's is compared
        let empty = columns.iter().any(|info| info.name == cell && is_empty(grid, number, info));
        let held = || if empty { Ok(format!("{cell} IS NULL")) } else { compared(cell, "=") };
        let query = match self {
            Drill::Filter => format!("SCAN {table} WHERE {}", held()?),
            // a partition's rows are where its key says, so no more than it is read
            Drill::Count if keyed => format!("SELECT COUNT(*) FROM {table} WHERE {}", partition()?),
            Drill::Count => format!("SCAN COUNT(*) FROM {table} WHERE {}", held()?),
            Drill::Group => format!("SCAN COUNT(*) FROM {table} GROUP BY {}", grouped_by(grid, table, &columns)?.join(", ")),
            Drill::Partition => partition_of::<S>(grid, number)?,
            Drill::NextRows => {
                // the row's partition, then the end of what was read of it
                let limit = grid.limit.map_or_else(String::new, |limit| format!(" LIMIT {limit}"));
                format!("SELECT * FROM {table} WHERE {} AND {}{limit}", partition()?, compared(cell, ">")?)
            }
            Drill::Order => {
                let under = each(&|info| info.has_role(ColumnRole::Place), ", ")?;
                format!("SCAN {table} UNDER {under} FROM {}", each(&orders, ", ")?)
            }
        };
        // whatever else SHQL cannot take of it is said here, over the rows, rather than in a tab opened for nothing
        let bound = match self {
            Drill::Count if keyed => S::parse_total(&query).map(drop),
            Drill::Filter | Drill::Count | Drill::Group => S::parse_scan(&query).map(drop),
            Drill::Partition | Drill::NextRows => S::parse(&query).map(drop),
            Drill::Order => S::parse_ordered(&query).map(drop),
        };
        bound.map_err(|error| format!("SHQL refuses {query}: {}", error.message))?;
        Ok(Opened { label: table.to_owned(), cursor: query.len(), query, runs: true })
    }
}

/// The `SELECT` of the partition a shown row is in, whichever cell the cursor is on
///
/// # Arguments
///
/// * `grid` - The grid
/// * `number` - The row's number
///
/// # Errors
///
/// Why it cannot be named: the row is no table's, or the answer lacks a field of its key.
pub(super) fn partition_of<S: QuerySupport>(grid: &Grid, number: u64) -> Result<String, String> {
    let described = grid.table.as_deref().and_then(|table| Some((table, S::table_columns(table)?)));
    let Some((table, columns)) = described else {
        return Err("these are no table's rows, so no key of theirs is held anywhere".to_owned());
    };
    let key = columns.iter().filter(|info| info.has_role(ColumnRole::Partition));
    let fields: Result<Vec<_>, _> =
        key.map(|info| Ok::<_, String>(format!("{} = {}", info.name, shown_literal::<S>(grid, number, table, info.name)?))).collect();
    Ok(format!("SELECT * FROM {table} WHERE {}", fields?.join(" AND ")))
}

/// A field of a shown row as the literal that a `WHERE` names its value by
///
/// # Arguments
///
/// * `grid` - The grid
/// * `number` - The row's number
/// * `table` - The name of its table
/// * `name` - The field's name
///
/// # Errors
///
/// A field the answer does not have, or a value that cannot be read back or written.
fn shown_literal<S: QuerySupport>(grid: &Grid, number: u64, table: &str, name: &str) -> Result<String, String> {
    let Some(shown) = grid.shown(number, name) else {
        return Err(format!("this answer does not show '{name}', which the query has to name"));
    };
    // what is read has to be a value of the field's type, or it is not what the row holds
    match read_typed(shown, S::table_field_validator(table, name)) {
        None => Err(format!("'{name}' holds a value that cannot be written as SHQL")),
        // a write has a literal of these, and a WHERE does not
        Some(Literal::List(_) | Literal::Map(_)) => {
            Err(format!("'{name}' holds a list or a map, which a WHERE cannot name"))
        }
        // which would run, and find not even this row
        Some(value) if value.holds_nan() => Err(format!("'{name}' holds a NaN, which equals nothing, so no WHERE finds it")),
        Some(value) => Ok(parser::literal(&value)),
    }
}
