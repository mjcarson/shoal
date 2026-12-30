//! The grid a tab draws its rows in: cells under a cursor, a window of them formatted a frame
//!
//! Rows are kept as the values they came as, beside their columns, and only the rows and columns on
//! screen are formatted when a frame is drawn. So a frame costs what it shows however many rows are
//! held, and every value can be reached by its row, its column and its row's key.
//!
//! # Invariants
//!
//! **A row's place is not its number.** A number is the row's from the answer's first, for good, and is what an edit, a delete and
//! an outcome still to come name it by. A place is where it is drawn, which a sort changes: the cursor, a selection and the window
//! are places, and [`Grid::number_at`] is the row at one. The two are the same until the rows are sorted, or drawn in another
//! result's order.
//!
//! **Nor is a place a line.** While two results are scrolled together a line may hold a row of the other alone, so the window is of
//! lines: `top` is one, and [`Grid::line_of`] and [`Grid::place_on`] go between the two, which are the same with no [`Side`].

use ratatui::{
    Frame,
    layout::{Margin, Position, Rect},
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use shoal::serde_json::Value;
use shoal::shared::queries::{AggregateColumn, ShqlList, ShqlScan, ShqlShow};
use shoal::shared::queries::parser::{self, ColumnInfo, ColumnRole, FieldInfo, FieldRole};
use shoal::traits::QuerySupport;
use std::collections::VecDeque;
use std::ops::RangeInclusive;
use std::time::Instant;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::compare::{self, Matched, Side, Standing};
use super::deletes::{DeleteState, Deletes};
use super::detail::{Detail, Expanded, RowsAs};
use super::edits::{CellEditor, Edit, EditState, Edits};
use super::histogram::{Chart, Histogram, Unheld};
use super::laid::beside;
use super::progress::{BETWEEN, Cost, Progress, count, grouped};
use super::route::RoutePane;
use super::sort::Sorted;
use super::summary::{Holds, Loaded, Summary};
use super::value::ValueEditor;
use super::watching::Changes;
use crate::components::sidebar::described;
use crate::exports::Field;
use crate::keymap::Action;
use crate::theme::{Role, Theme};

/// The most rows a scan's grid keeps, its earliest let go as later pages come
/// ([O177](../../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)),
/// as decided with the user (2026-12-03)
pub const SCAN_VIEW_ROWS: usize = 10_000;

/// The widest a column is drawn, a wider value cut with an ellipsis, as decided with the user (2026-12-22)
pub const COLUMN_CAP: usize = 40;

/// The narrowest a column is drawn while a cell of it is edited, so there is room to type in
const EDITOR_WIDTH: usize = 16;

/// What is drawn between two columns
const DIVIDER: &str = " │ ";

/// The columns of the screen a [`DIVIDER`] takes
const DIVIDER_WIDTH: usize = 3;

/// The narrowest a column can be dragged to
const NARROWEST_COLUMN: usize = 3;

/// The columns of the screen that a sorted column's mark takes after its name
const MARK_WIDTH: usize = 2;

/// How a column's values are written in the text they arrive as
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Written {
    /// As rust's debug text, which is how a table's row hands out every field
    Debug,
    /// As bare text, which is never read as a number or a null
    Text,
    /// As a bare number, or `NULL` where an aggregate had nothing to fold
    Number,
}

/// What a value turned out to be, which decides how it is drawn
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CellKind {
    /// No value at all, drawn as a marker rather than an empty cell
    Null,
    /// A number, drawn against the right of its column
    Number,
    /// Anything else, drawn against the left of its column
    Text,
}

/// A column of a grid
#[derive(Debug, Clone)]
pub struct Column {
    /// The column's name, as its answer headed it
    pub name: String,
    /// How its values are written
    pub written: Written,
    /// How wide it is drawn: the widest of its name and every value so far, up to [`COLUMN_CAP`]
    pub width: usize,
    /// Its type and its roles, empty for one that is no table's field
    pub described: String,
    /// What its values are, by its type where a schema names it
    pub holds: Holds,
    /// Whether its width is one the user dragged it to, which no value widens
    dragged: bool,
}

impl Column {
    /// A column that has no values yet
    ///
    /// # Arguments
    ///
    /// * `name` - The column's name
    /// * `written` - How its values are written
    fn new<T: Into<String>>(name: T, written: Written) -> Self {
        // a column starts as wide as its name, up to the cap
        let name = name.into();
        let width = width_of(&name, false).max(1);
        Column { name, written, width, described: String::new(), holds: Holds::Unknown, dragged: false }
    }

    /// Make this column at least so wide, unless the user gave it a width
    ///
    /// # Arguments
    ///
    /// * `width` - The width
    fn widen(&mut self, width: usize) {
        if !self.dragged {
            self.width = self.width.max(width);
        }
    }
}

/// The shape of a selection
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    /// The cell under the cursor alone
    Cell,
    /// Every cell between two corners
    Block,
    /// Whole rows
    Rows,
    /// Whole columns, over every row held
    Columns,
}

/// Which cells of a grid are selected
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selection {
    /// The selection's shape
    pub shape: Shape,
    /// The rows it covers, by their places as drawn, from one: their numbers, unless the rows are sorted
    pub rows: RangeInclusive<u64>,
    /// The columns it covers, by their place in the grid
    pub columns: RangeInclusive<usize>,
}

/// A row's part of a selection
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedRow<'a> {
    /// The row's number as drawn, from one
    pub number: u64,
    /// The fields of the row's key and their values, if the answer holds all of it
    pub key: Option<Vec<(&'a str, &'a str)>>,
    /// Each selected column's name and the row's value in it, as it arrived
    pub values: Vec<(&'a str, &'a str)>,
}

/// Why a scan ended by itself
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum End {
    /// It read everything it was asked to
    Done,
    /// It handed out as many rows as its `LIMIT`
    Limit,
    /// It was refused, as what this says
    Refused(String),
}

/// Where the rows of a grid come from, and whether more will
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Paging {
    /// The rows are the whole of an answer
    Whole,
    /// A scan is running, and has another page to hand out
    Running,
    /// The rows are a copy of those of a scan that was running, which reads no more
    Held,
    /// A scan ended, and why
    Ended(End),
    /// A scan was cancelled before its end
    Cancelled,
}

/// Something said under a grid's rows, until the next thing is done to them
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Note {
    /// What is said
    pub text: String,
    /// Whether it says that something was refused or went wrong
    pub problem: bool,
}

/// A place in a grid
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Spot {
    /// The row's place, from one
    row: u64,
    /// The column's place
    column: usize,
}

/// What of a grid is at a place on the screen
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hit {
    /// A cell
    Cell {
        /// The place of its row
        row: u64,
        /// The place of its column
        column: usize,
    },
    /// The name of a column, over its cells
    Header(usize),
    /// The right edge of a column, beside its name
    Edge(usize),
}

/// A column being dragged to another width
#[derive(Debug, Clone, Copy)]
struct Drag {
    /// The column's place
    column: usize,
    /// The column of the screen it was taken hold of at
    from: u16,
    /// The width it had then
    width: usize,
}

/// The rows the cursor and the selection are on, which they are put back on once the rows are in another order
struct Kept {
    /// The number of the cursor's row
    cursor: u64,
    /// The number of the row the selection was started from
    anchor: u64,
    /// How many lines down the screen the cursor is
    line: u64,
    /// The numbers of the rows selected, if a block or whole rows are
    selected: Option<Vec<u64>>,
}

/// Where a grid scrolled along with another is to be, both counted from the first line
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Level {
    /// The line at the top of the other's window, none where the other shows its rows a field a line
    top: Option<u64>,
    /// The line its cursor is on
    line: u64,
}

/// What a summary or a histogram was folded from, which it is kept for as long as nothing in this changes
#[derive(Debug, Clone, PartialEq, Eq)]
struct Folded {
    /// The rows selected, by their places
    rows: RangeInclusive<u64>,
    /// The column's place
    column: usize,
    /// How many times the text of a row, or the order of them, had changed
    revision: u64,
    /// How many of the rows held were deleted
    gone: u64,
}

/// An answer's rows as cells under a cursor
///
/// Rows are named by their number from the answer's first, let go or not, so a cursor, a selection
/// and the row at the top of the screen all stay on their rows as a scan's earliest are let go.
#[derive(Debug, Clone)]
pub struct Grid {
    /// The columns, in the order their answer named them
    pub columns: Vec<Column>,
    /// The rows held, each a value a column as it arrived
    pub rows: VecDeque<Vec<String>>,
    /// The rows let go from before the first one held
    pub dropped: u64,
    /// The most rows held, none for every one
    cap: Option<usize>,
    /// The columns that are the row's key, if the answer holds all of it
    key: Option<Vec<usize>>,
    /// Whether its rows are an aggregate's total, which the line under it says how far to trust
    total: bool,
    /// How many groups the total has, those not drawn yet among them, for one by group (F191)
    groups: Option<u64>,
    /// How many columns, from the first, are the values a group is named by: one a field of its `GROUP BY` (F194)
    keys: usize,
    /// The cell the cursor is on
    cursor: Spot,
    /// The cell a selection was started from
    anchor: Spot,
    /// The shape of the selection between the two
    shape: Shape,
    /// Whether moving grows the selection rather than dropping it
    selecting: bool,
    /// The first line drawn, which is a place while no line is the other result's alone
    top: u64,
    /// The first column drawn
    left: usize,
    /// How many rows the last frame had room for, or showed where each took a line a field
    height: usize,
    /// The order the user sorted the rows in, if they did
    sorted: Option<Sorted>,
    /// How its rows are matched to those of another result, while the two are scrolled together
    side: Option<Side>,
    /// What is said of that under the rows
    beside: Option<String>,
    /// What changed in the rows over the last runs of their query, once it is watched
    pub(super) changes: Option<Changes>,
    /// Where the other result's window is, while this one goes along with it
    level: Option<Level>,
    /// The line a scroll left the window about, while none of the lines on screen has a row for the cursor to be on
    adrift: Option<u64>,
    /// Where the cells, or the rows a field a line, were drawn last
    cells: Rect,
    /// The column being dragged to another width, if one is
    drag: Option<Drag>,
    /// How many times the text of a row held, or their order, has changed, which what is laid out of one is held to
    pub(super) revision: u64,
    /// How the rows are shown
    pub rows_as: RowsAs,
    /// The pane beside the cells, while there is one
    detail: Detail,
    /// The rows a field a line, while they are shown so
    expanded: Expanded,
    /// How many times a row has been formatted, over every frame
    pub formatted: u64,
    /// The summary of the selection, and what it was folded from
    summary: Option<(Folded, Summary)>,
    /// How many times a selection has been folded into a summary, over every frame
    pub folded: u64,
    /// The pane that draws the cursor's column as a histogram, while there is one
    chart: Chart,
    /// The pane that says where the cursor's row is held and the pages came from, while there is one
    pub(super) route: RoutePane,
    /// The histogram drawn last, and what it was folded from
    histogram: Option<(Folded, Histogram)>,
    /// How many times a column has been folded into a histogram, over every frame
    pub charted: u64,
    /// The column that counts each group's rows, for a total by group that has one
    counts: Option<usize>,
    /// The table the rows are of, if they are a table's
    pub table: Option<String>,
    /// The statement the rows answer, if one that can be run again does
    pub statement: Option<String>,
    /// When the rows came, or the total they are was final, which how old they are is told by
    pub answered: Instant,
    /// What the rows cost, for an answer that came whole
    pub cost: Option<Cost>,
    /// The `LIMIT` of the statement the rows answer, if it had one
    pub limit: Option<u64>,
    /// The edits staged on the rows, drawn over them
    pub edits: Edits,
    /// What became of the deletes sent for the rows
    pub deletes: Deletes,
    /// The cell being edited, if one is
    pub editor: Option<CellEditor>,
    /// What is said under the rows in place of how many there are, if anything is
    pub note: Option<Note>,
    /// What the rows do not say of themselves, such as a member that did not answer, said for as long as they are shown
    pub caution: Option<String>,
}

impl Grid {
    /// A grid of these columns and no rows
    ///
    /// # Arguments
    ///
    /// * `columns` - The columns
    /// * `key` - The columns that are a row's key, if they are all here
    fn new(columns: Vec<Column>, key: Option<Vec<usize>>) -> Self {
        // everything starts at the first cell
        let start = Spot { row: 1, column: 0 };
        Grid {
            columns,
            rows: VecDeque::new(),
            dropped: 0,
            cap: None,
            key,
            total: false,
            groups: None,
            keys: 0,
            cursor: start,
            anchor: start,
            shape: Shape::Cell,
            selecting: false,
            top: 1,
            left: 0,
            height: 0,
            sorted: None,
            side: None,
            beside: None,
            changes: None,
            level: None,
            adrift: None,
            cells: Rect::default(),
            drag: None,
            revision: 0,
            rows_as: RowsAs::default(),
            detail: Detail::default(),
            expanded: Expanded::default(),
            formatted: 0,
            summary: None,
            folded: 0,
            chart: Chart::default(),
            route: RoutePane::default(),
            histogram: None,
            charted: 0,
            counts: None,
            table: None,
            statement: None,
            answered: Instant::now(),
            cost: None,
            limit: None,
            edits: Edits::default(),
            deletes: Deletes::default(),
            editor: None,
            note: None,
            caution: None,
        }
    }

    /// A copy of the rows as they are now, with nothing on them that is still to be sent or answered
    pub(super) fn held_copy(&self) -> Self {
        let mut held = self.clone();
        // it is beside no other result until it is put there
        held.part();
        held.edits = Edits::default();
        // nobody waits here for a delete's answer, so only those that landed are known
        held.deletes = self.deletes.landed();
        (held.editor, held.note, held.drag) = (None, None, None);
        held
    }

    /// Name the table the rows are of, which is what an edit of one updates
    ///
    /// # Arguments
    ///
    /// * `table` - The table's name
    #[must_use]
    pub fn named<T: Into<String>>(mut self, table: T) -> Self {
        self.table = Some(table.into());
        self
    }

    /// Say of each column what its table's schema does, which is what a row shown whole says of its fields
    ///
    /// # Arguments
    ///
    /// * `columns` - The table's columns, if the schema has the table
    #[must_use]
    pub fn described(mut self, columns: Option<Vec<ColumnInfo>>) -> Self {
        for info in columns.unwrap_or_default() {
            // a projection has fewer columns than its table, so each is found by its name
            if let Some(column) = self.columns.iter_mut().find(|column| column.name == info.name) {
                column.described = described(&info);
                column.holds = Holds::of(&info);
            }
        }
        self
    }

    /// A grid of a table's rows, or of a projection's or an ordered scan's entries of one
    ///
    /// # Arguments
    ///
    /// * `headers` - The name of each column
    /// * `fields` - The table's fields and the role of each, if the schema knows the table
    #[must_use]
    pub fn of_table<T: AsRef<str>>(headers: &[T], fields: Option<Vec<FieldInfo>>) -> Self {
        // the key is every partition and sort field, and is only known where all of them were answered
        let key = fields.and_then(|fields| {
            fields
                .iter()
                .filter(|field| matches!(field.role, Some(FieldRole::Partition | FieldRole::Sort)))
                .map(|field| headers.iter().position(|header| header.as_ref() == field.name))
                .collect::<Option<Vec<usize>>>()
        });
        // a table's rows hand out each field as debug text
        let columns = headers.iter().map(|header| Column::new(header.as_ref(), Written::Debug)).collect();
        Self::new(columns, key.filter(|key| !key.is_empty()))
    }

    /// A grid of an aggregate's total, which has no key
    ///
    /// # Arguments
    ///
    /// * `headings` - The heading of each term, as its statement spelled it
    #[must_use]
    pub fn of_aggregate(headings: &[String]) -> Self {
        let columns = headings.iter().map(|heading| Column::new(heading, Written::Number)).collect();
        Grid { total: true, ..Self::new(columns, None) }
    }

    /// A grid of an aggregate's total by group, a group a row under its value of each field it is grouped by
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md),
    /// [F194](../../../../docs/src/features/group-by-several-fields.md))
    ///
    /// # Arguments
    ///
    /// * `headings` - The heading of each column, the fields grouped by first
    /// * `keys` - How many fields it is grouped by
    #[must_use]
    pub fn of_groups(headings: &[String], keys: usize) -> Self {
        let mut grid = Self::of_aggregate(headings);
        // a group's value is written as a row writes the field, so a text that reads `NULL` is not drawn as a null
        for value in grid.columns.iter_mut().take(keys) {
            value.written = Written::Debug;
        }
        (grid.groups, grid.keys) = (Some(0), keys);
        grid
    }

    /// Say which column counts a group's rows and what fields the groups are of, which its histogram goes by
    ///
    /// # Arguments
    ///
    /// * `counts` - The place of the statement's `COUNT(*)`, if it has one
    /// * `infos` - The columns of the table, as far as the schema describes them
    #[must_use]
    pub fn counted(mut self, counts: Option<usize>, infos: &[ColumnInfo]) -> Self {
        self.counts = counts;
        for value in self.columns.iter_mut().take(self.keys) {
            // each column of a group's values is headed by its field
            if let Some(info) = infos.iter().find(|info| info.name == value.name) {
                value.holds = Holds::of(info);
            }
        }
        self
    }

    /// A grid of a bucket's objects, each keyed by its path
    #[must_use]
    pub fn of_listing() -> Self {
        // an object's size and time are numbers, and the rest is text whatever it reads as
        let columns = ShqlList::HEADERS
            .iter()
            .map(|header| match *header {
                "size" | "modified_ms" => Column::new(*header, Written::Number),
                _ => Column::new(*header, Written::Text),
            })
            .collect();
        // an object is named by its path within its bucket
        let key = ShqlList::HEADERS.iter().position(|header| *header == "path").map(|path| vec![path]);
        Self::new(columns, key)
    }

    /// A grid of what a `SCAN` answers: a table's rows, or an aggregate's total
    ///
    /// # Arguments
    ///
    /// * `scan` - The scan, as SHQL bound it
    #[must_use]
    pub fn of_scan<S: QuerySupport>(scan: &ShqlScan) -> Self {
        // an aggregate's columns are its statement's, a scan's of rows its table's fields
        match &scan.aggregate {
            // by group its rows are its groups', their values first
            Some(aggregate) if aggregate.group.as_ref().is_some_and(|ask| !ask.by.is_empty()) => {
                let counts = aggregate.columns.iter().position(|column| *column == AggregateColumn::Count);
                let keys = aggregate.group.as_ref().map_or(0, |ask| ask.by.len());
                // what the groups' values are goes by the types of the fields they are of
                let infos = S::table_columns(scan.table_name).unwrap_or_default();
                Self::of_groups(&aggregate.headings, keys).counted(counts, &infos)
            }
            Some(aggregate) => Self::of_aggregate(&aggregate.headings),
            None => Self::of_rows::<S, _>(scan.table_name, &scan.headers),
        }
    }

    /// A grid of a table's largest or busiest partitions, each under its key and with no row to edit or delete
    /// ([F193](../../../../docs/src/features/hot-partitions.md))
    ///
    /// It is named for its table, so a partition is opened from its row as it is from one of the table's.
    ///
    /// # Arguments
    ///
    /// * `show` - The statement, as SHQL bound it
    #[must_use]
    pub fn of_show<S: QuerySupport>(show: &ShqlShow) -> Self {
        // the key's fields are written as a row writes them, and the figures are bare numbers
        let keys = show.keys.iter().map(|key| Column::new(*key, Written::Debug));
        let figures = show.figures().iter().map(|figure| Column::new(*figure, Written::Number));
        // a field of the table's may be called what a figure is, so its key's alone describe a column
        let described = S::table_columns(show.table_name)
            .map(|columns| columns.into_iter().filter(|column| column.has_role(ColumnRole::Partition)).collect());
        Self::new(keys.chain(figures).collect(), None).named(show.table_name).described(described)
    }

    /// A grid of rows of a table the schema describes, named for it
    ///
    /// # Arguments
    ///
    /// * `table` - The table's name
    /// * `headers` - The name of each column
    #[must_use]
    pub fn of_rows<S: QuerySupport, T: AsRef<str>>(table: &str, headers: &[T]) -> Self {
        Self::of_table(headers, S::table_fields(table)).named(table).described(S::table_columns(table))
    }

    /// The columns, as what writes rows takes them, each with what judges its values where it is a table's field
    #[must_use]
    pub fn fields<S: QuerySupport>(&self) -> Vec<Field> {
        // a figure beside a table's fields is none of them, whatever it is called
        let judge = |it: &Column| S::table_field_validator(self.table.as_deref().filter(|_| it.written == Written::Debug)?, &it.name);
        let columns = self.columns.iter();
        columns.map(|it| Field { name: it.name.clone(), written: it.written, validator: judge(it) }).collect()
    }

    /// Hold at most [`SCAN_VIEW_ROWS`] rows, letting the earliest go
    ///
    /// A total is held whole: its rows are not read on past, and its earliest are its largest groups.
    #[must_use]
    pub fn capped(mut self) -> Self {
        self.cap = (!self.total).then_some(SCAN_VIEW_ROWS);
        self
    }

    /// Add rows under those already held, or into the order the user sorted them in, letting the earliest go past the cap
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows, a value a column
    pub fn push(&mut self, rows: Vec<Vec<String>>) {
        let kept = self.kept();
        let matched = self.side.take().is_some();
        self.append(rows);
        self.sort_again(Some(kept), matched);
    }

    /// Add rows after those already held, letting the earliest go past the cap
    ///
    /// Each value is measured once, here, and only as far as the cap on a column's width.
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows, a value a column
    fn append(&mut self, rows: Vec<Vec<String>>) {
        for row in rows {
            // widen each column this row needs more of, never narrowing one
            for (column, value) in self.columns.iter_mut().zip(&row) {
                let (_, text, quoted) = read_value(value, column.written);
                column.widen(width_of(text, quoted));
            }
            self.rows.push_back(row);
        }
        // let the earliest rows go once there are more than we keep
        if let Some(cap) = self.cap {
            let extra = self.rows.len().saturating_sub(cap);
            self.rows.drain(..extra);
            self.dropped += extra as u64;
        }
        // nothing may be left on a row that was let go
        let first = self.first();
        self.cursor.row = self.cursor.row.max(first);
        self.anchor.row = self.anchor.row.max(first);
        self.top = self.top.max(first);
    }

    /// Put an aggregate's total in place of the one before it, or as the first
    ///
    /// # Arguments
    ///
    /// * `row` - The total, a value a column
    pub fn set_total(&mut self, row: Vec<String>) {
        // what was laid out of the row is of the total before
        self.revision += 1;
        self.side = None;
        self.rows.clear();
        self.append(vec![row]);
        self.sort_again(None, false);
    }

    /// Put a total by group in place of the one before it, or as the first, the cursor left where it is
    ///
    /// # Arguments
    ///
    /// * `rows` - The groups drawn, the largest first, a value a column
    /// * `groups` - How many groups there are, those not drawn among them
    pub fn set_groups(&mut self, rows: Vec<Vec<String>>, groups: u64) {
        // what was laid out of the rows is of the total before
        self.revision += 1;
        self.side = None;
        self.rows.clear();
        self.append(rows);
        // a group's number is only its rank in this total, so there is no row to keep the cursor on
        self.sort_again(None, false);
        self.groups = Some(groups);
    }

    /// Take the next answer of the query these rows answer in their place, marking what changed
    ///
    /// The order, the widths, the panes and the way the rows are shown stay, and the cursor goes to its row wherever that is now, or
    /// stays at its place where the row is gone. Nothing may be staged, selected or being typed, since it would be of the rows before.
    ///
    /// # Arguments
    ///
    /// * `new` - The answer, whose columns are these
    pub(super) fn renew(&mut self, new: Grid) {
        let mut kept = self.kept();
        let mut changes = self.changes.take().unwrap_or_else(|| Changes::of(self));
        // a number no row has leaves the cursor at its place
        kept.cursor = changes.next(self, &new, kept.cursor).unwrap_or(0);
        kept.anchor = kept.cursor;
        self.changes = Some(changes);
        // the two are matched again, where another result is beside these
        self.side = None;
        // what was laid out of a row is of the one before
        self.revision += 1;
        for (column, new) in self.columns.iter_mut().zip(&new.columns) {
            column.widen(new.width);
        }
        (self.rows, self.dropped, self.groups) = (new.rows, new.dropped, new.groups);
        (self.cost, self.limit, self.answered) = (new.cost, new.limit, Instant::now());
        self.caution = new.caution;
        // a delete that landed was of a row by the number it had then
        self.deletes = Deletes::default();
        let place = self.cursor.row.min(self.last()).max(self.first());
        (self.cursor.row, self.anchor.row) = (place, place);
        self.sort_again(Some(kept), true);
    }

    /// No rows under the same columns, as an answer that found none
    pub(super) fn emptied(&self) -> Self {
        let mut empty = Self::new(self.columns.clone(), self.key.clone());
        (empty.table, empty.limit) = (self.table.clone(), self.limit);
        empty
    }

    /// Whether another answer has the same columns, so that its rows can take the place of these
    ///
    /// # Arguments
    ///
    /// * `other` - The other
    pub(super) fn alike(&self, other: &Grid) -> bool {
        let names = |grid: &Grid| grid.columns.iter().map(|column| column.name.clone()).collect::<Vec<_>>();
        (self.total, names(self)) == (other.total, names(other))
    }

    /// Hold every row, however many there are, as an answer whose statement says how many it reads does
    pub(super) fn uncapped(&mut self) {
        self.cap = None;
    }

    /// The rows the cursor and the selection are on now
    fn kept(&self) -> Kept {
        let selected = self.selection().filter(|picked| matches!(picked.shape, Shape::Block | Shape::Rows));
        Kept {
            cursor: self.number_at(self.cursor.row),
            anchor: self.number_at(self.anchor.row),
            line: self.line_of(self.cursor.row).saturating_sub(self.top),
            // only an order can put other rows among them, so those of rows in none are not listed
            selected: selected.filter(|_| self.ordered()).map(|picked| self.numbers(picked.rows).collect()),
        }
    }

    /// Put the rows in the order the user sorted them in once more, if they did
    ///
    /// # Arguments
    ///
    /// * `kept` - The rows to put the cursor and the selection back on, none to leave them at their places
    /// * `matched` - Whether they were matched to another result's until now, whose order they may have been in
    fn sort_again(&mut self, kept: Option<Kept>, matched: bool) {
        match self.sorted {
            Some(Sorted { column, descending, .. }) => {
                self.sorted = Some(Sorted::of(column, descending, &self.columns[column], self.first(), self.rows.iter()));
            }
            // rows in no order but their own stay where they are
            None if !matched => return,
            None => {}
        }
        // what was folded or laid out of a place is of the row that was there
        self.revision += 1;
        if let Some(kept) = kept {
            self.put_back(&kept);
        }
    }

    /// Put the cursor back on its row and that on its line of the screen, now that the rows are in another order
    ///
    /// A selection that would be of other rows than it was is dropped, so nothing is done to a row that was not selected.
    ///
    /// # Arguments
    ///
    /// * `kept` - The rows they were on
    fn put_back(&mut self, kept: &Kept) {
        // a row that was let go leaves its place to another
        self.anchor.row = self.place_of(kept.anchor).unwrap_or(self.anchor.row);
        self.cursor.row = self.place_of(kept.cursor).unwrap_or(self.cursor.row);
        // and one now near the end moves down the screen, rather than leave the lines under the last row empty
        self.top = self.line_of(self.cursor.row).saturating_sub(kept.line).min(self.furthest()).max(self.first());
        self.adrift = None;
        if let Some(were) = &kept.selected {
            let are = self.selection().map(|picked| self.numbers(picked.rows).collect::<Vec<_>>());
            // the two are in different orders after a sort, so they are held to each other as sets
            let sorted = |mut numbers: Vec<u64>| {
                numbers.sort_unstable();
                numbers
            };
            if are.map(sorted) != Some(sorted(were.clone())) {
                self.clear_selection();
                self.say("the rows are in another order now, so the selection was dropped", false);
            }
        }
    }

    /// Sort the rows held by a column: its least first, then its greatest first, then as they arrived
    ///
    /// The cursor stays on its row, and the selection is dropped to it.
    ///
    /// # Arguments
    ///
    /// * `column` - The column's place
    pub fn sort_by(&mut self, column: usize) {
        if column >= self.columns.len() {
            return;
        }
        self.clear_selection();
        let kept = self.kept();
        // the other result is put in this order as the two are matched again
        self.side = None;
        let descending = match &self.sorted {
            Some(sorted) if sorted.column == column && sorted.descending => None,
            Some(sorted) if sorted.column == column => Some(true),
            _ => Some(false),
        };
        match descending {
            Some(descending) => {
                // its mark has room after its name
                let name = width_of(&self.columns[column].name, false);
                self.columns[column].widen((name + MARK_WIDTH).min(COLUMN_CAP));
                self.sorted = Some(Sorted { column, descending, numbers: Vec::new() });
                self.sort_again(Some(kept), false);
            }
            None => {
                self.sorted = None;
                self.revision += 1;
                self.put_back(&kept);
            }
        }
    }

    /// The column the user sorted the rows by and whether its greatest value is first, if they did
    #[must_use]
    pub fn sorted_by(&self) -> Option<(usize, bool)> {
        self.sorted.as_ref().map(|sorted| (sorted.column, sorted.descending))
    }

    /// The number of the row at a place, which is the place itself where no row is or none was sorted
    ///
    /// # Arguments
    ///
    /// * `place` - The place, from one
    #[must_use]
    pub fn number_at(&self, place: u64) -> u64 {
        let Some(numbers) = self.order() else { return place };
        let at = place.checked_sub(self.first()).and_then(|at| usize::try_from(at).ok());
        at.and_then(|at| numbers.get(at)).copied().unwrap_or(place)
    }

    /// The number of each row in the order they are drawn, none where that is the one they arrived in
    ///
    /// Another result's order goes before the user's own, which is this grid's again once it is alone.
    fn order(&self) -> Option<&[u64]> {
        let other = self.side.as_ref().and_then(|side| side.order.as_deref());
        other.or_else(|| self.sorted.as_ref().map(|sorted| sorted.numbers.as_slice()))
    }

    /// Whether the rows may be in another order than they arrived in
    fn ordered(&self) -> bool {
        self.order().is_some()
    }

    /// The number of each row in this grid's own order: the one its user sorted it in, or the one they arrived in
    pub(super) fn own_order(&self) -> Vec<u64> {
        match &self.sorted {
            Some(sorted) => sorted.numbers.clone(),
            None => (self.first()..=self.last()).collect(),
        }
    }

    /// The line a place is drawn on
    ///
    /// # Arguments
    ///
    /// * `place` - The place
    fn line_of(&self, place: u64) -> u64 {
        let Some(side) = &self.side else { return place };
        let at = usize::try_from(place.saturating_sub(self.first())).unwrap_or(usize::MAX);
        self.first() + side.line_of(at) as u64
    }

    /// The place drawn on a line, if a row of this grid is
    ///
    /// # Arguments
    ///
    /// * `line` - The line
    fn place_on(&self, line: u64) -> Option<u64> {
        let at = line.checked_sub(self.first())?;
        let place = match &self.side {
            Some(side) => side.place_on(usize::try_from(at).ok()?)? as u64,
            None => at,
        };
        Some(self.first() + place).filter(|place| *place <= self.last())
    }

    /// The last line there is, one before the first if there are none
    fn last_line_at(&self) -> u64 {
        match &self.side {
            Some(side) => self.dropped + side.height() as u64,
            None => self.last(),
        }
    }

    /// What a row is beside the other result, while the two are compared
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number
    pub(super) fn standing(&self, number: u64) -> Option<&Standing> {
        self.side.as_ref()?.standing(usize::try_from(number.checked_sub(self.first())?).ok()?)
    }

    /// Whether a row's value in a column is not the one the other result has, while the two are compared
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number
    /// * `column` - The column's place
    #[must_use]
    pub fn differs(&self, number: u64, column: usize) -> bool {
        matches!(self.standing(number), Some(Standing::Differs(columns)) if columns.contains(&column))
    }

    /// What marks a row while two results are compared: `+` for one the other lacks, `≠` for one it has with other values,
    /// `?` for one it may have, and a space for one that is the same
    ///
    /// Of a query that is watched it says what became of the row over the last few runs instead: `+` for one that is new, `?` for one
    /// that may be, and `*` for one with a value that changed.
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number
    #[must_use]
    pub fn mark(&self, number: u64) -> Option<char> {
        // what two results differ in is what they were put beside each other for
        let standing = self.standing(number).map(Standing::mark);
        standing.or_else(|| self.changes.as_ref().map(|changes| changes.mark(number)))
    }

    /// The style of what is marked of a row: how it differs from another result, or that it changed
    ///
    /// # Arguments
    ///
    /// * `theme` - What it is drawn in
    fn mark_style(&self, theme: &Theme) -> Style {
        if self.compared() { differing(theme) } else { changed(theme) }
    }

    /// The style of a cell that is marked, if it is: its value differs from another result's, or changed over the last few runs
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number
    /// * `column` - The column's place
    /// * `theme` - What it is drawn in
    pub(super) fn marked_cell(&self, number: u64, column: usize, theme: &Theme) -> Option<Style> {
        match self.compared() {
            true => self.differs(number, column).then(|| differing(theme)),
            false => self.changes.as_ref().is_some_and(|changes| changes.changed(number, column)).then(|| changed(theme)),
        }
    }

    /// The columns that are a row's key, if the answer holds all of it
    pub(super) fn key_columns(&self) -> Option<&[usize]> {
        self.key.as_deref()
    }

    /// Whether its rows are a total's by group
    pub(super) fn is_grouped(&self) -> bool {
        self.groups.is_some()
    }

    /// How many columns, from the first, are the values a group is named by, none for rows that are no groups
    pub(super) fn group_keys(&self) -> usize {
        self.keys
    }

    /// Whether its rows are matched to another result's as they are now
    pub(crate) fn is_matched(&self) -> bool {
        self.side.is_some()
    }

    /// Whether its rows can be matched to another result's
    ///
    /// # Errors
    ///
    /// Why no row of one can be a row of the other.
    ///
    /// # Arguments
    ///
    /// * `other` - The other
    pub(crate) fn comparable(&self, other: &Grid) -> Result<(), String> {
        compare::comparable(self, other).map(|_| ())
    }

    /// Match its rows to another result's, both then drawn in this one's order
    ///
    /// The cursor of each stays on its row, and that on its line of the screen.
    ///
    /// # Errors
    ///
    /// Why no row of one can be a row of the other, both then being as they were with no other beside them.
    ///
    /// # Arguments
    ///
    /// * `paging` - Whether more of its rows will come
    /// * `other` - The other, whether more of its rows will come, and what it is called
    /// * `name` - What this one is called
    /// * `marks` - Whether what differs is marked
    pub(crate) fn match_to(&mut self, paging: &Paging, other: (&mut Grid, &Paging, &str), name: &str, marks: bool) -> Result<(), String> {
        let (other, other_paging, other_name) = other;
        let matched = match Matched::of((self, paging), (other, other_paging), marks) {
            Ok(matched) => matched,
            Err(why) => {
                self.part();
                other.part();
                // the lines are all there is to go by
                self.beside = Some(format!("line by line with {other_name}"));
                other.beside = Some(format!("line by line with {name}"));
                return Err(why);
            }
        };
        let said = |name: &str, said: String| if marks { format!("compared with {name}: {said}") } else { format!("in step with {name}") };
        self.take_side(Some(matched.leader));
        self.beside = Some(said(other_name, matched.leader_said));
        other.take_side(Some(matched.follower));
        other.beside = Some(said(name, matched.follower_said));
        Ok(())
    }

    /// Take a half of two results matched, or give it up, the cursor staying on its row
    ///
    /// # Arguments
    ///
    /// * `side` - The half
    fn take_side(&mut self, side: Option<Side>) {
        let kept = self.kept();
        self.side = side;
        // what was folded or laid out of a place is of the row that was there
        self.revision += 1;
        self.put_back(&kept);
    }

    /// Be drawn with no other result beside it again, in its own order
    pub(crate) fn part(&mut self) {
        (self.beside, self.level) = (None, None);
        if self.side.is_some() {
            self.take_side(None);
        }
    }

    /// Where its window and its cursor are, for another grid to be put level with
    pub(crate) fn window(&self) -> Level {
        let line = self.adrift.unwrap_or_else(|| self.line_of(self.cursor.row));
        // rows a field a line have no window of the grid's
        let top = (self.rows_as != RowsAs::Expanded).then(|| self.top - self.first());
        Level { top, line: line.saturating_sub(self.first()) }
    }

    /// Go where the window of the grid it is scrolled along with is, its own cursor to the same row and column
    ///
    /// A selection, or a cell being edited, keeps the cursor where it is.
    ///
    /// # Arguments
    ///
    /// * `level` - Where that window is
    /// * `column` - The name of the column its cursor is in
    pub(crate) fn go_level(&mut self, level: Level, column: &str) {
        self.level = Some(level);
        if self.selects() || self.editor.is_some() {
            return;
        }
        let Some(row) = self.place_on(self.first() + level.line) else { return };
        let column = self.columns.iter().position(|it| it.name == column).unwrap_or(self.cursor.column);
        self.cursor = Spot { row, column };
        self.collapse();
    }

    /// Go by its own cursor again
    pub(crate) fn lead(&mut self) {
        self.level = None;
    }

    /// The numbers of the rows at some places, in the order they are drawn
    ///
    /// # Arguments
    ///
    /// * `places` - The places
    pub(super) fn numbers(&self, places: RangeInclusive<u64>) -> impl Iterator<Item = u64> + '_ {
        places.map(|place| self.number_at(place))
    }

    /// The place of a row, if it is held
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number
    fn place_of(&self, number: u64) -> Option<u64> {
        match self.order() {
            Some(numbers) => numbers.iter().position(|held| *held == number).map(|at| self.first() + at as u64),
            None => (self.first()..=self.last()).contains(&number).then_some(number),
        }
    }

    /// Whether its rows are an aggregate's total
    #[must_use]
    pub fn is_total(&self) -> bool {
        self.total
    }

    /// Whether more than the cell under the cursor is selected, or would be by moving
    #[must_use]
    pub fn selects(&self) -> bool {
        self.selecting || self.shape != Shape::Cell
    }

    /// The number of the first row held
    #[must_use]
    pub fn first(&self) -> u64 {
        self.dropped + 1
    }

    /// The number of the last row held, one before the first if there are none
    #[must_use]
    pub fn last(&self) -> u64 {
        self.dropped + self.rows.len() as u64
    }

    /// The number of the row and the place of the column the cursor is on
    #[must_use]
    pub fn cursor(&self) -> (u64, usize) {
        (self.number_at(self.cursor.row), self.cursor.column)
    }

    /// The place of the row and that of the column the cursor is on
    pub(super) fn cursor_place(&self) -> (u64, usize) {
        (self.cursor.row, self.cursor.column)
    }

    /// Get a row by its number, if it is held
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number, from one
    pub(super) fn row(&self, number: u64) -> Option<&Vec<String>> {
        // a number from before the first row held was let go
        let at = number.checked_sub(self.first())?;
        self.rows.get(usize::try_from(at).ok()?)
    }

    /// The fields of a row's key and their values, if the answer holds all of its key
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number, from one
    #[must_use]
    pub fn row_key(&self, number: u64) -> Option<Vec<(&str, &str)>> {
        let row = self.row(number)?;
        // name each of the key's fields beside this row's value of it
        self.key
            .as_ref()?
            .iter()
            .map(|at| Some((self.columns.get(*at)?.name.as_str(), row.get(*at)?.as_str())))
            .collect()
    }

    /// The text a row shows for a column, if the row is held and the answer has the column
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number, from one
    /// * `name` - The column's name
    #[must_use]
    pub fn shown(&self, number: u64, name: &str) -> Option<&str> {
        let at = self.columns.iter().position(|column| column.name == name)?;
        self.row(number)?.get(at).map(String::as_str)
    }

    /// Put a row's fields as they were read again in place of those shown, whichever of them the grid has
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number, from one
    /// * `headers` - The name of each field
    /// * `values` - The value of each, as it arrived
    pub fn set_row(&mut self, number: u64, headers: &[String], values: &[String]) {
        // a row a scan's grid has let go is not shown anywhere
        let Some(at) = number.checked_sub(self.first()).and_then(|at| usize::try_from(at).ok()) else {
            return;
        };
        // the row is not what it was matched as
        if at < self.rows.len() {
            let kept = self.kept();
            if self.side.take().is_some() {
                self.revision += 1;
                self.put_back(&kept);
            }
        }
        let Some(row) = self.rows.get_mut(at) else { return };
        let by = self.sorted.as_ref().map(|sorted| sorted.column);
        let sorted_by = by.and_then(|by| row.get(by).cloned());
        // what was laid out of the row is of the text it had
        self.revision += 1;
        for (column, held) in self.columns.iter_mut().zip(row) {
            // a projection has fewer columns than its table, so each is found by its name
            let Some(value) = headers.iter().position(|name| *name == column.name).and_then(|at| values.get(at)) else {
                continue;
            };
            let (_, text, quoted) = read_value(value, column.written);
            column.widen(width_of(text, quoted));
            held.clone_from(value);
        }
        // the row goes where its new value is sorted to, the cursor with it if it is on it
        if by.and_then(|by| self.rows[at].get(by)) != sorted_by.as_ref() {
            let kept = self.kept();
            self.sort_again(Some(kept), false);
        }
    }

    /// When the updates or deletes being sent were, and what to say of them, if any are
    #[must_use]
    pub fn sending(&self) -> Option<(Instant, String)> {
        self.edits.sending().or_else(|| self.deletes.sending())
    }

    /// Say something under the rows, until the next thing is done to them
    ///
    /// # Arguments
    ///
    /// * `text` - What to say
    /// * `problem` - Whether it says that something was refused or went wrong
    pub fn say<T: Into<String>>(&mut self, text: T, problem: bool) {
        self.note = Some(Note { text: text.into(), problem });
    }

    /// Stage what was typed in the cell being edited, or leave it open where it is no value its field can hold
    pub fn stage(&mut self) {
        let Some(editor) = self.editor.take() else { return };
        let (number, column) = editor.cell();
        match self.edits.stage(editor) {
            // what is drawn is the value staged, so the column is made to fit it
            Ok(()) => {
                if let Some(edit) = self.edits.at(number, column) {
                    let width = width_of(&value_text(edit.value()).1, false);
                    self.columns[column].widen(width);
                }
            }
            // why it was not staged is said under the rows as long as the cell is open
            Err(editor) => self.editor = Some(*editor),
        }
    }

    /// Which cells are selected, if the grid has any
    #[must_use]
    pub fn selection(&self) -> Option<Selection> {
        // nothing can be selected without a cell to select
        if self.rows.is_empty() || self.columns.is_empty() {
            return None;
        }
        // the corners in order, whichever of them the cursor is on
        let (cursor, anchor) = (self.cursor, self.anchor);
        let rows = cursor.row.min(anchor.row)..=cursor.row.max(anchor.row);
        let columns = cursor.column.min(anchor.column)..=cursor.column.max(anchor.column);
        // a shape of whole rows or columns reaches every cell the other way
        let (rows, columns) = match self.shape {
            Shape::Cell => (cursor.row..=cursor.row, cursor.column..=cursor.column),
            Shape::Block => (rows, columns),
            Shape::Rows => (rows, 0..=self.columns.len() - 1),
            Shape::Columns => (self.first()..=self.last(), columns),
        };
        Some(Selection { shape: self.shape, rows, columns })
    }

    /// Every selected row in order, with its key and its selected values as they arrived
    pub fn selected(&self) -> impl Iterator<Item = SelectedRow<'_>> {
        self.selection().into_iter().flat_map(move |selection| {
            let columns = selection.columns;
            self.numbers(selection.rows).filter_map(move |number| {
                let row = self.row(number)?;
                // each selected column's name beside this row's value in it
                let values = columns
                    .clone()
                    .filter_map(|at| Some((self.columns.get(at)?.name.as_str(), row.get(at)?.as_str())))
                    .collect();
                Some(SelectedRow { number, key: self.row_key(number), values })
            })
        })
    }

    /// What the selected rows come to in the cursor's column, if more than the cell under the cursor is selected
    ///
    /// It is folded again only once the selection, a row in it or the rows deleted change, so a frame that changes none
    /// of them costs nothing for it. An aggregate's total has none, since it is no column of a table's rows.
    pub fn summary(&mut self) -> Option<&Summary> {
        let selection = self.selection().filter(|selection| selection.shape != Shape::Cell && !self.total)?;
        let from = Folded {
            rows: selection.rows,
            column: self.cursor.column,
            revision: self.revision,
            gone: self.deletes.gone(self.first()),
        };
        if self.summary.as_ref().is_none_or(|(of, _)| *of != from) {
            let column = self.columns.get(from.column)?;
            // a deleted row is still drawn, and is no longer one of the table's
            let cells = self
                .numbers(from.rows.clone())
                .filter(|number| !self.deletes.deleted(*number))
                .filter_map(|number| self.row(number)?.get(from.column).map(String::as_str));
            let summary = Summary::fold(column, cells);
            self.folded += 1;
            self.summary = Some((from, summary));
        }
        self.summary.as_ref().map(|(_, summary)| summary)
    }

    /// How often each value of the cursor's column is held: in the rows selected, or in every row where only the cell
    /// under the cursor is
    ///
    /// A total by group is of the field it is grouped by, whichever column the cursor is in, each group as many rows as
    /// its `COUNT(*)` says. One by several is of the one the cursor is in, its rows summed over the others, or of the
    /// first where the cursor is on a figure (F194). It is folded again only when a summary would be.
    ///
    /// # Errors
    ///
    /// Why there is nothing to draw: a total of no groups, or one that does not count their rows.
    pub fn histogram(&mut self) -> Result<&Histogram, &'static str> {
        let counts = match (self.total, self.groups, self.counts) {
            (false, _, _) => None,
            (true, Some(_), Some(counts)) => Some(counts),
            (true, Some(_), None) => return Err("name COUNT(*) in the statement to draw how many rows each group has"),
            (true, None, _) => return Err("one total has no values to draw: end the statement with GROUP BY and a field"),
        };
        let from = Folded {
            rows: match self.selection() {
                Some(selection) if selection.shape != Shape::Cell => selection.rows,
                _ => self.first()..=self.last(),
            },
            column: match counts {
                Some(_) if self.cursor.column >= self.keys => 0,
                _ => self.cursor.column,
            },
            revision: self.revision,
            gone: self.deletes.gone(self.first()),
        };
        if self.histogram.as_ref().is_none_or(|(of, _)| *of != from) {
            let column = self.columns.get(from.column).ok_or("there is no column to draw")?;
            // a deleted row is still drawn, and is no longer one of the table's
            let cells = self.numbers(from.rows.clone()).filter(|number| !self.deletes.deleted(*number)).filter_map(|number| {
                let row = self.row(number)?;
                // a row is one of itself, and a group as many as it counts
                let weight = match counts {
                    Some(at) => row.get(at)?.parse().ok()?,
                    None => 1,
                };
                Some((row.get(from.column)?.as_str(), weight))
            });
            let histogram = Histogram::fold(column, cells);
            self.charted += 1;
            self.histogram = Some((from, histogram));
        }
        // it was put there just now if it was not already
        self.histogram.as_ref().map(|(_, histogram)| histogram).ok_or("there is no column to draw")
    }

    /// Draw the pane of the cursor's column as a histogram
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `paging` - Whether more rows will come
    /// * `counted` - The rows its scan has counted, those of groups not held among them
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    fn draw_histogram(&mut self, frame: &mut Frame, area: Rect, paging: &Paging, counted: u64, border: Role, theme: &Theme) {
        let histogram = self.histogram().cloned();
        let mut unheld = None;
        let foot = match (&histogram, self.groups) {
            (Err(_), _) => String::new(),
            (Ok(histogram), None) => self.loaded(paging.clone()).of(histogram.rows),
            (Ok(histogram), Some(groups)) => {
                let whole = self.selection().is_none_or(|selection| selection.shape == Shape::Cell);
                // the smallest groups of a running total are not held, and their rows are known only together
                let left = groups.saturating_sub(self.rows.len() as u64);
                if whole && left > 0 {
                    unheld = Some(Unheld { groups: left, rows: counted.saturating_sub(histogram.rows) });
                }
                let of = if whole { "" } else { " in the groups selected" };
                format!("{}{of}, {}", count(histogram.rows, "row"), self.footer(paging))
            }
        };
        self.chart.draw(histogram.as_ref().map_err(|why| *why), unheld, &foot, frame, area, border, theme);
    }

    /// The rows held, as a summary of some of them says
    ///
    /// # Arguments
    ///
    /// * `paging` - Whether more rows will come
    #[must_use]
    pub fn loaded(&self, paging: Paging) -> Loaded {
        let rows = (self.rows.len() as u64).saturating_sub(self.deletes.gone(self.first()));
        Loaded { rows, dropped: self.dropped, paging }
    }

    /// Put the cursor on a cell, growing the selection in select mode and dropping it otherwise
    ///
    /// # Arguments
    ///
    /// * `spot` - The cell, which must be in the grid
    fn move_to(&mut self, spot: Spot) {
        self.cursor = spot;
        self.adrift = None;
        if !self.selecting {
            // a move outside select mode leaves only the cell it lands on
            self.collapse();
        } else if self.shape == Shape::Cell {
            // the first move in select mode makes a block of the cell it started from
            self.shape = Shape::Block;
        }
    }

    /// Drop the selection to the cell under the cursor
    fn collapse(&mut self) {
        self.anchor = self.cursor;
        self.shape = Shape::Cell;
    }

    /// Whether the last row held is within a screen under a row, or above it
    ///
    /// # Arguments
    ///
    /// * `row` - The row's number
    fn near_end(&self, row: u64) -> bool {
        row > self.last() || self.last() - row < self.height as u64
    }

    /// Move the cursor, returning whether it was moved down to within a screen of the last row held, or was sent
    /// past it
    ///
    /// # Arguments
    ///
    /// * `down` - The rows to move down by, or up if negative
    /// * `right` - The columns to move right by, or left if negative
    pub fn move_cursor(&mut self, down: i64, right: isize) -> bool {
        // a field a line, the cells are in another order
        let (down, right) = match self.rows_as {
            RowsAs::Expanded => self.over_fields(down, right),
            RowsAs::Grid | RowsAs::Detail | RowsAs::Histogram | RowsAs::Route => (down, right),
        };
        // where the cursor would land were there rows and columns enough
        let row = match self.adrift.filter(|_| down != 0 && self.rows_as != RowsAs::Expanded) {
            Some(line) => self.row_from(line, down),
            None => self.cursor.row.saturating_add_signed(down),
        };
        let column = self.cursor.column.saturating_add_signed(right);
        let near = down > 0 && self.near_end(row);
        // a move across a line the other result has alone stays on that line
        let adrift = self.adrift.filter(|_| down == 0);
        // held to the cells there are
        self.move_to(Spot {
            row: row.min(self.last()).max(self.first()),
            column: column.min(self.columns.len().saturating_sub(1)),
        });
        self.adrift = adrift;
        near
    }

    /// The place some rows from a line that has none here, the first of them being the nearest that way
    ///
    /// # Arguments
    ///
    /// * `line` - The line
    /// * `down` - The rows to move down by, or up if negative
    fn row_from(&self, line: u64, down: i64) -> u64 {
        // the last row over the line, or one before the first where it is over every row
        let over = (self.first()..line).rev().find_map(|line| self.place_on(line)).unwrap_or(self.first() - 1);
        // the row over it is one up already, and the one under it one down
        over.saturating_add_signed(if down < 0 { down + 1 } else { down })
    }

    /// Go to the nearest line under or over the cursor's with a difference on it, in either result compared, returning what
    /// [`Grid::move_cursor`] does
    ///
    /// A line only the other result has a row on is gone to as a line, the cursor left on the row over it.
    ///
    /// # Arguments
    ///
    /// * `down` - Whether to look under the cursor's line, rather than over it
    pub fn go_to_difference(&mut self, down: bool) -> bool {
        let from = self.adrift.unwrap_or_else(|| self.line_of(self.cursor.row)).saturating_sub(self.first());
        let found = self.side.as_ref().and_then(|side| side.next_stop(usize::try_from(from).ok()?, down));
        let Some(line) = found.map(|line| self.first() + line as u64) else {
            // more rows may have one, so a move down asks for them
            let way = if down { "down" } else { "up" };
            self.say(format!("nothing further {way} differs in the rows loaded"), false);
            return down;
        };
        match self.place_on(line) {
            Some(row) => {
                // a value that differs is brought on screen, unless the cursor's own column has one
                let column = match self.standing(self.number_at(row)) {
                    Some(Standing::Differs(columns)) if !columns.contains(&self.cursor.column) => columns.first().copied(),
                    _ => None,
                };
                self.move_to(Spot { row, column: column.unwrap_or(self.cursor.column) });
            }
            None => {
                self.move_to(Spot { row: self.place_by(line), ..self.cursor });
                self.adrift = Some(line);
                self.say("only the other pane has this row", false);
            }
        }
        // rows a field a line are found by the cursor's
        self.expanded.find_cursor();
        down && self.near_end(self.place_by(line))
    }

    /// The rows and the columns a move over the fields of expanded rows is, down going on into the next row and right to
    /// the same field of it
    ///
    /// # Arguments
    ///
    /// * `down` - The fields to move down by, or up if negative
    /// * `right` - The rows to move down by, or up if negative
    fn over_fields(&self, down: i64, right: isize) -> (i64, isize) {
        let fields = i64::try_from(self.columns.len().max(1)).unwrap_or(i64::MAX);
        let column = i64::try_from(self.cursor.column).unwrap_or(i64::MAX);
        let to = column.saturating_add(down);
        let rows = to.div_euclid(fields).saturating_add(i64::try_from(right).unwrap_or(i64::MAX));
        // past either end of the rows there is no field to go on to, so the last or the first is where it stops
        let row = i128::from(self.cursor.row) + i128::from(rows);
        let field = if down > 0 && row > i128::from(self.last()) {
            fields - 1
        } else if down < 0 && row < i128::from(self.first()) {
            0
        } else {
            to.rem_euclid(fields)
        };
        (rows, isize::try_from(field - column).unwrap_or(0))
    }

    /// Move the cursor and the window by whole screens, returning what [`Grid::move_cursor`] does
    ///
    /// # Arguments
    ///
    /// * `down` - Whether they move down, rather than up
    pub fn page(&mut self, down: bool) -> bool {
        // the window goes as far as the cursor, so the cursor stays where it is on the screen
        let screen = i64::try_from(self.height.max(1)).unwrap_or(i64::MAX);
        let by = if down { screen } else { -screen };
        // rows a field a line have no rows of the window's to go by, which follows the cursor
        if self.rows_as == RowsAs::Expanded {
            return self.move_cursor(0, isize::try_from(by).unwrap_or(isize::MAX));
        }
        // and lines of the other result's alone are gone over as any others are
        if self.side.is_some() {
            let line = self.adrift.unwrap_or_else(|| self.line_of(self.cursor.row));
            self.top = self.top.saturating_add_signed(by).clamp(self.first(), self.furthest());
            self.go_to_line(line.saturating_add_signed(by).clamp(self.first(), self.last_line_at().max(self.first())));
            return down && self.near_end(self.place_by(self.top + self.height as u64));
        }
        self.top = self.top.saturating_add_signed(by).clamp(self.first(), self.furthest());
        self.move_cursor(by, 0)
    }

    /// The last place on or above a line, or the first there is
    ///
    /// # Arguments
    ///
    /// * `line` - The line
    fn place_by(&self, line: u64) -> u64 {
        let line = line.min(self.last_line_at());
        (self.first()..=line).rev().find_map(|line| self.place_on(line)).unwrap_or(self.first())
    }

    /// Put the cursor on a line of the window, or on the row nearest to it on the screen, if there is one
    ///
    /// With no row on the screen the cursor stays on its own, and the window where it is.
    ///
    /// # Arguments
    ///
    /// * `line` - The line
    fn go_to_line(&mut self, line: u64) {
        let foot = (self.top + self.height.max(1) as u64 - 1).min(self.last_line_at()).max(self.top);
        let line = line.clamp(self.top, foot);
        let near = (line..=foot).chain((self.top..line).rev()).find_map(|line| self.place_on(line));
        match near {
            Some(row) if row != self.cursor.row => self.move_to(Spot { row, ..self.cursor }),
            Some(_) => self.adrift = None,
            None => self.adrift = self.side.is_some().then_some(line),
        }
    }

    /// Move the cursor to the last row held
    pub fn go_to_end(&mut self) {
        self.move_to(Spot { row: self.last().max(self.first()), ..self.cursor });
    }

    /// Move the cursor to the first row held
    pub fn go_to_start(&mut self) {
        self.move_to(Spot { row: self.first(), ..self.cursor });
    }

    /// The furthest down the window goes, which has the last line at its foot
    fn furthest(&self) -> u64 {
        (self.last_line_at() + 1).saturating_sub(self.height.max(1) as u64).max(self.first())
    }

    /// Move the rows on screen, carrying the cursor along at the edge, and return whether they were moved down to
    /// within a screen of the last row held
    ///
    /// # Arguments
    ///
    /// * `down` - The rows to move down by, or up if negative
    /// * `right` - The columns to move the cursor right by, or left if negative
    pub fn scroll(&mut self, down: i64, right: isize) -> bool {
        // rows a field a line are scrolled by their lines, as they are drawn
        if self.rows_as == RowsAs::Expanded {
            self.expanded.scroll(isize::try_from(down).unwrap_or(isize::MAX));
            return down > 0 && self.near_end(self.cursor.row);
        }
        let height = self.height.max(1) as u64;
        self.top = self.top.saturating_add_signed(down).clamp(self.first(), self.furthest());
        // the cursor stays where it is unless its row went off the screen
        let foot = (self.top + height - 1).min(self.last_line_at()).max(self.top);
        self.go_to_line(self.adrift.unwrap_or_else(|| self.line_of(self.cursor.row)));
        let column = self.cursor.column.saturating_add_signed(right).min(self.columns.len().saturating_sub(1));
        if column != self.cursor.column {
            // a window with no row on it stays where it is
            let adrift = self.adrift;
            self.move_to(Spot { column, ..self.cursor });
            self.adrift = adrift;
        }
        down > 0 && self.near_end(self.place_by(foot))
    }

    /// Show the rows some way, the cursor staying on its cell
    ///
    /// # Arguments
    ///
    /// * `rows_as` - The way to show them
    pub fn show_as(&mut self, rows_as: RowsAs) {
        self.rows_as = rows_as;
        // the cursor may have moved a long way since they were last a field a line
        self.expanded.find_cursor();
    }

    /// Scroll the row shown whole or the histogram beside the cells, or the rows shown a field a line, by half a screen of it, returning
    /// what [`Grid::scroll`] does
    ///
    /// Rows shown as cells alone have nothing to scroll by this.
    ///
    /// # Arguments
    ///
    /// * `down` - Whether to scroll down
    pub fn scroll_half(&mut self, down: bool) -> bool {
        let signed = |lines: usize| {
            let lines = isize::try_from(lines).unwrap_or(isize::MAX);
            if down { lines } else { -lines }
        };
        match self.rows_as {
            RowsAs::Grid => false,
            RowsAs::Detail => {
                self.detail.scroll(signed(self.detail.half()));
                false
            }
            RowsAs::Histogram => {
                self.chart.scroll(signed(self.chart.half()));
                false
            }
            RowsAs::Route => {
                self.route.scroll(signed(self.route.half()));
                false
            }
            RowsAs::Expanded => self.scroll(signed(self.expanded.half()) as i64, 0),
        }
    }

    /// Where the pane beside the cells was drawn last, while it is shown
    #[must_use]
    pub fn detail_area(&self) -> Option<Rect> {
        match self.rows_as {
            RowsAs::Detail => Some(self.detail.area),
            RowsAs::Histogram => Some(self.chart.area),
            RowsAs::Route => Some(self.route.area),
            RowsAs::Grid | RowsAs::Expanded => None,
        }
    }

    /// Scroll the pane beside the cells
    ///
    /// # Arguments
    ///
    /// * `down` - The lines to scroll down by, or up if negative
    pub fn scroll_detail(&mut self, down: isize) {
        match self.rows_as {
            RowsAs::Histogram => self.chart.scroll(down),
            RowsAs::Route => self.route.scroll(down),
            _ => self.detail.scroll(down),
        }
    }

    /// Select whole rows: those the selection touches, or one more if it is of whole rows already
    fn select_rows(&mut self) {
        if self.shape == Shape::Rows {
            // grow from the lower end, whichever end the cursor was left on
            if self.cursor.row < self.anchor.row {
                std::mem::swap(&mut self.cursor, &mut self.anchor);
            }
            self.cursor.row = (self.cursor.row + 1).min(self.last()).max(self.first());
        }
        self.shape = Shape::Rows;
    }

    /// Select whole columns: those the selection touches, or one more if it is of whole columns already
    fn select_columns(&mut self) {
        if self.shape == Shape::Columns {
            // grow from the right end, whichever end the cursor was left on
            if self.cursor.column < self.anchor.column {
                std::mem::swap(&mut self.cursor, &mut self.anchor);
            }
            self.cursor.column = (self.cursor.column + 1).min(self.columns.len().saturating_sub(1));
        }
        self.shape = Shape::Columns;
    }

    /// Select every row held
    fn select_all(&mut self) {
        self.anchor = Spot { row: self.first(), column: 0 };
        self.cursor.row = self.last().max(self.first());
        self.shape = Shape::Rows;
    }

    /// Leave select mode and drop the selection, returning whether there was either
    pub fn clear_selection(&mut self) -> bool {
        let had = self.selects();
        self.selecting = false;
        self.collapse();
        had
    }

    /// Do what an action does to the selection, returning whether it does anything to it
    ///
    /// The selections are helix's. It has none of whole columns, so that is this grid's own.
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn select(&mut self, action: Action) -> bool {
        match action {
            // swap which end of the selection moves
            Action::SwapEnds => std::mem::swap(&mut self.cursor, &mut self.anchor),
            // drop the selection to the cursor
            Action::DropSelection => self.collapse(),
            // enter or leave select mode, the selection kept either way
            Action::ToggleSelecting => self.selecting = !self.selecting,
            // select the row, then the next
            Action::SelectRow => self.select_rows(),
            // widen the selection to whole rows, however many times it is done
            Action::WidenToRows => self.shape = Shape::Rows,
            // select the column, then the next
            Action::SelectColumn => self.select_columns(),
            // select every row
            Action::SelectAll => self.select_all(),
            // leave select mode, the selection dropped with it
            Action::ClearSelection => {
                self.clear_selection();
            }
            // this action is not of a selection
            _ => return false,
        }
        true
    }

    /// The width of the row numbers' column, which is as wide as the last number, and what marks each row before it
    fn gutter(&self) -> usize {
        let marks = if self.marked() { MARK_WIDTH } else { 0 };
        self.last().to_string().len() + marks
    }

    /// Whether what differs from another result is marked
    pub(crate) fn compared(&self) -> bool {
        self.side.as_ref().is_some_and(|side| side.marks)
    }

    /// Whether rows are marked, as those compared or watched are
    fn marked(&self) -> bool {
        self.compared() || self.changes.is_some()
    }

    /// What of the grid the last frame drew at a place on the screen, if it is anything of it
    ///
    /// It is worked out from where the window is over the rows and how wide the columns are, and never from what the screen says.
    ///
    /// # Arguments
    ///
    /// * `x` - The column of the screen
    /// * `y` - The row of the screen
    #[must_use]
    pub fn hit(&self, x: u16, y: u16) -> Option<Hit> {
        let at = Position::new(x, y);
        // the pane beside the cells shows the cursor's row, a field a line, or something that has no cells
        if self.detail_area().is_some_and(|area| area.contains(at)) {
            let column = (self.rows_as == RowsAs::Detail).then(|| self.detail.field_at(y)).flatten()?;
            return Some(Hit::Cell { row: self.cursor.row, column });
        }
        let inside = self.cells.inner(Margin::new(1, 1));
        if !inside.contains(at) || self.columns.is_empty() {
            return None;
        }
        let (across, line) = (usize::from(x - inside.x), usize::from(y - inside.y));
        if self.rows_as == RowsAs::Expanded {
            return self.expanded.at(line).map(|(row, column)| Hit::Cell { row, column });
        }
        // the first line is the header's, and those past the last row are not a row's
        let row = match line.checked_sub(1) {
            None => None,
            Some(down) => {
                // a line of the other result's alone is no row's
                let row = self.place_on(self.top + down as u64);
                Some(row.filter(|_| down < self.height)?)
            }
        };
        // a row's number is the row's, whichever column the cursor is in
        let mut start = self.gutter();
        if let Some(row) = row.filter(|_| across < start) {
            return Some(Hit::Cell { row, column: self.cursor.column });
        }
        for (column, width) in self.columns.iter().map(|column| column.width).enumerate().skip(self.left) {
            let from = start + DIVIDER_WIDTH;
            let end = from + width;
            match row {
                // a divider is halved between the cells it is between
                Some(row) if (start..=end).contains(&across) => return Some(Hit::Cell { row, column }),
                None if (from..end).contains(&across) => return Some(Hit::Header(column)),
                // and is all of it the edge of the column before it, where that has its name
                None if (end..end + DIVIDER_WIDTH).contains(&across) => return Some(Hit::Edge(column)),
                _ => {}
            }
            start = end;
        }
        None
    }

    /// Where on the screen the last frame drew the cursor's cell, or the corner of the rows where they are a field a line
    #[must_use]
    pub fn cursor_on_screen(&self) -> Position {
        let inside = self.cells.inner(Margin::new(1, 1));
        if self.rows_as == RowsAs::Expanded {
            return Position::new(inside.x, inside.y);
        }
        let before = self.columns.iter().take(self.cursor.column).skip(self.left);
        let across = self.gutter() + DIVIDER_WIDTH + before.map(|column| column.width + DIVIDER_WIDTH).sum::<usize>();
        // the header is over the rows
        let down = self.line_of(self.cursor.row).saturating_sub(self.top) + 1;
        Position::new(
            inside.x.saturating_add(u16::try_from(across).unwrap_or(u16::MAX)),
            inside.y.saturating_add(u16::try_from(down).unwrap_or(u16::MAX)),
        )
    }

    /// Move the cursor to a cell, growing the selection in select mode and dropping it otherwise
    ///
    /// # Arguments
    ///
    /// * `row` - The place of its row, held to those there are
    /// * `column` - The place of its column, held to those there are
    pub fn go_to(&mut self, row: u64, column: usize) {
        self.move_to(Spot {
            row: row.min(self.last()).max(self.first()),
            column: column.min(self.columns.len().saturating_sub(1)),
        });
    }

    /// Take hold of a column's edge, to drag it
    ///
    /// # Arguments
    ///
    /// * `column` - The column's place
    /// * `x` - The column of the screen it is taken hold of at
    pub fn hold_edge(&mut self, column: usize, x: u16) {
        self.drag = self.columns.get(column).map(|held| Drag { column, from: x, width: held.width });
    }

    /// Drag the edge that is held, if one is, the column then keeping that width whatever values come after
    ///
    /// # Arguments
    ///
    /// * `x` - The column of the screen it is dragged to
    pub fn drag_edge(&mut self, x: u16) {
        let Some(drag) = self.drag else { return };
        // no wider than the pane, so its edge can always be taken hold of again
        let around = 2 + self.gutter() + DIVIDER_WIDTH;
        let widest = usize::from(self.cells.width).saturating_sub(around).max(NARROWEST_COLUMN);
        let width = (drag.width + usize::from(x)).saturating_sub(usize::from(drag.from));
        let column = &mut self.columns[drag.column];
        column.width = width.clamp(NARROWEST_COLUMN, widest);
        column.dragged = true;
    }

    /// Let go of the edge that is held, if one is
    pub fn drop_edge(&mut self) {
        self.drag = None;
    }

    /// Move the window so the cursor is in it, for a pane of this size
    ///
    /// # Arguments
    ///
    /// * `height` - The rows there is room for
    /// * `width` - The columns of the screen there are beside the row numbers
    fn fit(&mut self, height: usize, width: usize) {
        self.height = height;
        // one that goes along with another is where that is, before its own height is looked at
        if let Some(top) = self.level.and_then(|level| level.top) {
            self.top = self.first() + top;
        }
        let line = match self.level {
            Some(level) => self.first() + level.line,
            None => self.adrift.unwrap_or_else(|| self.line_of(self.cursor.row)),
        };
        // the cursor's row on screen, the window moved no more than it must be
        let lowest = (line + 1).saturating_sub(height.max(1) as u64);
        self.top = self.top.clamp(lowest.min(line), line).max(self.first());
        // a column being dragged stays under the pointer, wherever the cursor is
        if self.drag.is_some() {
            return;
        }
        // a column to the left of the window becomes its first
        self.left = self.left.min(self.cursor.column);
        // and one to the right of it is brought in a whole column at a time
        let mut needed: usize =
            self.columns.iter().take(self.cursor.column + 1).skip(self.left).map(|column| column.width + DIVIDER_WIDTH).sum();
        while needed > width && self.left < self.cursor.column {
            needed -= self.columns[self.left].width + DIVIDER_WIDTH;
            self.left += 1;
        }
    }

    /// Draw the grid: its header and row numbers in place, and the rows and columns there is room for
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `title` - The pane's title
    /// * `paging` - Whether more rows will come, which the line under them says
    /// * `progress` - How far the scan they come from has got, drawn under that where there is any
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    #[allow(clippy::too_many_arguments)]
    pub fn draw(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        title: &str,
        paging: &Paging,
        progress: &Progress,
        border: Role,
        theme: &Theme,
    ) {
        let area = match self.rows_as {
            RowsAs::Grid => area,
            RowsAs::Detail => {
                let [cells, whole] = beside(area);
                // it reads the grid it is held by, so it is taken out of it for that
                let mut detail = std::mem::take(&mut self.detail);
                detail.draw(self, frame, whole, border, theme);
                self.detail = detail;
                cells
            }
            RowsAs::Histogram => {
                let [cells, chart] = beside(area);
                self.draw_histogram(frame, chart, paging, progress.rows, border, theme);
                cells
            }
            RowsAs::Route => {
                let [cells, route] = beside(area);
                self.route.draw(frame, route, progress, border, theme);
                cells
            }
            RowsAs::Expanded => {
                self.cells = area;
                self.draw_expanded(frame, area, title, paging, progress, border, theme);
                return;
            }
        };
        // a click is on whatever this frame drew there
        self.cells = area;
        let inner = usize::from(area.width.saturating_sub(2));
        let progress = progress.line(inner);
        // the border takes a line a side, the header and the line under the rows one each, and progress one more
        let height = usize::from(area.height.saturating_sub(4)).saturating_sub(usize::from(progress.is_some()));
        // the row numbers' column is as wide as the last number
        let gutter = self.gutter();
        let width = inner.saturating_sub(gutter);
        // a cell being typed in is given room for its text and the cursor after it
        if let Some(editor) = &self.editor {
            let needed = (width_of(editor.typed().text().0, false) + 1).clamp(EDITOR_WIDTH, COLUMN_CAP);
            let column = &mut self.columns[editor.cell().1];
            column.width = column.width.max(needed);
        }
        self.fit(height, width);
        // the columns there is room for any of, the last perhaps only in part
        let mut used = 0;
        let mut shown = Vec::new();
        for (at, column) in self.columns.iter().enumerate().skip(self.left) {
            if used >= width {
                break;
            }
            used += DIVIDER_WIDTH + column.width;
            shown.push(at);
        }
        let selection = self.selection();
        let foot = (self.top + height as u64).min(self.last_line_at() + 1);
        // the cursor is left out where the row it goes along with is not one of these
        let along = self.level.is_some_and(|level| self.first() + level.line != self.line_of(self.cursor.row));
        // nor where it is on a line only the other result has a row on
        let astray = along || (self.level.is_none() && self.adrift.is_some());
        let digits = self.last().to_string().len();
        let mut formatted = 0;
        // format the rows on screen and no others
        let mut numeric = vec![false; shown.len()];
        let mut body = Vec::with_capacity(height);
        for line in self.top..foot {
            // a row the other result has alone is an empty line here, so the rows under it stay beside their own
            let Some(place) = self.place_on(line) else {
                body.push(Line::default());
                continue;
            };
            let number = self.number_at(place);
            let Some(row) = self.row(number) else { continue };
            formatted += 1;
            let delete = self.deletes.at(number);
            let mut spans = Vec::new();
            if let Some(mark) = self.mark(number) {
                spans.push(Span::styled(format!("{mark} "), self.mark_style(theme)));
            }
            spans.push(Span::styled(format!("{number:>digits$}"), theme.fg(Role::Muted)));
            for (slot, at) in shown.iter().enumerate() {
                let column = &self.columns[*at];
                let value = row.get(*at).map_or("", String::as_str);
                let (kind, text) = draw_value(value, column);
                numeric[slot] |= kind == CellKind::Number;
                // the cursor's cell over the selection's, and the selection's over the value's own
                let at_cursor = !astray && self.cursor == Spot { row: place, column: *at };
                let selected = selection
                    .as_ref()
                    .is_some_and(|picked| picked.rows.contains(&place) && picked.columns.contains(at));
                spans.push(Span::styled(DIVIDER, theme.fg(Role::Muted)));
                // a cell being edited is its text and a cursor, and an edited one the value it is to hold
                if let Some(editor) = self.editor.as_ref().filter(|editor| editor.cell() == (number, *at)) {
                    spans.extend(draw_editor(editor.typed(), column.width, theme));
                } else if let Some(edit) = self.edits.at(number, *at) {
                    let (kind, text) = value_text(edit.value());
                    let text = pad(cut(&text, false, column.width), column.width, kind == CellKind::Number);
                    spans.push(Span::styled(text, delete_style(edit_style(edit, at_cursor, theme), delete, theme)));
                } else {
                    let style = cell_style(kind, at_cursor, selected, theme);
                    // the cursor is seen over what is marked too
                    let marked = self.marked_cell(number, *at, theme).filter(|_| !at_cursor);
                    let style = marked.map_or(style, |marked| style.patch(marked));
                    spans.push(Span::styled(text, delete_style(style, delete, theme)));
                }
            }
            body.push(Line::from(spans));
        }
        self.formatted += formatted;
        // the header last, since a column of numbers has its name over them on the right
        let mut head = vec![Span::styled(format!("{:>gutter$}", "#"), theme.fg(Role::Muted))];
        for (slot, at) in shown.iter().enumerate() {
            let column = &self.columns[*at];
            // the one the rows are sorted by says so, whatever is said under them
            let name = match self.own_sort().filter(|sorted| sorted.column == *at) {
                Some(sorted) => {
                    let mark = if sorted.descending { '▼' } else { '▲' };
                    format!("{} {mark}", cut(&column.name, false, column.width.saturating_sub(MARK_WIDTH)))
                }
                None => cut(&column.name, false, column.width),
            };
            let name = pad(name, column.width, numeric[slot]);
            head.push(Span::styled(DIVIDER, theme.fg(Role::Muted)));
            head.push(Span::styled(name, theme.fg(Role::Header).add_modifier(Modifier::BOLD)));
        }
        // the header, the rows, and a line saying how many there are under them
        let mut lines = vec![Line::from(head)];
        lines.append(&mut body);
        self.frame(frame, area, title, lines, paging, progress, border, theme);
    }

    /// Draw every row a field a line, as many of them as there is room for
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `title` - The pane's title
    /// * `paging` - Whether more rows will come
    /// * `progress` - How far the scan they come from has got
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    #[allow(clippy::too_many_arguments)]
    fn draw_expanded(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        title: &str,
        paging: &Paging,
        progress: &Progress,
        border: Role,
        theme: &Theme,
    ) {
        let inner = usize::from(area.width.saturating_sub(2));
        let progress = progress.line(inner);
        // the border takes a line a side, the line under the rows one, and progress one more
        let height = usize::from(area.height.saturating_sub(3)).saturating_sub(usize::from(progress.is_some()));
        // they read the grid they are held by, so they are taken out of it for that
        let mut expanded = std::mem::take(&mut self.expanded);
        let mut window = expanded.window(self, inner, height, theme);
        self.formatted += window.formatted;
        // a cursor a scroll left behind is carried along at the edge, and drawn where it is now
        if let Some((row, column)) = window.carried {
            self.move_to(Spot { row, column });
            window = expanded.window(self, inner, height, theme);
        }
        self.expanded = expanded;
        self.height = window.rows;
        window.lines.resize(height, Line::default());
        self.frame(frame, area, title, window.lines, paging, progress, border, theme);
    }

    /// Draw a pane's border and its lines, what there is to say of the rows under them
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `title` - The pane's title
    /// * `lines` - The lines of the rows
    /// * `paging` - Whether more rows will come
    /// * `progress` - How far the scan they come from has got, if there is any
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    #[allow(clippy::too_many_arguments)]
    fn frame(
        &self,
        frame: &mut Frame,
        area: Rect,
        title: &str,
        mut lines: Vec<Line<'static>>,
        paging: &Paging,
        progress: Option<String>,
        border: Role,
        theme: &Theme,
    ) {
        // what a total watched came to before goes under it, on lines that would be empty
        let trail = self.changes.as_ref().map(|changes| changes.trail().lines(&self.columns, usize::from(area.width.saturating_sub(2)), theme));
        if let Some(trail) = trail.filter(|trail| !trail.is_empty()) {
            let height = usize::from(area.height.saturating_sub(3)).saturating_sub(usize::from(progress.is_some()));
            let filled = lines.len();
            while lines.last().is_some_and(|line| line.spans.is_empty()) {
                lines.pop();
            }
            let room = height.saturating_sub(lines.len());
            lines.extend(trail.into_iter().take(room));
            // the line under rows a field a line stays at the pane's foot
            lines.resize(lines.len().max(filled), Line::default());
        }
        lines.push(self.last_line(paging, theme));
        lines.extend(progress.map(|progress| Line::styled(progress, theme.fg(Role::Muted))));
        let block = Block::default()
            .borders(Borders::ALL)
            .title(title.to_owned())
            .border_style(theme.fg(border));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }

    /// The line under the rows: what there is to say of an edit, or else how many rows there are
    ///
    /// # Arguments
    ///
    /// * `paging` - Whether more rows will come
    /// * `theme` - What it is drawn in
    fn last_line(&self, paging: &Paging, theme: &Theme) -> Line<'static> {
        let problem = theme.fg(Role::Error);
        // a cell being edited says what its field takes, and what is wrong with what was typed
        if let Some(editor) = &self.editor {
            return match (editor.typed().problem(), &self.note) {
                // what the last key was refused for goes first, until the next one
                (_, Some(note)) if note.problem => Line::styled(note.text.clone(), problem),
                (Some(why), _) => Line::styled(why.to_owned(), problem),
                (None, _) => Line::styled(editor.describe(), theme.fg(Role::Typed)),
            };
        }
        if let Some(note) = &self.note {
            let style = if note.problem { problem } else { theme.fg(Role::Success) };
            return Line::styled(note.text.clone(), style);
        }
        // the cell under the cursor says why its edit did not land
        let (number, column) = self.cursor();
        if let Some(EditState::Refused(why)) = self.edits.at(number, column).map(Edit::state) {
            return Line::styled(why.clone(), problem);
        }
        // and its row says why it was not deleted
        if let Some(DeleteState::Refused(why)) = self.deletes.at(number) {
            return Line::styled(why.clone(), problem);
        }
        // and with nothing to say of one cell, the edits are counted beside the rows
        let mut line = Line::default();
        // what it is beside another result is what it was put there for
        if let Some(beside) = &self.beside {
            line.push_span(Span::styled(beside.clone(), theme.fg(Role::Differs)));
            line.push_span(Span::styled(BETWEEN, theme.fg(Role::Muted)));
        }
        // a watch whose last run failed shows the rows of one before it
        if let Some(why) = self.changes.as_ref().and_then(Changes::failed) {
            line.push_span(Span::styled(format!("the last run failed, these are from before it: {why}"), problem));
            line.push_span(Span::styled(BETWEEN, theme.fg(Role::Muted)));
        } else if let Some(gone) = self.changes.as_ref().and_then(Changes::gone) {
            line.push_span(Span::styled(gone, changed(theme)));
            line.push_span(Span::styled(BETWEEN, theme.fg(Role::Muted)));
        }
        // what the rows leave out may be what they were asked for
        if let Some(caution) = &self.caution {
            line.push_span(Span::styled(caution.clone(), theme.fg(Role::Warning)));
            line.push_span(Span::styled(BETWEEN, theme.fg(Role::Muted)));
        }
        // and that the order is this screen's goes before all of it, so that no pane is too narrow to say so
        if let Some(sorted) = self.own_sort() {
            let way = if sorted.descending { ", descending" } else { "" };
            let name = &self.columns[sorted.column].name;
            line.push_span(Span::styled(format!("the rows loaded sorted here by {name}{way}"), theme.fg(Role::Warning)));
            line.push_span(Span::styled(BETWEEN, theme.fg(Role::Muted)));
        }
        line.push_span(Span::styled(self.footer(paging), theme.fg(Role::Muted)));
        let (edits, refused) = self.edits.count();
        if edits > 0 {
            let s = if edits == 1 { "" } else { "s" };
            line.push_span(Span::styled(format!(", {edits} edit{s} staged"), theme.fg(Role::Staged)));
        }
        if refused > 0 {
            line.push_span(Span::styled(format!(", {refused} not applied"), problem));
        }
        line
    }

    /// The order the user sorted the rows in, while that is the one they are drawn in
    fn own_sort(&self) -> Option<&Sorted> {
        self.sorted.as_ref().filter(|_| self.side.as_ref().is_none_or(|side| side.order.is_none()))
    }

    /// The line under the rows: how many there have been, and whether more will come, or whether a total is of the
    /// whole table
    ///
    /// # Arguments
    ///
    /// * `paging` - Whether more rows will come
    fn footer(&self, paging: &Paging) -> String {
        // what is said of a total is how much it is of, whatever rows it has
        if self.total {
            let mut footer = match paging {
                Paging::Running => "running total".to_owned(),
                Paging::Whole | Paging::Ended(End::Done | End::Limit) => "final total".to_owned(),
                Paging::Ended(End::Refused(name)) => format!("partial total, refused: {name}"),
                Paging::Cancelled => "partial total, cancelled".to_owned(),
                Paging::Held => "partial total, held as it ran".to_owned(),
            };
            // and of one by group how many there are, and that the largest alone are drawn until it is final
            if let Some(groups) = self.groups {
                let drawn = self.rows.len() as u64;
                let of = if drawn < groups { format!("the largest {} of ", grouped(drawn)) } else { String::new() };
                footer.push_str(&format!(", {of}{}", count(groups, "group")));
            }
            return footer;
        }
        // every row handed out is counted, held or not
        let total = count(self.last(), "row");
        let mut footer = match paging {
            // an answer that came whole says here what it cost, and a scan's pages in a line of their own
            Paging::Whole => match &self.cost {
                Some(cost) => format!("{total}{BETWEEN}{}", cost.said()),
                None => total,
            },
            Paging::Running => format!("{total} so far, more as you move down"),
            Paging::Ended(End::Done) => format!("{total}, everything was read"),
            Paging::Ended(End::Limit) => format!("{total}, its LIMIT was reached"),
            Paging::Ended(End::Refused(name)) => format!("{total}, then refused: {name}"),
            Paging::Cancelled => format!("{total}, then cancelled"),
            Paging::Held => format!("{total}, held with more to read"),
        };
        // and those let go are said, since the first row drawn is no longer the first
        if self.dropped > 0 {
            footer.push_str(&format!(" ({} no longer kept)", count(self.dropped, "earlier row")));
        }
        footer
    }
}

/// The style of what differs between two results
///
/// # Arguments
///
/// * `theme` - What it is drawn in
pub(super) fn differing(theme: &Theme) -> Style {
    theme.fg(Role::Differs).add_modifier(Modifier::BOLD)
}

/// The style of what changed from one run of a watched query to the next
///
/// # Arguments
///
/// * `theme` - What it is drawn in
pub(super) fn changed(theme: &Theme) -> Style {
    theme.fg(Role::Changed).add_modifier(Modifier::BOLD)
}

/// The style of a cell
///
/// # Arguments
///
/// * `kind` - What its value is
/// * `at_cursor` - Whether the cursor is on it
/// * `selected` - Whether it is selected
/// * `theme` - What it is drawn in
pub(super) fn cell_style(kind: CellKind, at_cursor: bool, selected: bool, theme: &Theme) -> Style {
    // the cursor is seen over everything else
    if at_cursor {
        return theme.on(Role::OnCursor, Role::Cursor);
    }
    // a null is set apart from text that reads the same
    let style = match kind {
        CellKind::Null => theme.fg(Role::Null).add_modifier(Modifier::ITALIC),
        CellKind::Number | CellKind::Text => theme.fg(Role::Text),
    };
    // a null's own grey can't be seen on the selection's
    match (selected, kind) {
        (true, CellKind::Null) => theme.behind(style.fg(theme.colour(Role::OnSelection)), Role::Selection),
        (true, _) => theme.behind(style, Role::Selection),
        (false, _) => style,
    }
}

/// The style of a cell with an edit
///
/// # Arguments
///
/// * `edit` - The edit
/// * `at_cursor` - Whether the cursor is on it
/// * `theme` - What it is drawn in
pub(super) fn edit_style(edit: &Edit, at_cursor: bool, theme: &Theme) -> Style {
    // told from a value that was read by its colour, and from one another
    let role = match edit.state() {
        EditState::Staged | EditState::Sending => Role::Staged,
        EditState::Refused(_) => Role::Refused,
    };
    match at_cursor {
        true => theme.on(Role::OnCursor, role),
        false => theme.fg(role).add_modifier(Modifier::BOLD),
    }
}

/// The style of a cell whose row a delete was sent for, over the one it would have
///
/// # Arguments
///
/// * `style` - The style it would have
/// * `delete` - What became of its row's delete, if one was sent
/// * `theme` - What it is drawn in
pub(super) fn delete_style(style: Style, delete: Option<&DeleteState>, theme: &Theme) -> Style {
    match delete {
        None => style,
        // struck through once the row is gone, and never before
        Some(DeleteState::Deleted) => style.add_modifier(Modifier::CROSSED_OUT),
        Some(DeleteState::Sending) => style.add_modifier(Modifier::DIM),
        // the cursor's own colours are kept, since its line says why
        Some(DeleteState::Refused(_)) if style.bg.is_none() => style.fg(theme.colour(Role::Refused)),
        Some(DeleteState::Refused(_)) => style,
    }
}

/// What a value an edit sets is, and the text it is drawn as
///
/// # Arguments
///
/// * `value` - The value
pub(super) fn value_text(value: &Value) -> (CellKind, String) {
    match value {
        Value::Null => (CellKind::Null, "NULL".to_owned()),
        Value::String(text) => (CellKind::Text, text.clone()),
        Value::Number(_) => (CellKind::Number, parser::literal(value)),
        other => (CellKind::Text, parser::literal(other)),
    }
}

/// Draw a value being typed: the part of its text around the cursor, and the cursor
///
/// # Arguments
///
/// * `editor` - The value
/// * `width` - The width it is drawn at
/// * `theme` - What it is drawn in
pub(super) fn draw_editor(editor: &ValueEditor, width: usize, theme: &Theme) -> Vec<Span<'static>> {
    let (text, cursor) = editor.text();
    // text that is no value its field can hold is seen to be none as it is typed
    draw_typed(text, cursor, width, if editor.problem().is_some() { Role::Error } else { Role::Typed }, theme)
}

/// Draw a line of text being typed: the part of it around the cursor, and the cursor
///
/// # Arguments
///
/// * `text` - The text
/// * `cursor` - The cursor's place in it, in bytes
/// * `width` - The width it is drawn at
/// * `role` - What it is drawn as
/// * `theme` - What it is drawn in
pub(super) fn draw_typed(text: &str, cursor: usize, width: usize, role: Role, theme: &Theme) -> Vec<Span<'static>> {
    // the characters either side of the cursor, as they are drawn
    let mut before: String = drawn_chars(&text[..cursor], false).collect();
    let mut after = drawn_chars(&text[cursor..], false);
    let under = after.next().unwrap_or(' ').to_string();
    // what does not fit is let go from the left, so the cursor is always seen
    while before.width() + under.width() > width && !before.is_empty() {
        before.remove(0);
    }
    let mut rest = String::new();
    let mut used = before.width() + under.width();
    for next in after {
        used += next.width().unwrap_or(0);
        if used > width {
            break;
        }
        rest.push(next);
    }
    let rest = pad(rest, width.saturating_sub(before.width() + under.width()), false);
    let typed = theme.fg(role).add_modifier(Modifier::UNDERLINED);
    vec![
        Span::styled(before, typed),
        Span::styled(under, theme.on(Role::OnCursor, role)),
        Span::styled(rest, typed),
    ]
}

/// Read what a value is, and the part of its text to draw
///
/// Returns its kind, its text, and whether that text is the inside of a quoted string, whose escapes
/// are still in it.
///
/// # Arguments
///
/// * `raw` - The value as it arrived
/// * `written` - How its column's values are written
pub(crate) fn read_value(raw: &str, written: Written) -> (CellKind, &str, bool) {
    match written {
        // bare text is never anything but text
        Written::Text => (CellKind::Text, raw, false),
        // an aggregate that folded nothing says so in place of a number
        Written::Number if raw == "NULL" => (CellKind::Null, "NULL", false),
        Written::Number => (CellKind::Number, raw, false),
        Written::Debug => {
            // an option is drawn as the value in it, or as a null
            if raw == "None" {
                return (CellKind::Null, "NULL", false);
            }
            if let Some(inner) = raw.strip_prefix("Some(").and_then(|rest| rest.strip_suffix(')')) {
                return read_value(inner, written);
            }
            // a string is drawn without its quotes
            if let Some(inner) = raw.strip_prefix('"').and_then(|rest| rest.strip_suffix('"')) {
                return (CellKind::Text, inner, true);
            }
            // a number starts as one, so a unit variant is never read as an infinity
            let starts = raw.starts_with(|c: char| c.is_ascii_digit() || c == '-');
            if starts && raw.parse::<f64>().is_ok() {
                return (CellKind::Number, raw, false);
            }
            (CellKind::Text, raw, false)
        }
    }
}

/// The characters a value is drawn as: a quoted string's escapes undone, and every control character
/// as its picture
///
/// # Arguments
///
/// * `text` - The text
/// * `quoted` - Whether it is the inside of a quoted string
pub(crate) fn drawn_chars(text: &str, quoted: bool) -> impl Iterator<Item = char> + '_ {
    let mut chars = text.chars().peekable();
    std::iter::from_fn(move || {
        let next = chars.next()?;
        // undo an escape we know, and leave any other as it was written
        let undone = match (next, chars.peek()) {
            ('\\', Some('"')) if quoted => Some('"'),
            ('\\', Some('\'')) if quoted => Some('\''),
            ('\\', Some('\\')) if quoted => Some('\\'),
            ('\\', Some('n')) if quoted => Some('\n'),
            ('\\', Some('t')) if quoted => Some('\t'),
            ('\\', Some('r')) if quoted => Some('\r'),
            ('\\', Some('0')) if quoted => Some('\0'),
            _ => None,
        };
        // an escape was two characters
        if undone.is_some() {
            chars.next();
        }
        // a control character would move the terminal's cursor, so its picture is drawn
        Some(match undone.unwrap_or(next) {
            control @ '\0'..='\u{1f}' => char::from_u32(0x2400 + control as u32).unwrap_or('?'),
            '\u{7f}'..='\u{9f}' => '\u{2421}',
            other => other,
        })
    })
}

/// How wide a value is drawn, read no further than [`COLUMN_CAP`]
///
/// # Arguments
///
/// * `text` - The text
/// * `quoted` - Whether it is the inside of a quoted string
fn width_of(text: &str, quoted: bool) -> usize {
    let mut width = 0;
    for next in drawn_chars(text, quoted) {
        width += next.width().unwrap_or(0);
        // past the cap it is cut to it, so how far past does not matter
        if width >= COLUMN_CAP {
            return COLUMN_CAP;
        }
    }
    width
}

/// Cut a value to a width, its last character an ellipsis if any of it was left out
///
/// # Arguments
///
/// * `text` - The text
/// * `quoted` - Whether it is the inside of a quoted string
/// * `width` - The width to cut it to
pub(crate) fn cut(text: &str, quoted: bool, width: usize) -> String {
    let mut out = String::new();
    let mut used = 0;
    // how much of it fits with an ellipsis after it, in bytes
    let mut keep = 0;
    for next in drawn_chars(text, quoted) {
        used += next.width().unwrap_or(0);
        if used > width {
            // it does not fit, so go back to where an ellipsis does
            out.truncate(keep);
            out.push('…');
            return out;
        }
        out.push(next);
        if used < width {
            keep = out.len();
        }
    }
    out
}

/// Pad a value to its column's width
///
/// # Arguments
///
/// * `text` - The value, no wider than the column
/// * `width` - The column's width
/// * `right` - Whether it is drawn against the right of its column
pub(crate) fn pad(text: String, width: usize, right: bool) -> String {
    // measured as the terminal will draw it, so the next column starts where it should
    let spare = " ".repeat(width.saturating_sub(text.width()));
    if right { spare + &text } else { text + &spare }
}

/// Format a value as its cell is drawn, cut and padded to its column
///
/// # Arguments
///
/// * `raw` - The value as it arrived
/// * `column` - The column it is in
fn draw_value(raw: &str, column: &Column) -> (CellKind, String) {
    let (kind, text, quoted) = read_value(raw, column.written);
    let text = cut(text, quoted, column.width);
    (kind, pad(text, column.width, kind == CellKind::Number))
}
