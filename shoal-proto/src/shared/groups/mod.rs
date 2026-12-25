//! Counts by group, distinct counts and a field's count, folded on the shards as a scan's aggregate is
//! ([F175](../../../../docs/src/features/grouped-aggregates.md))
//!
//! A page asked for groups reads and filters exactly what an aggregate's page does
//! ([F156](../../../../docs/src/features/shard-aggregates.md)), and folds each kept row into the group its field
//! names, or the fields it names together
//! ([F178](../../../../docs/src/features/group-by-several-fields.md)): the group's rows, the aggregate's terms, and up to [`MAX_GROUP_COLUMNS`] columns, each the rows with a
//! value for a field, its distinct values, or a sketch of them. Its answer's body is the groups it met. A client
//! folds the pages it accepts by key ([`Groups::fold`]), so a group met on many pages is one group. With no field
//! to group by, every row is one group's.
//!
//! # Invariants
//!
//! **A page's groups are bounded and a client's are not.** A page counts what its groups hold
//! ([`Groups::bytes`]) toward its answer bound and ends once they reach it, and its scan goes on from there: no
//! group is dropped, nor pooled with another.
//!
//! **One value is one key**, on every node: a float's zeros are one, and so is every NaN ([`GroupKeyRef::float`]).
//!
//! **A sketch's hash and its registers are the wire's**: a build that changes either cannot fold another's.
//!
//! **A client folds no page's groups the page could not have come to** ([`Groups::from_answer`]).

use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;

use rkyv::{Archive, Deserialize, Serialize};

use super::aggregates::{
    AggregateError, AggregateFields, AggregateKind, AggregateOp, AggregateTerm, Number, TermValue,
    MAX_AGGREGATE_TERMS,
};
use super::traits::ShoalTableSupport;

mod key;
mod sketch;
#[cfg(test)]
mod tests;

pub use key::{
    AsKey, Emptied, Filled, GroupField, GroupKey, GroupKeyRef, GroupKind, Keyed, Probe, SeveralRef, TimeKind,
    Unkeyed,
};
pub use sketch::{Sketch, SKETCH_ERROR, SKETCH_REGISTERS};

/// The most columns one page asks past its terms
pub const MAX_GROUP_COLUMNS: usize = 16;

/// The most fields one page groups its rows by together: as many as an ask's head has room for
/// ([F178](../../../../docs/src/features/group-by-several-fields.md))
pub const MAX_GROUP_FIELDS: usize = 6;

/// The bytes a grouped page's ask takes at the front of its spec, a multiple of sixteen so the spec after it
/// lies as it did: a head of sixteen and four a column
pub const GROUP_ASK_BYTES: usize = 16 + MAX_GROUP_COLUMNS * 4;

/// The version of a grouped page's ask by one field or none, its first byte
const GROUP_ASK_VERSION: u8 = 1;

/// The version of a grouped page's ask by several fields, which a build before F178 refuses by name
///
/// An ask by one field is never written so, and keeps the bytes it had: a node of wire 29 answers it, and a
/// token that carries it is still its scan's.
const GROUP_ASK_SEVERAL: u8 = 2;

/// An ask's flag: the rows are grouped by a field, or by several
const ASK_GROUPED: u8 = 1 << 0;

/// About what a group holds past its key's string, its terms and its columns: its place in the map and its key
///
/// This and the three below are each at least what the same comes to in the answer's body too, so a page that
/// ends by what its groups hold answers with no more than that.
const GROUP_BYTES: u64 = 128;

/// About what one of a group's terms holds
const TERM_BYTES: u64 = 64;

/// About what one of a group's columns holds, empty
const COLUMN_BYTES: u64 = 64;

/// About what one distinct value holds past its string
const VALUE_BYTES: u64 = 48;

/// What a column of a group counts of a field
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum GroupOp {
    /// `COUNT(f)`: the rows that have a value for it
    Counted = 1,
    /// `COUNT(DISTINCT f)`: its distinct values, exactly
    Distinct = 2,
    /// `APPROX_COUNT_DISTINCT(f)`: its distinct values, estimated by a [`Sketch`]
    Approx = 3,
}

/// One column of a group: a count of one field, named by its position in its row
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GroupColumn {
    /// What it counts
    pub op: GroupOp,
    /// The field's position among its row's fields, in the order they were declared
    pub field: u16,
}

/// What a grouped page asks past its filter and its terms: the fields its rows are grouped by, and its columns
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GroupAsk {
    /// The position of each field a row's group is named by, each once and in the order named, or none for one
    /// group of every row
    pub by: Vec<u16>,
    /// The columns, each once
    pub columns: Vec<GroupColumn>,
}

impl GroupAsk {
    /// Write the ask as the section a page carries it in, ahead of its spec
    #[must_use]
    pub fn encode(&self) -> [u8; GROUP_ASK_BYTES] {
        // the head: the version, the flags, the count of columns and the field grouped by, the rest zero
        let mut raw = [0u8; GROUP_ASK_BYTES];
        raw[0] = if self.by.len() > 1 { GROUP_ASK_SEVERAL } else { GROUP_ASK_VERSION };
        // an ask of more columns than a page carries says one more, which is refused as it is read
        let columns = self.columns.len().min(MAX_GROUP_COLUMNS + 1);
        #[allow(clippy::cast_possible_truncation)]
        let count = columns as u8;
        raw[2] = count;
        if !self.by.is_empty() {
            raw[1] = ASK_GROUPED;
        }
        // several fields are counted, and more than a page groups by says one more, refused as it is read
        if self.by.len() > 1 {
            #[allow(clippy::cast_possible_truncation)]
            let fields = self.by.len().min(MAX_GROUP_FIELDS + 1) as u8;
            raw[3] = fields;
        }
        // each field from the head's fourth byte, where one alone always lay
        for (by, slot) in self.by.iter().zip(raw[4..16].chunks_exact_mut(2)) {
            slot.copy_from_slice(&by.to_le_bytes());
        }
        // then each column: its op, a reserved byte and its field
        for (column, slot) in self.columns.iter().zip(raw[16..].chunks_exact_mut(4)) {
            slot[0] = column.op as u8;
            slot[2..4].copy_from_slice(&column.field.to_le_bytes());
        }
        raw
    }

    /// Read an ask from the front of a grouped page's spec
    ///
    /// # Arguments
    ///
    /// * `spec` - The page's spec, the ask first
    ///
    /// # Errors
    ///
    /// Why the page is refused: a section too short, a version, an op or a reserved byte this build does not
    /// read, more columns or fields than a page carries, or one asked twice.
    pub fn read(spec: &[u8]) -> Result<Self, &'static str> {
        let raw = spec.get(..GROUP_ASK_BYTES).ok_or("a grouped page's ask is cut short")?;
        if raw[0] != GROUP_ASK_VERSION && raw[0] != GROUP_ASK_SEVERAL {
            return Err("a grouped page's ask is of a version this node does not read");
        }
        let count = usize::from(raw[2]);
        if count > MAX_GROUP_COLUMNS {
            return Err("a grouped page asks more columns than a page carries");
        }
        let grouped = raw[1] & ASK_GROUPED != 0;
        // how many fields it groups by: several say so, and one or none is the first version's to ask
        let several = raw[0] == GROUP_ASK_SEVERAL;
        let fields = match (several, grouped) {
            (true, true) => usize::from(raw[3]),
            (true, false) => return Err("a grouped page's ask is by several fields and groups by none"),
            (false, grouped) => usize::from(grouped),
        };
        if several && !(2..=MAX_GROUP_FIELDS).contains(&fields) {
            return Err("a grouped page groups by fewer than two fields, or by more than a page groups by");
        }
        // every byte with no meaning is zero, so a later build's field is never read as nothing
        let used = 16 + count * 4;
        if raw[1] & !ASK_GROUPED != 0
            || (!several && raw[3] != 0)
            || raw[4 + fields * 2..16].iter().chain(&raw[used..]).any(|byte| *byte != 0)
        {
            return Err("a grouped page's ask sets a flag or a reserved byte this node does not read");
        }
        let mut by = Vec::with_capacity(fields);
        for slot in raw[4..4 + fields * 2].chunks_exact(2) {
            let field = u16::from_le_bytes([slot[0], slot[1]]);
            // a field twice would count a row's string past what its walk drew for it
            if by.contains(&field) {
                return Err("a grouped page groups by one field twice");
            }
            by.push(field);
        }
        let mut columns = Vec::with_capacity(count);
        for slot in raw[16..used].chunks_exact(4) {
            let op = match slot[0] {
                1 => GroupOp::Counted,
                2 => GroupOp::Distinct,
                3 => GroupOp::Approx,
                _ => return Err("a grouped page's column counts in a way this node does not"),
            };
            if slot[1] != 0 {
                return Err("a grouped page's ask sets a flag or a reserved byte this node does not read");
            }
            let column = GroupColumn {
                op,
                field: u16::from_le_bytes([slot[2], slot[3]]),
            };
            if columns.contains(&column) {
                return Err("a grouped page asks one column twice");
            }
            columns.push(column);
        }
        Ok(GroupAsk { by, columns })
    }

    /// Why a table cannot answer this ask, if it cannot: a field it does not have, or one whose values are no
    /// keys grouped by or counted distinct
    ///
    /// # Arguments
    ///
    /// * `fields` - The table's fields, by position
    #[must_use]
    pub fn refusal(&self, fields: &[GroupFieldInfo]) -> Option<String> {
        // the field at a position whose values are keys
        let keyed = |position: u16, does: &str| match fields.get(usize::from(position)) {
            None => Some(format!("the page {does} the field at position {position}, which this table does not have")),
            Some(field) if field.kind.is_none() => {
                Some(format!("the page {does} '{}', whose type cannot be a group's key", field.name))
            }
            Some(_) => None,
        };
        if let Some(why) = self.by.iter().find_map(|by| keyed(*by, "groups by")) {
            return Some(why);
        }
        self.columns.iter().find_map(|column| match column.op {
            GroupOp::Counted if fields.get(usize::from(column.field)).is_some() => None,
            GroupOp::Counted => Some(format!(
                "the page counts the field at position {}, which this table does not have",
                column.field
            )),
            GroupOp::Distinct | GroupOp::Approx => keyed(column.field, "counts the distinct values of"),
        })
    }

    /// The most a kept row can add to a page's groups past the strings it holds itself, each counted at most
    /// twice: a group of its own, under a value of each field it is grouped by, and a value of each column
    ///
    /// Twice holds only as no field is grouped by twice: a string is then in one key and one distinct value.
    ///
    /// # Arguments
    ///
    /// * `terms` - How many terms the page asks
    #[must_use]
    pub fn most_a_row(&self, terms: usize) -> u64 {
        GROUP_BYTES + self.parts_bytes() + terms as u64 * TERM_BYTES + self.columns.len() as u64 * (COLUMN_BYTES + VALUE_BYTES)
    }

    /// About what the values of a key of several fields hold past their strings; none for a key of one, which its
    /// group's own bytes count
    fn parts_bytes(&self) -> u64 {
        if self.by.len() > 1 {
            self.by.len() as u64 * VALUE_BYTES
        } else {
            0
        }
    }
}

/// What a scan may ask of one field of a table, in the order its fields were declared
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupFieldInfo {
    /// The field's name
    pub name: &'static str,
    /// What kind of key its values are, none for a type whose values are no keys
    pub kind: Option<GroupKind>,
    /// Whether a row may have no value for it, which a scan may test
    /// ([F180](../../../../docs/src/features/null-tests.md))
    pub optional: bool,
}

/// What a node judges and sizes a table's grouped pages by
#[derive(Debug, Clone, Copy, Default)]
pub struct GroupTable {
    /// The table's fields, by position
    pub fields: &'static [GroupFieldInfo],
    /// The least a row of it takes archived, its strings and vectors apart
    pub row_bytes: usize,
}

impl GroupTable {
    /// A table's, by its row's type
    #[must_use]
    pub fn of<R: ShoalTableSupport>() -> Self {
        GroupTable {
            fields: R::group_fields(),
            row_bytes: size_of::<R::Archived>(),
        }
    }
}

/// Every field of a table by name, which the derive generates as `{Row}Group`: what a scan is grouped by, and
/// what it counts
pub trait GroupFields: Copy + std::fmt::Debug + PartialEq + Send + Sync + 'static {
    /// The field's position among its row's fields, in the order they were declared
    fn position(self) -> u16;

    /// The field's name
    fn name(self) -> &'static str;

    /// The field of a name
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    fn from_name(name: &str) -> Option<Self>;
}

/// The fields of a row no scan names one of
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoGroups {}

impl GroupFields for NoGroups {
    /// No field has a position
    fn position(self) -> u16 {
        match self {}
    }

    /// No field has a name
    fn name(self) -> &'static str {
        match self {}
    }

    /// No name is one
    ///
    /// # Arguments
    ///
    /// * `_name` - The name
    fn from_name(_name: &str) -> Option<Self> {
        None
    }
}

/// What a scan by group asks: the fields its rows are grouped by, and what is counted and folded of each group
///
/// ```
/// use shoal_proto::shared::aggregates::NoAggregates;
/// use shoal_proto::shared::groups::{Grouped, NoGroups};
///
/// // a count of every row, in one group, of a table with no field to name
/// let asked = Grouped::<NoAggregates, NoGroups>::new();
/// assert!(asked.check().is_ok());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grouped<A, G> {
    /// The fields grouped by, and the columns
    ask: GroupAsk,
    /// The terms, each once, in the order asked
    terms: Vec<AggregateTerm>,
    /// Whether more fields, terms or columns were asked than a page carries
    overfull: bool,
    /// The table's fields the terms, and the groups and columns, name
    fields: PhantomData<(A, G)>,
}

impl<A: AggregateFields, G: GroupFields> Grouped<A, G> {
    /// A count of the rows a scan keeps, in one group, and nothing else yet
    #[must_use]
    pub fn new() -> Self {
        Grouped {
            ask: GroupAsk::default(),
            terms: Vec::new(),
            overfull: false,
            fields: PhantomData,
        }
    }

    /// Group the rows by a field's value, an optional field's empty rows a group of their own
    ///
    /// Asked again of another field, the rows are grouped by the values of both together, up to
    /// [`MAX_GROUP_FIELDS`], and a group's key is a [`GroupKey::Several`] of them in the order they were asked
    /// ([F178](../../../../docs/src/features/group-by-several-fields.md)). A field asked twice is asked once.
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn by(mut self, field: G) -> Self {
        let position = field.position();
        if !self.ask.by.contains(&position) {
            if self.ask.by.len() < MAX_GROUP_FIELDS {
                self.ask.by.push(position);
            } else {
                self.overfull = true;
            }
        }
        self
    }

    /// Ask a column, once however often it is asked
    ///
    /// # Arguments
    ///
    /// * `op` - What it counts
    /// * `field` - The field it is of
    fn column(mut self, op: GroupOp, field: G) -> Self {
        let column = GroupColumn {
            op,
            field: field.position(),
        };
        if !self.ask.columns.contains(&column) {
            if self.ask.columns.len() < MAX_GROUP_COLUMNS {
                self.ask.columns.push(column);
            } else {
                self.overfull = true;
            }
        }
        self
    }

    /// Ask how many rows have a value for a field, and so how many have none
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn count_of(self, field: G) -> Self {
        self.column(GroupOp::Counted, field)
    }

    /// Ask how many distinct values a field has, exactly: every one of them crosses to the client, which holds
    /// them all
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn distinct(self, field: G) -> Self {
        self.column(GroupOp::Distinct, field)
    }

    /// Ask an estimate of how many distinct values a field has, within [`SKETCH_ERROR`] of a standard error, in
    /// at most 16 KiB a group
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn approx_distinct(self, field: G) -> Self {
        self.column(GroupOp::Approx, field)
    }

    /// Ask a term, once however often it is asked
    ///
    /// # Arguments
    ///
    /// * `op` - The term's op
    /// * `field` - The field it is over
    fn with(mut self, op: AggregateOp, field: A) -> Self {
        let term = AggregateTerm {
            op,
            field: field.position(),
        };
        if !self.terms.contains(&term) {
            if self.terms.len() < MAX_AGGREGATE_TERMS {
                self.terms.push(term);
            } else {
                self.overfull = true;
            }
        }
        self
    }

    /// Ask the sum of a field's values in each group
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn sum(self, field: A) -> Self {
        self.with(AggregateOp::Sum, field)
    }

    /// Ask the least of a field's values in each group
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn min(self, field: A) -> Self {
        self.with(AggregateOp::Min, field)
    }

    /// Ask the greatest of a field's values in each group
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn max(self, field: A) -> Self {
        self.with(AggregateOp::Max, field)
    }

    /// Ask the average of a field's values in each group: its sum's term, read with [`Group::average`]
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn avg(self, field: A) -> Self {
        self.with(AggregateOp::Sum, field)
    }

    /// The fields grouped by, and the columns
    #[must_use]
    pub fn ask(&self) -> &GroupAsk {
        &self.ask
    }

    /// The terms asked, each once, in the order asked
    #[must_use]
    pub fn terms(&self) -> &[AggregateTerm] {
        &self.terms
    }

    /// Whether a page can carry what was asked
    ///
    /// # Errors
    ///
    /// More terms than [`MAX_AGGREGATE_TERMS`], more columns than [`MAX_GROUP_COLUMNS`], or more fields to group by
    /// than [`MAX_GROUP_FIELDS`].
    pub fn check(&self) -> Result<(), &'static str> {
        if self.overfull {
            return Err("a scan by group asks more fields, terms or columns than a page carries");
        }
        Ok(())
    }
}

impl<A: AggregateFields, G: GroupFields> Default for Grouped<A, G> {
    /// A count of the rows a scan keeps, in one group
    fn default() -> Self {
        Grouped::new()
    }
}

/// What one column of a group came to
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnValue {
    /// The rows that had a value for its field
    Counted(u64),
    /// Its field's distinct values
    Distinct(HashSet<GroupKey>),
    /// A sketch of its field's distinct values
    Approx(Sketch),
}

impl ColumnValue {
    /// A column of no row yet
    ///
    /// # Arguments
    ///
    /// * `op` - What it counts
    fn empty(op: GroupOp) -> Self {
        match op {
            GroupOp::Counted => ColumnValue::Counted(0),
            GroupOp::Distinct => ColumnValue::Distinct(HashSet::new()),
            GroupOp::Approx => ColumnValue::Approx(Sketch::default()),
        }
    }

    /// What the column counts: the rows, the distinct values, or their estimate
    #[must_use]
    pub fn count(&self) -> u64 {
        match self {
            ColumnValue::Counted(rows) => *rows,
            ColumnValue::Distinct(values) => values.len() as u64,
            ColumnValue::Approx(sketch) => sketch.estimate(),
        }
    }
}

/// What one group's rows came to
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Group {
    /// The rows in it
    pub rows: u64,
    /// Each term's value over them, in the order asked
    pub values: Vec<TermValue>,
    /// Each column's, in the order asked
    pub columns: Vec<ColumnValue>,
}

impl Group {
    /// A group of no row yet
    ///
    /// # Arguments
    ///
    /// * `ask` - Its columns
    /// * `terms` - Its terms
    #[must_use]
    pub fn empty(ask: &GroupAsk, terms: &[AggregateTerm]) -> Self {
        Group {
            rows: 0,
            values: vec![TermValue::default(); terms.len()],
            columns: ask.columns.iter().map(|column| ColumnValue::empty(column.op)).collect(),
        }
    }

    /// The average of a term's field over the rows that had a value, for a term that is a sum
    ///
    /// # Arguments
    ///
    /// * `term` - The term's place among those asked
    #[must_use]
    pub fn average(&self, term: usize) -> Option<f64> {
        let value = self.values.get(term)?;
        // the count is a float's to divide by, rounding and all
        #[allow(clippy::cast_precision_loss)]
        value.value.map(|sum| sum.as_f64() / value.counted as f64)
    }
}

/// One group as a page's answer carries it
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub struct GroupEntry {
    /// The group's key, a value of each field for a page that groups by several, and no value for the one group of a
    /// page that names none
    pub key: GroupKey,
    /// The rows in it, at least one
    pub rows: u64,
    /// Each term's value, in the order its page asked
    pub values: Vec<TermValue>,
    /// Each column's, in the order its page asked
    pub columns: Vec<ColumnEntry>,
}

/// One column of a group as a page's answer carries it
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub enum ColumnEntry {
    /// The rows that had a value for its field
    Counted(u64),
    /// Its field's distinct values, each once
    Distinct(Vec<GroupKey>),
    /// A sketch of its field's distinct values
    Approx(Sketch),
}

/// Where a kept row's fields are read from, by position, as its page folds it
pub trait GroupRow {
    /// The row's value for a field as a key, or an error for a field whose values are none
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position
    ///
    /// # Errors
    ///
    /// A position of no field, or of one whose values are no keys.
    fn key(&self, position: u16) -> Result<GroupKeyRef<'_>, AggregateError>;

    /// Whether the row has a value for a field
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position
    ///
    /// # Errors
    ///
    /// A position of no field.
    fn is_filled(&self, position: u16) -> Result<bool, AggregateError>;

    /// The row's number for a field that aggregates, none for an option's empty row
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position
    ///
    /// # Errors
    ///
    /// A position that does not aggregate.
    fn number(&self, position: u16) -> Result<Option<Number>, AggregateError>;
}

/// The groups some pages met, and what each came to
///
/// A node answers one a page, and a client folds the ones it accepts into its total, which is one too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Groups {
    /// The fields grouped by, and the columns of each group
    ask: GroupAsk,
    /// The terms of each group, in the order asked
    terms: Vec<AggregateTerm>,
    /// Each group by its key
    groups: HashMap<GroupKey, Group>,
    /// The rows in all of them
    rows: u64,
    /// About the bytes they hold
    bytes: u64,
}

impl Groups {
    /// No group yet
    ///
    /// # Arguments
    ///
    /// * `ask` - The fields to group by, and the columns of each group
    /// * `terms` - The terms of each group
    #[must_use]
    pub fn empty(ask: &GroupAsk, terms: &[AggregateTerm]) -> Self {
        Groups {
            ask: ask.clone(),
            terms: terms.to_vec(),
            groups: HashMap::new(),
            rows: 0,
            bytes: 0,
        }
    }

    /// The fields grouped by, and the columns of each group
    #[must_use]
    pub fn ask(&self) -> &GroupAsk {
        &self.ask
    }

    /// The terms of each group, in the order asked
    #[must_use]
    pub fn terms(&self) -> &[AggregateTerm] {
        &self.terms
    }

    /// The rows in every group
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// About the bytes the groups hold as a page folds rows into them, which its answer bound counts
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// How many groups there are
    #[must_use]
    pub fn len(&self) -> usize {
        self.groups.len()
    }

    /// Whether no row was met
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// The group of a key, if a row of it was met
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn get(&self, key: &GroupKey) -> Option<&Group> {
        self.groups.get(key)
    }

    /// Every group, in no order
    pub fn iter(&self) -> impl Iterator<Item = (&GroupKey, &Group)> {
        self.groups.iter()
    }

    /// The largest groups by their rows, largest first, those of one size in their keys' order
    ///
    /// # Arguments
    ///
    /// * `most` - The most to return, none for every one
    #[must_use]
    pub fn largest(&self, most: Option<usize>) -> Vec<(&GroupKey, &Group)> {
        let order = |one: &(&GroupKey, &Group), two: &(&GroupKey, &Group)| {
            two.1.rows.cmp(&one.1.rows).then_with(|| one.0.cmp(two.0))
        };
        let mut groups: Vec<_> = self.groups.iter().collect();
        // only those asked for are put in order, so the first few of many cost one pass
        if let Some(most) = most.filter(|most| *most < groups.len()) {
            if most > 0 {
                groups.select_nth_unstable_by(most - 1, order);
            }
            groups.truncate(most);
        }
        groups.sort_unstable_by(order);
        groups
    }

    /// Fold one kept row into its group
    ///
    /// # Arguments
    ///
    /// * `row` - The row's fields
    ///
    /// # Errors
    ///
    /// A field the table cannot answer for, a value of another kind than its term's so far, or an integer sum
    /// past 128 bits.
    pub fn add_row(&mut self, row: &impl GroupRow) -> Result<(), AggregateError> {
        // with no field to group by, every row is one group's; with several, their values lie side by side here,
        // each borrowed from the row
        let mut parts = [GroupKeyRef::Null; MAX_GROUP_FIELDS];
        let key = match self.ask.by.as_slice() {
            [] => GroupKeyRef::Null,
            [by] => row.key(*by)?,
            several => {
                let parts = parts
                    .get_mut(..several.len())
                    .ok_or(AggregateError::Mismatch("a page groups by more fields than a page can"))?;
                for (by, part) in several.iter().zip(parts.iter_mut()) {
                    *part = row.key(*by)?;
                }
                GroupKeyRef::several(parts)
            }
        };
        // a group not met before is the only one whose key is copied out of its row
        if !self.groups.contains_key(&key as &dyn AsKey) {
            let group = Group::empty(&self.ask, &self.terms);
            self.bytes += GROUP_BYTES
                + self.ask.parts_bytes()
                + key.heap()
                + self.terms.len() as u64 * TERM_BYTES
                + self.ask.columns.len() as u64 * COLUMN_BYTES;
            self.groups.insert(key.to_key(), group);
        }
        let Some(group) = self.groups.get_mut(&key as &dyn AsKey) else {
            return Err(AggregateError::Mismatch("a group was lost as its row was folded"));
        };
        group.rows += 1;
        self.rows += 1;
        // each term's number, as an aggregate folds it
        for (term, value) in self.terms.iter().zip(&mut group.values) {
            if let Some(number) = row.number(term.field)? {
                value.add(term.op, number)?;
            }
        }
        // and each column's field, whose empty rows none of them count
        for (column, value) in self.ask.columns.iter().zip(&mut group.columns) {
            match value {
                ColumnValue::Counted(rows) => *rows += u64::from(row.is_filled(column.field)?),
                ColumnValue::Distinct(values) => {
                    let found = row.key(column.field)?;
                    if !found.is_null() && !values.contains(&found as &dyn AsKey) {
                        self.bytes += VALUE_BYTES + found.heap();
                        values.insert(found.to_key());
                    }
                }
                ColumnValue::Approx(sketch) => {
                    let found = row.key(column.field)?;
                    if !found.is_null() {
                        self.bytes += sketch.add(found.sketch_hash());
                    }
                }
            }
        }
        Ok(())
    }

    /// Fold another page's groups into these: a group both met is one, its rows summed, its terms folded, its
    /// distinct values united and its sketches folded
    ///
    /// # Arguments
    ///
    /// * `other` - The other page's groups
    ///
    /// # Errors
    ///
    /// Groups of another ask, an integer sum past 128 bits, or values of two kinds.
    pub fn fold(&mut self, other: Groups) -> Result<(), AggregateError> {
        if self.ask != other.ask || self.terms != other.terms {
            return Err(AggregateError::Mismatch("the groups are of another ask"));
        }
        self.rows = self.rows.checked_add(other.rows).ok_or(AggregateError::Overflow)?;
        self.bytes = self.bytes.saturating_add(other.bytes);
        for (key, theirs) in other.groups {
            let Some(group) = self.groups.get_mut(&key) else {
                // a group only the other met is taken whole
                self.groups.insert(key, theirs);
                continue;
            };
            group.rows = group.rows.checked_add(theirs.rows).ok_or(AggregateError::Overflow)?;
            for ((term, value), their) in self.terms.iter().zip(&mut group.values).zip(&theirs.values) {
                value.fold(term.op, their)?;
            }
            for (column, their) in group.columns.iter_mut().zip(theirs.columns) {
                match (column, their) {
                    (ColumnValue::Counted(rows), ColumnValue::Counted(more)) => {
                        *rows = rows.checked_add(more).ok_or(AggregateError::Overflow)?;
                    }
                    (ColumnValue::Distinct(values), ColumnValue::Distinct(more)) => values.extend(more),
                    (ColumnValue::Approx(sketch), ColumnValue::Approx(more)) => sketch.fold(more),
                    _ => return Err(AggregateError::Mismatch("a group's columns are of two kinds")),
                }
            }
        }
        Ok(())
    }

    /// Every group as an answer carries it, in no order
    pub fn into_entries(self) -> impl Iterator<Item = GroupEntry> {
        self.groups.into_iter().map(|(key, group)| GroupEntry {
            key,
            rows: group.rows,
            values: group.values,
            columns: group
                .columns
                .into_iter()
                .map(|column| match column {
                    ColumnValue::Counted(rows) => ColumnEntry::Counted(rows),
                    ColumnValue::Distinct(values) => ColumnEntry::Distinct(values.into_iter().collect()),
                    ColumnValue::Approx(sketch) => ColumnEntry::Approx(sketch),
                })
                .collect(),
        })
    }

    /// The groups a node answered a page with, once they are judged to be ones the page could have come to
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows the page kept, its answer's `rows_out`
    /// * `ask` - What the page asked
    /// * `terms` - The terms it asked
    /// * `entries` - The groups its answer's body carried
    /// * `fields` - The table's fields, by position
    /// * `kind_of` - The kind of number the field at a position is, if it aggregates
    ///
    /// # Errors
    ///
    /// What about the answer no page could have come to.
    pub fn from_answer(
        rows: u32,
        ask: &GroupAsk,
        terms: &[AggregateTerm],
        entries: Vec<GroupEntry>,
        fields: &[GroupFieldInfo],
        kind_of: impl Fn(u16) -> Option<AggregateKind>,
    ) -> Result<Self, &'static str> {
        let kind_at = |position: u16| fields.get(usize::from(position)).and_then(|field| field.kind);
        let mut groups = Groups::empty(ask, terms);
        groups.groups.reserve(entries.len());
        for entry in entries {
            // its key is one its field could have, a value of each for several, or the one group's
            let is_of = |by: u16, key: &GroupKey| kind_at(by).is_some_and(|kind| key.is_of(kind));
            let named = match (ask.by.as_slice(), &entry.key) {
                ([], key) => key.is_null(),
                ([by], key) => is_of(*by, key),
                (several, GroupKey::Several(parts)) => {
                    parts.len() == several.len() && several.iter().zip(parts).all(|(by, part)| is_of(*by, part))
                }
                _ => false,
            };
            if !named {
                return Err("a group's key is no value of the field its page groups by");
            }
            if entry.rows == 0 {
                return Err("a group holds no row");
            }
            // its terms as an aggregate's are judged, over its own rows
            if entry.values.len() != terms.len() || entry.columns.len() != ask.columns.len() {
                return Err("a group holds another number of terms or columns than its page asked");
            }
            for (term, value) in terms.iter().zip(&entry.values) {
                let kind = kind_of(term.field).ok_or("a grouped page named a field that does not aggregate")?;
                value.judge(term.op, kind, entry.rows)?;
            }
            let mut columns = Vec::with_capacity(entry.columns.len());
            for (column, value) in ask.columns.iter().zip(entry.columns) {
                columns.push(match (column.op, value) {
                    (GroupOp::Counted, ColumnEntry::Counted(counted)) => {
                        if counted > entry.rows {
                            return Err("a group counts more rows with a value than it holds");
                        }
                        ColumnValue::Counted(counted)
                    }
                    (GroupOp::Distinct, ColumnEntry::Distinct(found)) => {
                        let many = found.len();
                        if many as u64 > entry.rows {
                            return Err("a group holds more distinct values than rows");
                        }
                        let kind = kind_at(column.field).ok_or("a grouped page counted a field that is no key")?;
                        if found.iter().any(|key| key.is_null() || !key.is_of(kind)) {
                            return Err("a group's distinct value is no value of its field");
                        }
                        let found: HashSet<GroupKey> = found.into_iter().collect();
                        if found.len() != many {
                            return Err("a group names one distinct value twice");
                        }
                        ColumnValue::Distinct(found)
                    }
                    (GroupOp::Approx, ColumnEntry::Approx(sketch)) => {
                        sketch.judge()?;
                        ColumnValue::Approx(sketch)
                    }
                    _ => return Err("a group's column is not what its page asked"),
                });
            }
            groups.rows = groups.rows.checked_add(entry.rows).ok_or("a page's groups hold more rows than can be")?;
            let group = Group {
                rows: entry.rows,
                values: entry.values,
                columns,
            };
            if groups.groups.insert(entry.key, group).is_some() {
                return Err("a page's answer names one group twice");
            }
        }
        if groups.rows != u64::from(rows) {
            return Err("a page's groups do not hold exactly the rows it kept");
        }
        Ok(groups)
    }
}
