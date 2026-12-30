//! Parses SHQL statements from a string in shoal
//!
//! SHQL — Shoal Query Language — is a deliberately small SQL-like language. It exists so that a
//! human can type a statement into `shoalctl` rather than building one out of the generated `*Get`,
//! `*Update` and `*Delete` structs. It is not a general query language. What follows is its reads;
//! its writes are [`ParsedWrite`]'s, whose grammar is in `parser/write.rs`.
//!
//! # Grammar
//!
//! ```text
//! query      := ws "SELECT" ws1 projection ws1 "FROM" ws1 identifier where [ws limit] [ws ";"] ws eof
//! projection := "*" | identifier
//! where      := ws1 "WHERE" ws1 condition { ws "AND" ws1 condition }
//! condition  := comparison { ws "OR" ws1 comparison }
//! comparison := identifier ws ( "=" ws value
//!                             | "IN" ws "(" ws value { ws "," ws value } ws ")"
//!                             | range_op ws value
//!                             | "IS" ws1 [ "NOT" ws1 ] "NULL" )
//! range_op   := ">=" | "<=" | ">" | "<"
//! limit      := "LIMIT" ws1 digits
//! value      := string | float | integer | nonfinite | boolean | null | list | map
//! list       := "[" ws [ value { ws "," ws value } ] ws "]"
//! map        := "{" ws [ string ws ":" ws value { ws "," ws string ws ":" ws value } ] ws "}"
//! string     := "'" { any character except "'" | "''" } "'"
//! float      := ["-" | "+"] digits ( "." digits [exponent] | exponent )
//! exponent   := ("e" | "E") ["-" | "+"] digits
//! integer    := ["-" | "+"] digits
//! nonfinite  := ["-" | "+"] ( "inf" | "infinity" ) | "nan"
//! boolean    := "true" | "false"
//! null       := "null"
//! identifier := xid_start { xid_continue }
//! ```
//!
//! `IS NULL` and `IS NOT NULL` ask whether a row has a value for a field, whichever it is. Only a `SCAN` and its
//! aggregates take one, of any optional field
//! ([F196](../../../../docs/src/features/null-tests.md)), and binding refuses a `SELECT`'s by name.
//!
//! Keywords and the `true`/`false`/`null`/`inf`/`infinity`/`nan` literals are case-insensitive. Identifiers are not —
//! the name after `FROM` is matched against the table's Rust struct name.
//!
//! A string literal writes a quote inside it twice, as SQL does: `'it''s'` is the value `it's`.
//! There is no backslash escape, so a backslash is an ordinary character.
//!
//! Identifiers follow the same rules as Rust identifiers, which is to say [Unicode Standard
//! Annex #31](https://www.unicode.org/reports/tr31/): they start with an `XID_Start` character
//! or an underscore and continue with `XID_Continue` characters. Table and field names in a
//! query are Rust identifiers, so anything Rust accepts must parse here too.
//!
//! # Parsing a query
//!
//! ```
//! use shoal_proto::shared::queries::parser::ParsedSelect;
//!
//! let parsed = ParsedSelect::new("SELECT * FROM Movie WHERE id = 550 LIMIT 10")?;
//!
//! assert_eq!(parsed.table_name, "Movie");
//! assert_eq!(parsed.conditions.len(), 1);
//! assert_eq!(parsed.conditions[0].field, "id");
//! assert_eq!(parsed.limit, Some(10));
//! # Ok::<(), shoal_proto::client::ShqlParseError>(())
//! ```
//!
//! # Choosing between values
//!
//! A field can be given several values at once with `IN`, which for a partition key means
//! reading every one of those partitions:
//!
//! ```
//! use shoal_proto::shared::queries::parser::ParsedSelect;
//!
//! let parsed = ParsedSelect::new("SELECT * FROM Movie WHERE id IN (550, 551)")?;
//!
//! assert_eq!(parsed.conditions.len(), 1);
//! assert_eq!(parsed.conditions[0].values().count(), 2);
//! # Ok::<(), shoal_proto::client::ShqlParseError>(())
//! ```
//!
//! `OR` is spelled differently and means the same thing, so it folds into the same clause:
//!
//! ```
//! use shoal_proto::shared::queries::parser::ParsedSelect;
//!
//! let with_or = ParsedSelect::new("SELECT * FROM Movie WHERE id = 550 OR id = 551")?;
//! let with_in = ParsedSelect::new("SELECT * FROM Movie WHERE id IN (550, 551)")?;
//!
//! assert_eq!(with_or.conditions.len(), with_in.conditions.len());
//! assert_eq!(
//!     with_or.conditions[0].values().count(),
//!     with_in.conditions[0].values().count(),
//! );
//! # Ok::<(), shoal_proto::client::ShqlParseError>(())
//! ```
//!
//! # Bounding a field
//!
//! A field can be bounded instead of matched, with `<`, `<=`, `>`, or `>=`. Binding refuses
//! this on anything but a sort key, since a partition is located by its exact key and a filter
//! is a membership test - but the grammar itself does not know about roles:
//!
//! ```
//! use shoal_proto::shared::queries::parser::ParsedSelect;
//!
//! let parsed = ParsedSelect::new("SELECT * FROM Review WHERE movie = 550 AND reviewer > 'a'")?;
//!
//! let range = parsed.conditions[1].as_range().expect("reviewer is bounded");
//! assert!(!range.lower.as_ref().expect("a lower bound").inclusive);
//! assert!(range.upper.is_none());
//! # Ok::<(), shoal_proto::client::ShqlParseError>(())
//! ```
//!
//! **A range is the one shape where `AND` may name a field twice.** The two comparisons bound
//! opposite ends and are folded into a single clause, so everything downstream still sees one
//! clause per field:
//!
//! ```
//! use shoal_proto::shared::queries::parser::ParsedSelect;
//!
//! let parsed = ParsedSelect::new(
//!     "SELECT * FROM Review WHERE movie = 550 AND reviewer >= 'a' AND reviewer < 'm'",
//! )?;
//!
//! assert_eq!(parsed.conditions.len(), 2);
//! let range = parsed.conditions[1].as_range().expect("reviewer is bounded");
//! assert!(range.lower.as_ref().expect("a lower bound").inclusive);
//! assert!(!range.upper.as_ref().expect("an upper bound").inclusive);
//! # Ok::<(), shoal_proto::client::ShqlParseError>(())
//! ```
//!
//! Keywords are case-insensitive and the trailing semicolon is optional, so this is the same
//! query:
//!
//! ```
//! use shoal_proto::shared::queries::parser::ParsedSelect;
//!
//! let parsed = ParsedSelect::new("select * from Movie where id = 550 limit 10;")?;
//!
//! assert_eq!(parsed.table_name, "Movie");
//! assert_eq!(parsed.limit, Some(10));
//! # Ok::<(), shoal_proto::client::ShqlParseError>(())
//! ```
//!
//! Conditions on different fields are joined with `AND` and kept in the order they were
//! written:
//!
//! ```
//! use shoal_proto::shared::queries::parser::ParsedSelect;
//!
//! let parsed = ParsedSelect::new("SELECT * FROM Movie WHERE id = 550 AND title = 'Alien'")?;
//!
//! let fields: Vec<&str> = parsed.conditions.iter().map(|c| c.field.as_str()).collect();
//! assert_eq!(fields, vec!["id", "title"]);
//! # Ok::<(), shoal_proto::client::ShqlParseError>(())
//! ```
//!
//! # Two stages
//!
//! [`ParsedSelect::new`] handles syntax only and knows nothing about any schema — it produces
//! field names paired with [`Literal`]s. Binding those to a concrete table
//! (checking the field exists, that the literal fits the field's type, and sorting conditions
//! into partition keys, sort keys, and filters) happens in the `QuerySupport::parse` impl
//! generated per database by `shoal-derive`.
//!
//! Each [`WhereValue`] carries the byte offsets of its literal in the original query, and each
//! [`WhereClause`] the offsets of its field name, so that errors raised during either stage can
//! point at whatever was written wrong.
//!
//! # What is not supported
//!
//! - A projection is a **named type**, not a column list. `SELECT *` asks for whole rows and
//!   `SELECT MovieSummary` asks for one of the projections that table declared. There is no
//!   `SELECT title, year`, because the rows come back as an archive of a concrete type and an
//!   arbitrary column list has no type to be.
//! - `=`, `IN`, and the range operators `<`, `<=`, `>`, `>=`. No `!=`, `LIKE`, or `BETWEEN`.
//! - A range is only bindable on a **sort key**. Ranges on a partition key or a filter parse
//!   and are then refused during binding, because a partition is located by its exact key and
//!   a filter is a membership test.
//! - `OR` only joins conditions on the same field, where it means the same thing as `IN`, and
//!   it cannot join a range at all. A partition key cannot be `OR`'d with a filter, because the
//!   only access path is by partition key and there is no scan to answer the other side with.
//!   There are no parentheses.
//! - A field cannot be constrained twice by `AND` unless the two conditions bound opposite ends
//!   of one range. Two values for one field are a union, not an intersection, so that has to be
//!   written with `IN` to say what it means.
//! - No `ORDER BY` or `JOIN`, and no aggregates in a `SELECT`: a [`ParsedScan`] takes them, with a
//!   `GROUP BY` of up to six fields.
//! - A write names one row: [`ParsedWrite`]'s `UPDATE` and `DELETE` take a whole key and no other
//!   condition, and an `INSERT` takes one row.
//! - A `WHERE` clause is mandatory, and it must constrain a partition key.
//! - A string literal's only escape is a quote written twice.
//! - A float needs digits on both sides of its point: `.5` and `5.` are refused, each with the float it is offered instead.

use std::any;
use winnow::ascii::{digit1, multispace0, multispace1};
use winnow::combinator::{alt, opt};
use winnow::prelude::*;
use winnow::token::{take_till, take_while};

use crate::client::{ShqlFix, ShqlParseError};
use crate::shared::levels::LatencyLevel;
use crate::shared::groups::MAX_GROUP_FIELDS;
use crate::shared::traits::TableSchemaSupport;

mod complete;
mod debug;
mod fix;
#[cfg(feature = "shql-complete")]
mod hint;
mod literal;
#[cfg(feature = "shql-complete")]
mod paint;
mod show;
mod write;

#[cfg(test)]
mod tests;

pub use complete::{analyze, CompletionContext, Expecting, ExpectingScan, ExpectingShow, ExpectingWrite, OrderClause};
pub use debug::{read_debug, read_typed, shown_value};
pub use fix::{
    aggregated_field, nearest, offer_scan, refused_projection, refused_scan_table, rename, rename_column, rename_field, rename_table,
};
pub use literal::{nonfinite, Literal};
pub use show::{is_show, read_time, ParsedShow, ShowBy};

pub use write::{
    check_delete, check_insert, check_update, fits_filter, is_write, literal, parse_literal,
    read_condition_field, read_field, read_set_field,
    BoundWrite, ParsedDelete, ParsedInsert, ParsedUpdate, ParsedWrite, Span, WriteError, WriteField, WriteTable,
    LITERAL_NESTING_CAP,
};

#[cfg(feature = "shql-complete")]
pub use complete::{suggest, Completions, Suggestion, SuggestionKind};
#[cfg(feature = "shql-complete")]
pub use hint::{schema_hint, HintField, Need, SchemaHint};
#[cfg(feature = "shql-complete")]
pub use paint::{paint, Paint, Painted, KEYWORDS};

/// One literal in a where clause, and the span it occupied in the query
#[derive(Debug, Clone)]
pub struct WhereValue {
    /// The value to check against when performing this query
    pub value: Literal,
    /// The start position of this value in the original query string
    pub start: usize,
    /// The end position of this value in the original query string
    pub end: usize,
}

/// One end of a range, and whether it includes the value it names
#[derive(Debug, Clone)]
pub struct WhereBound {
    /// The value this end of the range is bounded at
    pub value: WhereValue,
    /// Whether this end includes the value it names, so `>=` rather than `>`
    pub inclusive: bool,
}

/// The bounds a range clause puts on its field
///
/// A comparison names one end, so `title > 'a'` bounds only the lower one. Both ends are set
/// when two comparisons on the same field are joined by `AND`, which is the one shape where a
/// field may be named twice.
#[derive(Debug, Clone, Default)]
pub struct WhereRange {
    /// The lower bound this field was given, from `>` or `>=`
    pub lower: Option<WhereBound>,
    /// The upper bound this field was given, from `<` or `<=`
    pub upper: Option<WhereBound>,
}

/// What a where clause constrains its field to
///
/// The two arms are different questions and are answered by different access paths, so every
/// consumer of a clause has to say which of them it can take. That is the point of the enum:
/// a range on a partition key or on a filter has no meaning, and this makes each of those a
/// place that has to decide rather than a case that falls through.
#[derive(Debug, Clone)]
pub enum WhereConstraint {
    /// One of a set of values, from `=`, from `IN`, or from an `OR` of the same field
    Values(Vec<WhereValue>),
    /// A range of values, from `<`, `<=`, `>`, or `>=`
    Range(WhereRange),
    /// Whether the field has a value at all, from `IS NULL` or `IS NOT NULL`
    /// ([F196](../../../../docs/src/features/null-tests.md))
    Null {
        /// Whether it was written with a `NOT`, so that the field has to have a value
        negated: bool,
    },
}

/// A field constrained by a where clause, and what it is constrained to
///
/// `field IN ('a', 'b')` and `field = 'a' OR field = 'b'` are two spellings of one query, so
/// both parse into a single clause holding both values. A field bounded from both ends is two
/// comparisons and still parses into a single clause, because the two are folded together
/// while the `WHERE` clause is being read.
///
/// A field is only ever named by one clause, which is what leaves `AND` meaning a conjunction
/// across fields and nothing else, and what lets everything downstream look a field up rather
/// than search for it.
#[derive(Debug, Clone)]
pub struct WhereClause {
    /// The name of the field this clause is for
    pub field: String,
    /// The start position of this field name in the original query string
    pub field_start: usize,
    /// The end position of this field name in the original query string
    pub field_end: usize,
    /// What this field is constrained to
    pub constraint: WhereConstraint,
}

impl WhereClause {
    /// Every literal this clause named, whichever way it constrained its field
    ///
    /// Type checking and error rendering care about the literals and not about what they
    /// mean, so both walk this rather than matching on the constraint.
    pub fn values(&self) -> impl Iterator<Item = &WhereValue> {
        // walk whichever set of literals this clause holds, in the order they were written
        match &self.constraint {
            WhereConstraint::Values(values) => Either::Values(values.iter()),
            WhereConstraint::Range(range) => {
                Either::Bounds(range.lower.iter().chain(range.upper.iter()))
            }
            // a null test names no literal
            WhereConstraint::Null { .. } => Either::Values([].iter()),
        }
    }

    /// The values this field may take, if it is matched against a set of them
    pub fn as_values(&self) -> Option<&[WhereValue]> {
        // only a set of values has a set of values to hand back
        match &self.constraint {
            WhereConstraint::Values(values) => Some(values),
            WhereConstraint::Range(_) | WhereConstraint::Null { .. } => None,
        }
    }

    /// The bounds this field was given, if it is bounded by a range
    pub fn as_range(&self) -> Option<&WhereRange> {
        // only a range has bounds to hand back
        match &self.constraint {
            WhereConstraint::Range(range) => Some(range),
            WhereConstraint::Values(_) | WhereConstraint::Null { .. } => None,
        }
    }

    /// Whether this clause asks if its field has a value, rather than what the value is
    #[must_use]
    pub fn is_null_test(&self) -> bool {
        matches!(self.constraint, WhereConstraint::Null { .. })
    }

    /// The first value this clause named
    ///
    /// It is for the callers that only ever expect one value. A comparison cannot parse without one, so every
    /// clause but a null test holds at least one.
    ///
    /// # Panics
    ///
    /// For a null test, which names no value.
    pub fn first(&self) -> &Literal {
        &self
            .values()
            .next()
            .expect("a where clause that is no null test names a value")
            .value
    }
}

/// One of the two ways a clause holds its literals
///
/// This exists only so that [`WhereClause::values`] can hand back one iterator for both arms
/// without boxing it, since the two walk different collections.
enum Either<V, B> {
    /// The literals of a clause matching its field against a set of values
    Values(V),
    /// The literals of a clause bounding its field by a range
    Bounds(B),
}

impl<'a, V, B> Iterator for Either<V, B>
where
    V: Iterator<Item = &'a WhereValue>,
    B: Iterator<Item = &'a WhereBound>,
{
    type Item = &'a WhereValue;

    fn next(&mut self) -> Option<Self::Item> {
        // take the next literal from whichever collection this clause holds
        match self {
            Either::Values(values) => values.next(),
            Either::Bounds(bounds) => bounds.next().map(|bound| &bound.value),
        }
    }
}

/// The kind of field a where clause is restricting
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldRole {
    /// This where clause applies to a partition key
    Partition,
    /// This where clause applies to a sort key
    Sort,
    /// This where clause applies to a filter column
    Filter,
}

/// A single field in a table and the role it plays in queries
///
/// This is what a client uses to describe a table's schema to a user, so it carries the field
/// name as it must be typed in a query and the role that decides where a where clause on that
/// field ends up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldInfo {
    /// The name of this field
    pub name: &'static str,
    /// The role this field plays in a query, if it has one
    pub role: Option<FieldRole>,
}

/// One thing a column was declared to do
///
/// Every role `#[shoal(..)]` may give a field, where [`FieldRole`] is only what a where clause binds a
/// field as. A column may have several.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnRole {
    /// A part of the partition key
    Partition,
    /// A part of the sort key
    Sort,
    /// A filter may name it
    Filter,
    /// An update may set it
    Update,
    /// A scan's aggregate may name it
    Aggregate,
    /// It places its partition, in a declared order
    Place,
    /// It orders its placement value's partitions, in a declared order
    Order {
        /// Whether the greatest comes first
        descending: bool,
    },
    /// An entry of a declared order's index covers it
    Cover,
}

impl std::fmt::Display for ColumnRole {
    /// Write this role as a user reads it
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // name each role by the word its attribute is spelled with
        f.write_str(match self {
            ColumnRole::Partition => "partition",
            ColumnRole::Sort => "sort",
            ColumnRole::Filter => "filter",
            ColumnRole::Update => "update",
            ColumnRole::Aggregate => "aggregate",
            ColumnRole::Place => "place",
            ColumnRole::Order { descending: false } => "order",
            ColumnRole::Order { descending: true } => "order desc",
            ColumnRole::Cover => "cover",
        })
    }
}

/// A single column of a table: its name, everything it was declared to do and its type
///
/// This is what a client describes a table to a user from. What a where clause may do with a field is
/// [`FieldInfo`]'s to say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnInfo {
    /// The name of this column
    pub name: &'static str,
    /// Every role this column was declared with, empty for one with none
    pub roles: &'static [ColumnRole],
    /// The name of this column's type without its path, and without its `Option` if it has one
    pub type_name: String,
    /// Whether this column may hold no value
    pub optional: bool,
}

impl ColumnInfo {
    /// Describe a column of type `T`
    ///
    /// The type is named as the compiler resolved it, so an alias is named by what it stands for.
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the column
    /// * `roles` - Every role the column was declared with
    #[must_use]
    pub fn of<T>(name: &'static str, roles: &'static [ColumnRole]) -> Self {
        // drop the module paths from the type's name
        let full = complete::short_type_name(any::type_name::<T>());
        // an option is said apart from the type it holds
        let held = full.strip_prefix("Option<").and_then(|rest| rest.strip_suffix('>'));
        ColumnInfo {
            name,
            roles,
            type_name: held.unwrap_or(&full).to_string(),
            optional: held.is_some(),
        }
    }

    /// Whether this column was declared with a role
    ///
    /// # Arguments
    ///
    /// * `role` - The role to look for
    #[must_use]
    pub fn has_role(&self, role: ColumnRole) -> bool {
        self.roles.contains(&role)
    }
}

/// Say why a where clause may not name a field: by the roles it has, or as unknown if it is no field
///
/// The fields listed are those the clause may name, never every field of the table
/// ([item 28](../../../../docs/src/appendix/resolved/unknown-field-names-a-valid-one.md)).
///
/// # Arguments
///
/// * `table` - The name of the table, as the query spells it
/// * `field` - The field the clause named
/// * `usable` - The roles this kind of statement's where clause may name a field by
#[must_use]
pub fn refused_field<T: TableSchemaSupport>(table: &str, field: &str, usable: &[FieldRole]) -> String {
    // the fields this clause may name, by the role the binder reads
    let valid: Vec<&str> = T::fields()
        .into_iter()
        .filter(|info| info.role.is_some_and(|role| usable.contains(&role)))
        .map(|info| info.name)
        .collect();
    // a name that is no field of the table is unknown, and one that is a field is refused by its roles
    let Some(what) = field_roles::<T>(table, field) else {
        return format!("Unknown field '{field}'. Valid fields are: {valid:?}");
    };
    // a statement that names filters alone says so, as it does of a key
    let why = if usable == [FieldRole::Filter] {
        "not a filter field, and this WHERE names no other"
    } else {
        "which this WHERE cannot name"
    };
    format!("'{field}' is {what}, {why}. Valid fields are: {valid:?}")
}

/// Say what a field was declared to do, as an error names it, or nothing if it is no field of the table
///
/// # Arguments
///
/// * `table` - The name of the table, as the query spells it
/// * `field` - The field to describe
fn field_roles<T: TableSchemaSupport>(table: &str, field: &str) -> Option<String> {
    let column = T::columns().into_iter().find(|column| column.name == field)?;
    // every role it has, in the words its attributes are spelled with
    let roles: Vec<String> = column.roles.iter().map(ToString::to_string).collect();
    Some(match roles.first() {
        None => format!("a field of {table} with no role"),
        Some(first) => {
            // the roles that start with a vowel's sound
            let article = if first.starts_with(['a', 'o', 'u']) { "an" } else { "a" };
            format!("{article} {} field of {table}", roles.join(" and "))
        }
    })
}

/// A numeric literal that cannot be represented by the type it was parsed as
///
/// This is only ever handed to winnow to turn a numeric conversion failure into a recoverable
/// parse error, so it carries no detail of its own.
#[derive(Debug)]
struct InvalidNumber;

impl std::fmt::Display for InvalidNumber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "numeric literal is out of range")
    }
}

impl std::error::Error for InvalidNumber {}

/// Type validator for a field
pub type TypeValidator = fn(&Literal) -> Result<String, String>;

/// Create a type validator for any type that implements serde::DeserializeOwned
///
/// This function returns a closure that can validate whether a Literal can be
/// deserialized into the specified type T.
///
/// # Type Parameters
///
/// * `T` - The type to validate against, must implement serde::DeserializeOwned
///
/// # Returns
///
/// A TypeValidator function that takes a Literal and returns Ok with the type name
/// if validation succeeds, or Err with an error message if validation fails
pub fn make_validator<T: serde::de::DeserializeOwned + 'static>() -> TypeValidator {
    |value: &Literal| {
        value
            .read::<T>()
            .map(|_| any::type_name::<T>().to_string())
            .map_err(|e| format!("Cannot deserialize to {}: {}", any::type_name::<T>(), e))
    }
}

/// The most keys one query may name a composite sort key by
///
/// A composite sort key is named by a set of values on each of its fields, and the keys those
/// name together are every pairing of them, so a few `IN` lists multiply: three lists of a hundred
/// values name a million keys, every one built, sent and sought. This bounds that product, checked
/// before any key is built ([item 42](../../../../docs/src/appendix/resolved/sort-keys-of-any-type.md)).
/// A single field's `IN` list is not bounded by it, since it grows only as fast as it is written.
pub const SORT_KEY_PRODUCT_LIMIT: usize = 10_000;

/// The most keys one query may name a composite partition key by
///
/// As a composite sort key's is, each field's values are crossed with the others', here into one
/// partition to read a key ([item 41](../../../../docs/src/appendix/resolved/shql-composite-partition-key.md)).
/// It is well under the [`MAX_FORWARD_KEYS`](crate::shared::protocol::peer::MAX_FORWARD_KEYS) one
/// node may forward another in an entry.
pub const PARTITION_KEY_PRODUCT_LIMIT: usize = 10_000;

/// Which of a table's keys a composite key is, for what the two do not share
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyKind {
    /// The key a partition is located by
    Partition,
    /// The key a partition's rows are ordered by
    Sort,
}

impl KeyKind {
    /// What an error calls this key
    fn name(self) -> &'static str {
        match self {
            KeyKind::Partition => "partition key",
            KeyKind::Sort => "sort key",
        }
    }

    /// The most of these keys one query may name
    fn limit(self) -> usize {
        match self {
            KeyKind::Partition => PARTITION_KEY_PRODUCT_LIMIT,
            KeyKind::Sort => SORT_KEY_PRODUCT_LIMIT,
        }
    }

    /// Why this key is never named in part, and what to do instead
    ///
    /// # Arguments
    ///
    /// * `missing` - The fields the query left out, as an error lists them
    fn in_part(self, missing: &str) -> String {
        match self {
            // a partition is found by the hash of its whole key, so a part of one finds nothing
            KeyKind::Partition => format!(
                "which a query names by every one of its fields. A partition is located by its \
                 whole key: name {missing} too"
            ),
            // rows are ordered by their key, so a part of one is a range of them
            KeyKind::Sort => format!(
                "which a query names by every one of its fields or by none. A prefix of it is a \
                 range over the rest, which SHQL cannot write yet: name {missing} too, or leave \
                 every sort field out to read whole partitions"
            ),
        }
    }

    /// Why no field of this key is given a range, and what to do instead
    fn no_range(self) -> &'static str {
        match self {
            KeyKind::Partition => {
                "A partition is located by its exact key, so name the ones to read with = or IN"
            }
            KeyKind::Sort => {
                "A range over a composite key bounds every field it orders by, which SHQL cannot \
                 write yet, so name this field's values with = or IN"
            }
        }
    }
}

/// Find the clause naming each field of a composite key, in the order the key's fields are
/// declared
///
/// A composite key is named whole or not at all. Named by none of its fields, this answers
/// `None`: a query that names no sort key wants every row, and one that names no partition key is
/// for the caller to refuse. Named by some but not all of them, it is refused by name: a prefix
/// of a sort key is a range over the fields it leaves out, which SHQL cannot write yet, and a part
/// of a partition key hashes to no partition.
///
/// # Arguments
///
/// * `kind` - Which of the table's keys this is
/// * `conditions` - The where clauses of the query
/// * `fields` - The key's fields, in declaration order
/// * `query` - The original query string, for error reporting
///
/// # Errors
///
/// Names every field a query that named the key in part left out.
pub fn composite_key_clauses<'a>(
    kind: KeyKind,
    conditions: &'a [WhereClause],
    fields: &[&str],
    query: &str,
) -> Result<Option<Vec<&'a WhereClause>>, ShqlParseError> {
    // find the clause naming each field, a field named by none of them left empty
    let found: Vec<Option<&WhereClause>> = fields
        .iter()
        .map(|field| conditions.iter().find(|clause| clause.field == *field))
        .collect();
    // the first clause that named a field of the key, which is where an error points
    let Some(first) = found.iter().flatten().next() else {
        // no field of the key was named
        return Ok(None);
    };
    // every field the query left out, each quoted as it would be typed
    let missing: Vec<String> = fields
        .iter()
        .zip(&found)
        .filter(|(_, clause)| clause.is_none())
        .map(|(field, _)| format!("'{field}'"))
        .collect();
    if !missing.is_empty() {
        return Err(ShqlParseError::new(
            format!(
                "{} {} part of the composite {} {}, {}",
                missing.join(", "),
                if missing.len() == 1 { "is" } else { "are" },
                kind.name(),
                composite_key_name(fields),
                kind.in_part(&missing.join(" and ")),
            ),
            first.field_start,
            first.field_end,
            query,
        ));
    }
    // every field was named, so hand their clauses back in declaration order
    Ok(Some(found.into_iter().flatten().collect()))
}

/// Read the values one field of a composite key was matched against, as the field's type
///
/// A field of a composite key takes a point or a set of them, never a range: a partition is
/// located by its exact key, and a range over a composite sort key is bounded on every field it
/// orders by, which SHQL cannot write yet.
///
/// # Arguments
///
/// * `kind` - Which of the table's keys this is
/// * `clause` - The clause naming this field
/// * `fields` - The key's fields, in declaration order, which an error names
/// * `query` - The original query string, for error reporting
///
/// # Errors
///
/// Refuses a range by name, and a value the field's type cannot hold.
pub fn composite_key_points<T: serde::de::DeserializeOwned>(
    kind: KeyKind,
    clause: &WhereClause,
    fields: &[&str],
    query: &str,
) -> Result<Vec<T>, ShqlParseError> {
    // a field of a composite key is matched against points, never bounded
    let values = clause.as_values().ok_or_else(|| {
        ShqlParseError::new(
            format!(
                "'{}' is part of the composite {} {} and cannot be given a range. {}",
                clause.field,
                kind.name(),
                composite_key_name(fields),
                kind.no_range(),
            ),
            clause.field_start,
            clause.field_end,
            query,
        )
    })?;
    // convert each literal into this field's type
    let mut points = Vec::with_capacity(values.len());
    for found in values {
        let point = found.value.read::<T>().map_err(|error| {
            ShqlParseError::new(
                format!(
                    "Failed to deserialize {} field '{}': {error}",
                    kind.name(),
                    clause.field
                ),
                found.start,
                found.end,
                query,
            )
        })?;
        points.push(point);
    }
    Ok(points)
}

/// Check that the keys a composite key's points name together stay within the most one query may
/// name, before any of them is built
///
/// # Arguments
///
/// * `kind` - Which of the table's keys this is, which decides the limit
/// * `counts` - How many points each field of the key was named by, in declaration order
/// * `fields` - The key's fields, in declaration order, which an error names
/// * `query` - The original query string, for error reporting
///
/// # Errors
///
/// Refuses a product past the limit, and one too large to count, by name.
pub fn check_key_product(
    kind: KeyKind,
    counts: &[usize],
    fields: &[&str],
    query: &str,
) -> Result<usize, ShqlParseError> {
    // multiply the number of values each field named, stopping at an overflow
    let product = counts
        .iter()
        .try_fold(1usize, |product, count| product.checked_mul(*count));
    match product {
        Some(product) if product <= kind.limit() => Ok(product),
        // past the limit, or too large to count at all, which is past it too
        _ => {
            // the values each field named, so the error says which list to shorten
            let counts: Vec<String> = counts
                .iter()
                .zip(fields)
                .map(|(count, field)| format!("{count} on '{field}'"))
                .collect();
            Err(ShqlParseError::new(
                format!(
                    "the composite {} {} is named by every pairing of its fields' values, \
                     here {}, which is more than the {} keys one query may name. Name fewer \
                     values on one of its fields",
                    kind.name(),
                    composite_key_name(fields),
                    counts.join(" by "),
                    kind.limit(),
                ),
                0,
                query.len(),
                query,
            ))
        }
    }
}

/// The refusal of a query that names no field of its table's composite partition key
///
/// # Arguments
///
/// * `fields` - The key's fields, in declaration order
/// * `clause` - Where the `WHERE` clause that has to name them was written, which is blamed
/// * `query` - The original query string, for error reporting
pub fn missing_partition_key(fields: &[&str], clause: Span, query: &str) -> ShqlParseError {
    ShqlParseError::new(
        format!(
            "Missing partition key in WHERE clause: name every field of {}",
            composite_key_name(fields)
        ),
        clause.0,
        clause.1,
        query,
    )
}

/// The name of a composite key as an error writes it: its fields in declaration order
///
/// # Arguments
///
/// * `fields` - The key's fields, in declaration order
fn composite_key_name(fields: &[&str]) -> String {
    format!("({})", fields.join(", "))
}

/// Parse whitespace (zero or more whitespace characters)
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// The parsed whitespace as a string slice on success, or a parse error
fn ws<'s>(input: &mut &'s str) -> winnow::Result<&'s str> {
    multispace0.parse_next(input)
}

/// Parse an identifier (table name, field name)
///
/// Identifiers must start with a letter or underscore, followed by any number
/// of alphanumeric characters or underscores.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// The parsed identifier as a String on success, or a parse error
fn identifier<'s>(input: &mut &'s str) -> winnow::Result<String> {
    (
        take_while(1, is_ident_start),
        take_while(0.., is_ident_continue),
    )
        .map(|(first, rest): (&str, &str)| format!("{}{}", first, rest))
        .parse_next(input)
}

/// Whether a character can start an identifier
///
/// Identifiers in shoal are Rust identifiers, so this follows [UAX
/// #31](https://www.unicode.org/reports/tr31/): an `XID_Start` character or an underscore.
///
/// # Arguments
///
/// * `c` - The character to check
pub fn is_ident_start(c: char) -> bool {
    c == '_' || unicode_ident::is_xid_start(c)
}

/// Whether a character can continue an identifier
///
/// Identifiers in shoal are Rust identifiers, so this follows [UAX
/// #31](https://www.unicode.org/reports/tr31/): any `XID_Continue` character.
///
/// # Arguments
///
/// * `c` - The character to check
pub fn is_ident_continue(c: char) -> bool {
    unicode_ident::is_xid_continue(c)
}

/// Parse one run of a string literal: its characters up to a quote, and the quote closing them
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
fn string_run<'s>(input: &mut &'s str) -> winnow::Result<&'s str> {
    (take_till(0.., |c| c == '\''), "'")
        .map(|(run, _): (&str, &str)| run)
        .parse_next(input)
}

/// Parse a string literal (single-quoted)
///
/// Parses a string enclosed in single quotes ('string'). A quote inside the literal is written
/// twice, as SQL writes it, so `'it''s'` is the value `it's`
/// ([Resolved #27](../../../../docs/src/appendix/resolved/shql-quote-escape.md)). The span the
/// caller records is the literal as written, which is longer than its value when it holds one.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// A Literal::String containing the parsed string on success, or a parse error
fn string_literal(input: &mut &str) -> winnow::Result<Literal> {
    // consume the opening quote and the first run, up to and including the quote after it
    let first = ("'", string_run)
        .map(|(_, run): (&str, &str)| run)
        .parse_next(input)?;
    // a quote that is not followed by another closes the literal, which is the common case and
    // costs the one copy it always did
    if !input.starts_with('\'') {
        return Ok(Literal::String(first.to_string()));
    }
    // this literal holds a doubled quote, so its value has to be built rather than sliced
    let mut decoded = String::with_capacity(first.len() + 1);
    decoded.push_str(first);
    // each doubled quote is one quote in the value, followed by the run up to the next quote
    while input.starts_with('\'') {
        // consume the second quote of this pair and keep one quote for it
        "'".parse_next(input)?;
        decoded.push('\'');
        // then the run after it, which ends at a quote that may close the literal or pair again
        let run = string_run.parse_next(input)?;
        decoded.push_str(run);
    }
    Ok(Literal::String(decoded))
}

/// Parse a boolean literal
///
/// Parses the keywords 'true' or 'false' (case-insensitive).
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// A Literal::Bool on success, or a parse error
fn boolean_literal(input: &mut &str) -> winnow::Result<Literal> {
    alt((
        winnow::ascii::Caseless("true").map(|_| Literal::Bool(true)),
        winnow::ascii::Caseless("false").map(|_| Literal::Bool(false)),
    ))
    .parse_next(input)
}

/// Parse a null literal
///
/// Parses the keyword 'null' (case-insensitive).
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// A Literal::Null on success, or a parse error
fn null_literal(input: &mut &str) -> winnow::Result<Literal> {
    winnow::ascii::Caseless("null")
        .map(|_| Literal::Null)
        .parse_next(input)
}

/// Parse the exponent of a float: its `e`, a sign if it has one, and its digits
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
fn exponent(input: &mut &str) -> winnow::Result<()> {
    (alt(("e", "E")), opt(alt(("-", "+"))), digit1).void().parse_next(input)
}

/// Parse a floating-point number
///
/// Parses a number with a decimal point, an exponent or both (e.g., 3.14, -0.5, 1e9, 2.5e-3). A literal
/// too large to be represented as a finite `f64` is a parse error rather than a panic.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// A number Literal containing the parsed float on success, or a parse error
fn float_number(input: &mut &str) -> winnow::Result<Literal> {
    // a point with digits after it and maybe an exponent, or an exponent alone
    let fraction = alt(((".", digit1, opt(exponent)).void(), exponent));
    (opt(alt(("-", "+"))), digit1, fraction)
        // the literal as written, which is one float as Rust reads one too
        .take()
        .try_map(|literal: &str| {
            // parse the literal, failing this branch if it does not fit in an f64
            let value: f64 = literal.parse().map_err(|_| InvalidNumber)?;
            // one past the largest float is refused rather than taken for infinity
            match value.is_finite() {
                true => Ok(Literal::Float(value)),
                false => Err(InvalidNumber),
            }
        })
        .parse_next(input)
}

/// Why a number is not one, though it is written much as one is
struct RefusedNumber {
    /// How long the number is as it was written, in bytes
    len: usize,
    /// What is wrong with it, and the form it should have taken
    why: &'static str,
    /// The float it was meant as, where only one could have been
    meant: Option<String>,
}

impl RefusedNumber {
    /// Read the number some input begins with, if it is written as a float and is none, or is too large an integer
    ///
    /// [`value`] reads as much of such a number as is an integer, and what is left is then blamed as though it had
    /// nothing to do with the number, so this is asked first
    /// ([Resolved #29](../../../../docs/src/appendix/resolved/shql-float-exponent.md)).
    ///
    /// # Arguments
    ///
    /// * `input` - The input a value is about to be read from
    fn read(input: &str) -> Option<Self> {
        // how many digits are at the front of some text
        let digits = |text: &str| text.len() - text.trim_start_matches(|c: char| c.is_ascii_digit()).len();
        // the sign, and the digits before the point
        let unsigned = input.strip_prefix(['-', '+']).unwrap_or(input);
        let sign = &input[..input.len() - unsigned.len()];
        let (whole, mut rest) = unsigned.split_at(digits(unsigned));
        // the point, and the digits after it
        let mut decimals = None;
        if let Some(after) = rest.strip_prefix('.') {
            let (found, left) = after.split_at(digits(after));
            decimals = Some(found);
            rest = left;
        }
        // what holds no digit is no number, and is refused as whatever else it is
        if whole.is_empty() && decimals.is_none_or(str::is_empty) {
            return None;
        }
        // the exponent, whose digits may be missing, unless its `e` is the start of a word
        let mut power = None;
        let from_exponent = rest;
        if let Some(after) = rest.strip_prefix(['e', 'E']) {
            let unsigned = after.strip_prefix(['-', '+']).unwrap_or(after);
            let found = digits(unsigned);
            if found > 0 || !after.starts_with(is_ident_continue) {
                power = Some(found);
                rest = &unsigned[found..];
            }
        }
        let len = input.len() - rest.len();
        let exponent = &from_exponent[..from_exponent.len() - rest.len()];
        // digits missing on either side of the point are the noughts they stand for
        if let Some(decimals) = decimals.filter(|decimals| whole.is_empty() || decimals.is_empty()) {
            let or_nought = |digits: &str| if digits.is_empty() { "0".to_owned() } else { digits.to_owned() };
            let meant = format!("{sign}{}.{}{exponent}", or_nought(whole), or_nought(decimals));
            // which is what was meant only if nothing else is wrong with it
            let meant = Some(meant).filter(|meant| RefusedNumber::read(meant).is_none());
            let why = "a float has digits on both sides of its point, as 0.5 and 2.5e-3 do";
            return Some(RefusedNumber { len, why, meant });
        }
        // an exponent of no digits is no exponent
        if power == Some(0) {
            let why = "an exponent has digits after its 'e', as those of 1e9 and 2.5e-3 do";
            return Some(RefusedNumber { len, why, meant: None });
        }
        // and what is a float in form may be past the largest there is
        let float = decimals.is_some() || power.is_some();
        if float && input[..len].parse::<f64>().is_ok_and(f64::is_infinite) {
            return Some(RefusedNumber { len, why: "it is larger than a float can hold", meant: None });
        }
        // as an integer may be past what the widest types hold
        let number = &input[..len];
        if !float && number.parse::<i128>().is_err() && number.parse::<u128>().is_err() {
            return Some(RefusedNumber { len, why: "it is larger than any integer type holds", meant: None });
        }
        None
    }

    /// The refusal of the statement this number is in, which blames the number alone
    ///
    /// # Arguments
    ///
    /// * `what` - What the number was given for
    /// * `start` - Where the number starts in the statement
    /// * `original` - The statement
    fn refuse(self, what: &str, start: usize, original: &str) -> ShqlParseError {
        let end = start + self.len;
        let message = format!("Expected a value for {what}, and '{}' is not one: {}", &original[start..end], self.why);
        ShqlParseError::new(message, start, end, original).with_fix(self.meant.map(|meant| ShqlFix::new(start, end, meant)))
    }
}

/// Parse an integer number
///
/// Parses a whole number with optional sign (e.g., 42, -17, +100). A literal that fits neither an
/// `i128` nor a `u128` is a parse error rather than a panic.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// A number Literal containing the parsed integer on success, or a parse error
fn integer_number(input: &mut &str) -> winnow::Result<Literal> {
    (opt(alt(("-", "+"))), digit1)
        .try_map(|(sign, digits): (Option<&str>, &str)| {
            // rebuild the literal with its sign so we can parse it as one integer
            let int_str = format!("{}{}", sign.unwrap_or(""), digits);
            // parse the literal as an i128, or past it as a u128, so a field of either takes every value it holds,
            // failing this branch only if it fits neither ([F183](../../../../docs/src/features/shql-wide-integers.md))
            match int_str.parse::<i128>() {
                Ok(value) => Ok(Literal::from(value)),
                Err(_) => int_str.parse::<u128>().map(Literal::from).map_err(|_| InvalidNumber),
            }
        })
        .parse_next(input)
}

/// Parse a float that no digits write: an infinity, or a `NaN` ([F184](../../../../docs/src/features/shql-nonfinite-floats.md))
///
/// The word is taken whole, so one that only begins as an infinity does is no value.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
fn nonfinite_number(input: &mut &str) -> winnow::Result<Literal> {
    (opt(alt(("-", "+"))), take_while(1.., is_ident_continue))
        // the word as written, its sign with it
        .take()
        .verify_map(|word| nonfinite(word).map(Literal::Float))
        .parse_next(input)
}

/// Parse a number (try float first, then integer, then the words that are floats)
///
/// Attempts to parse a floating-point number first, falling back to integer if no decimal point is found, and to an
/// infinity or a `NaN` if there is no digit.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// A number Literal on success, or a parse error
fn number(input: &mut &str) -> winnow::Result<Literal> {
    alt((float_number, integer_number, nonfinite_number)).parse_next(input)
}

/// Parse a value (string, number, boolean, or null)
///
/// Attempts to parse any valid JSON value type in order: string, number, boolean, or null.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// A Literal on success, or a parse error
fn value(input: &mut &str) -> winnow::Result<Literal> {
    alt((string_literal, number, boolean_literal, null_literal)).parse_next(input)
}

/// Check whether the input begins with a keyword followed by whitespace
///
/// This is a lookahead used to tell "the clause is absent" apart from "the clause is malformed"
/// so each case can get its own error message. The trailing whitespace requirement keeps a field
/// named `wherever` from being mistaken for a `WHERE` keyword.
///
/// # Arguments
///
/// * `input` - The remaining input to check
/// * `keyword` - The keyword to look for, matched case-insensitively
///
/// # Returns
///
/// True if the input starts with this keyword followed by whitespace
fn starts_with_keyword(input: &str, keyword: &str) -> bool {
    // grab exactly as many bytes as the keyword, bailing out if they are not a char boundary
    match input.get(..keyword.len()) {
        // the keyword matched so make sure whitespace follows it
        Some(found) if found.eq_ignore_ascii_case(keyword) => {
            input[keyword.len()..].starts_with(char::is_whitespace)
        }
        _ => false,
    }
}

/// Parse what a query asked each row to come back as
///
/// A star asks for the whole row, and a name asks for one of the projections its table
/// declared. Which projections exist is a per table question that only the generated binder
/// can answer, so a name is carried out of here as written and checked there.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// The projection name if one was written, or None for a star
fn projection<'s>(input: &mut &'s str) -> winnow::Result<Option<String>> {
    // a star asks for every field, and anything else has to name a projection
    winnow::combinator::alt(("*".map(|_| None), identifier.map(Some))).parse_next(input)
}

/// Parse "SELECT <projection> FROM <table>"
///
/// Parses the SELECT clause of a SHQL query.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// The projection this query asked for and the table name, or a parse error
fn select_from<'s>(input: &mut &'s str) -> winnow::Result<(Option<String>, String)> {
    (
        winnow::ascii::Caseless("SELECT"),
        multispace1,
        projection,
        multispace1,
        winnow::ascii::Caseless("FROM"),
        multispace1,
        identifier,
    )
        // we only care about what was projected and the table it came from
        .map(|(_, _, projected, _, _, _, table)| (projected, table))
        .parse_next(input)
}

/// Where the word at the start of some input ends, in bytes
///
/// A word is a run of what an identifier may hold, or else whatever there is up to the next whitespace. Input that is over, or
/// that begins with whitespace, begins with no word.
///
/// # Arguments
///
/// * `input` - The input the word is at the start of
fn word_len(input: &str) -> usize {
    // what is left once each kind of run is taken off the front
    let after_name = input.trim_start_matches(is_ident_continue);
    let after_run = input.trim_start_matches(|c: char| !c.is_whitespace());
    // a name ends where it ends, whatever is written against it
    if after_name.len() < input.len() {
        input.len() - after_name.len()
    } else {
        input.len() - after_run.len()
    }
}

/// The keyword joining one comparison in a WHERE clause to the next
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Connective {
    /// `AND`, which constrains another field
    And,
    /// `OR`, which gives the field the previous comparison named another value it may take
    Or,
}

/// Whether the input begins with the `IN` keyword rather than an `=`
///
/// The keyword has to be followed by whitespace or by the opening paren of its list, so that a
/// field compared against something starting with the letters `in` is not mistaken for one.
///
/// # Arguments
///
/// * `input` - The remaining input to check
fn starts_with_in(input: &str) -> bool {
    // grab exactly as many bytes as the keyword, bailing out if they are not a char boundary
    match input.get(..2) {
        // the keyword matched so make sure a list can follow it
        Some(found) if found.eq_ignore_ascii_case("IN") => {
            input[2..].starts_with(|c: char| c.is_whitespace() || c == '(')
        }
        _ => false,
    }
}

/// The word some input begins with, which is empty where it begins with none
///
/// # Arguments
///
/// * `input` - The remaining input
fn leading_word(input: &str) -> &str {
    let end = input.find(|letter: char| !is_ident_continue(letter)).unwrap_or(input.len());
    &input[..end]
}

/// Parse an `IS NULL` or an `IS NOT NULL`, if that is what follows a field
/// ([F196](../../../../docs/src/features/null-tests.md))
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
/// * `original` - The original complete query string (used to calculate positions)
/// * `field` - The field it is asked of, named in any error
///
/// # Returns
///
/// The test, or none where no `IS` follows the field, which consumes nothing
///
/// # Errors
///
/// An `IS` with anything but `NULL` or `NOT NULL` after it.
fn null_test(input: &mut &str, original: &str, field: &str) -> Result<Option<WhereConstraint>, ShqlParseError> {
    // take the next word if it is this keyword, in any case
    let take = |input: &mut &str, keyword: &str| {
        let found = leading_word(input).eq_ignore_ascii_case(keyword);
        if found {
            *input = input[keyword.len()..].trim_start();
        }
        found
    };
    if !take(input, "IS") {
        return Ok(None);
    }
    let negated = take(input, "NOT");
    // the last word leaves what follows it, since a connective needs the whitespace before it
    if !leading_word(input).eq_ignore_ascii_case("NULL") {
        return Err(ShqlParseError::at_position(
            format!(
                "Expected NULL{} after '{field} IS{}'. A field is tested for a value with IS NULL or IS NOT NULL, and \
                 compared with one by =",
                if negated { "" } else { " or NOT NULL" },
                if negated { " NOT" } else { "" },
            ),
            original.len() - input.len(),
            original,
        ));
    }
    *input = &input["NULL".len()..];
    Ok(Some(WhereConstraint::Null { negated }))
}

/// Parse a single literal and record the span it occupied
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
/// * `original` - The original complete query string (used to calculate positions)
/// * `field` - The field this literal is being written for, named in any error
fn where_value<'a>(
    input: &mut &'a str,
    original: &'a str,
    field: &str,
) -> Result<WhereValue, ShqlParseError> {
    // track the position before and after parsing the value
    let start = original.len() - input.len();
    // a list or a map is read as a write reads one (F186)
    if input.starts_with(['[', '{']) {
        let (value, rest) = write::nested_literal(input, original, &format!("field '{field}'"))?;
        *input = rest;
        return Ok(WhereValue { value, start, end: original.len() - rest.len() });
    }
    // a float written wrong is refused whole, before the integer it begins with is taken for it
    if let Some(refused) = RefusedNumber::read(input) {
        return Err(refused.refuse(&format!("field '{field}'"), start, original));
    }
    // parse the value we are checking
    let literal = value.parse_next(input).map_err(|_| {
        ShqlParseError::at_position(
            format!(
                "Expected a value for field '{}', which must be a quoted string, a number, a boolean, null, a [list] or a \
                 {{'map': of values}}",
                field
            ),
            start,
            original,
        )
    })?;
    // get the end position of this value for nice errors
    let end = original.len() - input.len();
    Ok(WhereValue {
        value: literal,
        start,
        end,
    })
}

/// Parse the parenthesised value list of an `IN` comparison
///
/// The `IN` keyword has already been looked ahead for by the caller, so it is consumed here.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
/// * `original` - The original complete query string (used to calculate positions)
/// * `field` - The field this list is being written for, named in any error
fn value_list<'a>(
    input: &mut &'a str,
    original: &'a str,
    field: &str,
) -> Result<Vec<WhereValue>, ShqlParseError> {
    // consume the keyword we already know is there
    let _: winnow::Result<&str> = winnow::ascii::Caseless("IN").parse_next(input);
    // skip any whitespace between the keyword and its list
    let _ = ws.parse_next(input);
    // the values have to be wrapped in parens
    let open: winnow::Result<&str> = "(".parse_next(input);
    open.map_err(|_| {
        ShqlParseError::at_position(
            format!("Expected '(' after IN for field '{}'", field),
            original.len() - input.len(),
            original,
        )
    })?;
    // skip any whitespace before the first value
    let _ = ws.parse_next(input);
    // a list with nothing in it matches nothing, so it is a mistake rather than a query
    if input.starts_with(')') {
        return Err(ShqlParseError::at_position(
            format!("IN needs at least one value for field '{}'", field),
            original.len() - input.len(),
            original,
        ));
    }
    // parse the first value, which every list has to have
    let mut values = vec![where_value(input, original, field)?];
    // keep taking values for as long as they are separated by commas
    loop {
        // skip any whitespace before the separator
        let _ = ws.parse_next(input);
        // look for a comma joining another value onto this list
        let separator: winnow::Result<Option<&str>> = opt(",").parse_next(input);
        // stop once there are no more values in this list
        if !matches!(separator, Ok(Some(_))) {
            break;
        }
        // skip any whitespace after the separator
        let _ = ws.parse_next(input);
        // a comma with nothing after it is a trailing comma, which is worth saying plainly
        if input.starts_with(')') {
            return Err(ShqlParseError::at_position(
                format!("Trailing comma in the IN list for field '{}'", field),
                original.len() - input.len(),
                original,
            ));
        }
        // parse the value this comma joined on
        values.push(where_value(input, original, field)?);
    }
    // close the list
    let close: winnow::Result<&str> = ")".parse_next(input);
    close.map_err(|_| {
        ShqlParseError::at_position(
            format!("Expected ',' or ')' in the IN list for field '{}'", field),
            original.len() - input.len(),
            original,
        )
    })?;
    Ok(values)
}

/// The comparison operator bounding one end of a range
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RangeOp {
    /// `<`, which bounds the upper end without including the value it names
    Less,
    /// `<=`, which bounds the upper end including the value it names
    LessEqual,
    /// `>`, which bounds the lower end without including the value it names
    Greater,
    /// `>=`, which bounds the lower end including the value it names
    GreaterEqual,
}

impl RangeOp {
    /// Whether this operator bounds the lower end of a range rather than the upper one
    fn is_lower(self) -> bool {
        matches!(self, RangeOp::Greater | RangeOp::GreaterEqual)
    }

    /// Whether this operator includes the value it names
    fn is_inclusive(self) -> bool {
        matches!(self, RangeOp::LessEqual | RangeOp::GreaterEqual)
    }

    /// Turn this operator and the value it names into one end of a range
    ///
    /// # Arguments
    ///
    /// * `value` - The value this operator bounded its field at
    fn into_range(self, value: WhereValue) -> WhereRange {
        // build the end this operator names, remembering whether it includes its value
        let bound = WhereBound {
            value,
            inclusive: self.is_inclusive(),
        };
        // place that end at whichever side of the range this operator bounds
        if self.is_lower() {
            WhereRange {
                lower: Some(bound),
                upper: None,
            }
        } else {
            WhereRange {
                lower: None,
                upper: Some(bound),
            }
        }
    }
}

/// Consume a range comparison operator if the input begins with one
///
/// The two character operators are tried before the one character ones, because `>` is a
/// prefix of `>=` and matching it first would leave the `=` behind to be read as a value.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
fn range_operator(input: &mut &str) -> Option<RangeOp> {
    // check the longer operators before the shorter ones they contain
    for (text, operator) in [
        (">=", RangeOp::GreaterEqual),
        ("<=", RangeOp::LessEqual),
        (">", RangeOp::Greater),
        ("<", RangeOp::Less),
    ] {
        // consume this operator if it is the one that was written
        if let Some(rest) = input.strip_prefix(text) {
            *input = rest;
            return Some(operator);
        }
    }
    None
}

/// Parse a single comparison
///
/// Three spellings produce a set of values - `<field> = <value>`, `<field> IN (<values>)`, and
/// the `OR` of two comparisons the caller folds together - since a field allowed to take
/// several values is the same query however it was written. A fourth,
/// `<field> <operator> <value>`, bounds one end of a range instead, and a fifth, `<field> IS [NOT] NULL`, names no
/// value.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
/// * `original` - The original complete query string (used to calculate positions)
///
/// # Returns
///
/// A WhereClause containing the field name, what it is constrained to, and the positions of
/// every literal on success, or a parse error
fn comparison<'a>(input: &mut &'a str, original: &'a str) -> Result<WhereClause, ShqlParseError> {
    // record where this comparison starts so every error below can point at it
    let field_start = original.len() - input.len();
    // get the name of the field that we are parsing a comparison for
    let field = identifier.parse_next(input).map_err(|_| {
        ShqlParseError::at_position(
            "Expected a field name in the WHERE clause",
            field_start,
            original,
        )
    })?;
    // record where the field name ended so an error can underline just the name
    let field_end = original.len() - input.len();
    // skip any whitespace between the field and its operator
    let _ = ws.parse_next(input);
    // each operator constrains its field differently, so pick the right parser for the one written
    let constraint = if starts_with_in(input) {
        // a list of values is written differently to a single one
        WhereConstraint::Values(value_list(input, original, &field)?)
    } else if let Some(operator) = range_operator(input) {
        // this operator bounds one end of a range rather than naming a value
        let _ = ws.parse_next(input);
        WhereConstraint::Range(operator.into_range(where_value(input, original, &field)?))
    } else if let Some(test) = null_test(input, original, &field)? {
        // whether the field has a value, whichever it is
        test
    } else {
        // the only operator left that we support is equality
        let equals: winnow::Result<&str> = "=".parse_next(input);
        equals.map_err(|_| {
            ShqlParseError::at_position(
                format!(
                    "Expected an operator after field '{}'. SHQL supports =, IN, IS NULL, IS NOT NULL \
                     and the range operators <, <=, >, and >= on a sort key",
                    field
                ),
                original.len() - input.len(),
                original,
            )
        })?;
        // skip any whitespace between the operator and its value
        let _ = ws.parse_next(input);
        WhereConstraint::Values(vec![where_value(input, original, &field)?])
    };
    // build our where clause
    Ok(WhereClause {
        field,
        field_start,
        field_end,
        constraint,
    })
}

/// Parse the keyword joining another comparison onto a WHERE clause
///
/// This goes through `opt` so that a failed match restores the input, otherwise a dangling
/// keyword would be consumed and then silently ignored.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
///
/// # Returns
///
/// The connective that was consumed, or None if no comparison is chained on
fn connective(input: &mut &str) -> Option<Connective> {
    // look for a keyword joining another comparison onto this clause
    let chained: winnow::Result<Option<(&str, Connective, &str)>> = opt((
        ws,
        alt((
            winnow::ascii::Caseless("AND").map(|_| Connective::And),
            winnow::ascii::Caseless("OR").map(|_| Connective::Or),
        )),
        multispace1,
    ))
    .parse_next(input);
    // pull the keyword out of whatever we matched
    match chained {
        Ok(Some((_, found, _))) => Some(found),
        _ => None,
    }
}

/// Drop any value a clause names more than once
///
/// A field naming the same value twice names the same partition twice, which would scan it
/// twice and hand back each of its rows twice.
///
/// # Arguments
///
/// * `condition` - The condition to deduplicate the values of
fn dedup_values(condition: &mut WhereClause) {
    // only a set of values can hold the same literal twice
    let WhereConstraint::Values(values) = &mut condition.constraint else {
        return;
    };
    // remember every literal we have kept so far
    let mut seen: Vec<Literal> = Vec::with_capacity(values.len());
    // keep the first write of each value and drop the rest
    values.retain(|found| {
        // a value we have already kept adds nothing to this query
        if seen.contains(&found.value) {
            return false;
        }
        seen.push(found.value.clone());
        true
    });
}

/// A comparison, or several joined by `OR`, and where it was written
struct Written {
    /// The clause it was parsed to
    clause: WhereClause,
    /// Where the last of it ends in the original query string
    end: usize,
}

/// Fold the AND joined conditions naming one field into a single clause
///
/// **A field may only be named twice when the two conditions bound opposite ends of one
/// range**, and those two are folded together here so that everything downstream still sees
/// exactly one clause per field. That is what makes the binding stage a lookup rather than a
/// search, in the three separate places that do it.
///
/// Every other repeat is refused. Two conditions naming values on one field ask for the rows
/// satisfying both, which for a partition key means the rows present in every one of those
/// partitions. Shoal answers a get by reading each named partition and returning their union,
/// so that spelling would quietly hand back the rows in *any* of them.
///
/// # Arguments
///
/// * `conditions` - The conditions in this WHERE clause, in the order they were written
/// * `original` - The original complete query string (used to build the suggestion)
///
/// # Errors
///
/// Any other repeat. Two sets of values on one field are offered their `IN` list as the fix.
fn merge_field_clauses(
    conditions: Vec<Written>,
    original: &str,
) -> Result<Vec<WhereClause>, ShqlParseError> {
    // build the one clause per field this WHERE clause comes down to
    let mut merged: Vec<WhereClause> = Vec::with_capacity(conditions.len());
    // where the condition that started each clause ends, and where the condition before this one does
    let mut ends: Vec<usize> = Vec::with_capacity(conditions.len());
    let mut before = 0;
    // fold each condition into the clause for the field it names, or start that clause
    for Written { clause: condition, end } in conditions {
        // the AND joining this condition on starts where the one before it ended
        let joined = std::mem::replace(&mut before, end);
        // take this condition apart so its field can be looked up while its constraint moves
        let WhereClause {
            field,
            field_start,
            field_end,
            constraint,
        } = condition;
        // find whether an earlier condition already named this field
        let Some(index) = merged.iter().position(|earlier| earlier.field == field) else {
            // this is the first condition to name this field, so it starts its clause
            merged.push(WhereClause {
                field,
                field_start,
                field_end,
                constraint,
            });
            ends.push(end);
            continue;
        };
        // decide what naming this field a second time meant
        match (&mut merged[index].constraint, constraint) {
            // two ranges bound one field from each end, which is the shape we allow
            (WhereConstraint::Range(existing), WhereConstraint::Range(next)) => {
                merge_ranges(existing, next, &field, field_start, field_end, original)?;
            }
            // two sets of values on one field ask for an intersection we cannot answer
            (WhereConstraint::Values(existing), WhereConstraint::Values(next)) => {
                // rebuild both sets of literals as they were written to suggest an IN list
                let literals: Vec<&str> = existing
                    .iter()
                    .chain(next.iter())
                    .map(|found| &original[found.start..found.end])
                    .collect();
                // the fix is that list where the field was first named, each value once, and this condition gone
                let mut once: Vec<&str> = Vec::with_capacity(literals.len());
                for literal in &literals {
                    if !once.contains(literal) {
                        once.push(literal);
                    }
                }
                let between = &original[ends[index]..joined];
                let with = format!("{field} IN ({}){between}", once.join(", "));
                let fix = ShqlFix::new(merged[index].field_start, end, with);
                return Err(ShqlParseError::new(
                    format!(
                        "'{}' is constrained twice by AND. Several values for one field are a \
                         union in shoal, not an intersection, so write it as {} IN ({})",
                        field,
                        field,
                        literals.join(", ")
                    ),
                    field_start,
                    field_end,
                    original,
                )
                .with_fix(Some(fix)));
            }
            // whether a field has a value is asked once, and is said already by a value it has to have
            (WhereConstraint::Null { .. }, _) | (_, WhereConstraint::Null { .. }) => {
                return Err(null_test_joined(&field, "AND", field_start, field_end, original));
            }
            // a value and a range are two different questions about one field
            _ => {
                return Err(ShqlParseError::new(
                    format!(
                        "'{}' is constrained by both a value and a range. A field is either \
                         matched against values or bounded by a range, not both",
                        field
                    ),
                    field_start,
                    field_end,
                    original,
                ));
            }
        }
    }
    Ok(merged)
}

/// Build the error for a null test joined to another condition on the same field
///
/// # Arguments
///
/// * `field` - The name of the field
/// * `joined` - The keyword that joined the two
/// * `field_start` - The start position of the second one's field name in the original query string
/// * `field_end` - The end position of that field name in the original query string
/// * `original` - The original complete query string (used to render the error)
fn null_test_joined(field: &str, joined: &str, field_start: usize, field_end: usize, original: &str) -> ShqlParseError {
    ShqlParseError::new(
        format!(
            "'{field}' is tested for a value and constrained again by {joined}. IS NULL and IS NOT NULL are each a \
             field's only condition: a field held to a value has one"
        ),
        field_start,
        field_end,
        original,
    )
}

/// Fold one end of a range into the range a field already had
///
/// A comparison names exactly one end, so this succeeds when the two conditions named
/// different ends and fails when they named the same one twice.
///
/// # Arguments
///
/// * `existing` - The range this field already had
/// * `next` - The range the second condition on this field named
/// * `field` - The name of the field being bounded, named in any error
/// * `field_start` - The start position of that field name in the original query string
/// * `field_end` - The end position of that field name in the original query string
/// * `original` - The original complete query string (used to render the error)
fn merge_ranges(
    existing: &mut WhereRange,
    next: WhereRange,
    field: &str,
    field_start: usize,
    field_end: usize,
    original: &str,
) -> Result<(), ShqlParseError> {
    // fold in the lower bound this condition named, if it named one
    if let Some(lower) = next.lower {
        // a range has one lower bound, so two of them is a query that means one of the pair
        if existing.lower.is_some() {
            return Err(two_bounds_error(
                field,
                "lower",
                field_start,
                field_end,
                original,
            ));
        }
        existing.lower = Some(lower);
    }
    // fold in the upper bound this condition named, if it named one
    if let Some(upper) = next.upper {
        // a range has one upper bound, so two of them is a query that means one of the pair
        if existing.upper.is_some() {
            return Err(two_bounds_error(
                field,
                "upper",
                field_start,
                field_end,
                original,
            ));
        }
        existing.upper = Some(upper);
    }
    Ok(())
}

/// Build the error for a field given the same end of a range twice
///
/// # Arguments
///
/// * `field` - The name of the field that was bounded twice
/// * `end` - Which end of the range was given twice, named in the error
/// * `field_start` - The start position of that field name in the original query string
/// * `field_end` - The end position of that field name in the original query string
/// * `original` - The original complete query string (used to render the error)
fn two_bounds_error(
    field: &str,
    end: &str,
    field_start: usize,
    field_end: usize,
    original: &str,
) -> ShqlParseError {
    ShqlParseError::new(
        format!(
            "'{}' is given two {} bounds by AND. A range has one {} bound, so write the tighter \
             of the two",
            field, end, end
        ),
        field_start,
        field_end,
        original,
    )
}

/// Parse the conditions making up a WHERE clause
///
/// Comparisons joined by `OR` are folded into the clause for the field they name, so a field
/// allowed to take several values comes back as one condition however it was written.
/// Comparisons joined by `AND` each constrain their own field.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
/// * `original` - The original complete query string (used to calculate positions)
///
/// # Returns
///
/// The conditions in this WHERE clause, in the order they were written
fn where_conditions<'a>(
    input: &mut &'a str,
    original: &'a str,
) -> Result<Vec<WhereClause>, ShqlParseError> {
    // consume the whitespace and the WHERE keyword, which the caller has already checked for
    let keyword: winnow::Result<(&str, &str, &str)> =
        (multispace1, winnow::ascii::Caseless("WHERE"), multispace1).parse_next(input);
    keyword.map_err(|_| {
        ShqlParseError::at_position(
            "Expected a WHERE clause",
            original.len() - input.len(),
            original,
        )
    })?;
    // parse the first of any comparisons in this query
    let first = comparison(input, original)?;
    let mut conditions = vec![Written { clause: first, end: original.len() - input.len() }];
    // continue to parse any comparisons chained onto this clause
    while let Some(joined) = connective(input) {
        // parse the comparison that keyword joined on
        let next = comparison(input, original)?;
        let end = original.len() - input.len();
        // place this comparison according to the keyword that joined it
        match joined {
            // AND constrains another field, so this is a condition of its own
            Connective::And => conditions.push(Written { clause: next, end }),
            // OR gives the field the previous comparison named another value it may take
            Connective::Or => {
                // the condition we just parsed is the one this OR extends
                let written = conditions
                    .last_mut()
                    .expect("a where clause always has a first condition");
                written.end = end;
                let previous = &mut written.clause;
                // an OR across two fields asks for rows outside any partition we named, and
                // the only access path is by partition key, so there is nothing to answer
                // the other side of it with
                if previous.field != next.field {
                    return Err(ShqlParseError::new(
                        format!(
                            "'{}' cannot be OR'd with '{}'. OR only joins conditions on the \
                             same field, where it means the same thing as IN",
                            previous.field, next.field
                        ),
                        next.field_start,
                        next.field_end,
                        original,
                    ));
                }
                // and a null test is its field's only condition
                if previous.is_null_test() || next.is_null_test() {
                    return Err(null_test_joined(&next.field, "OR", next.field_start, next.field_end, original));
                }
                // OR chooses between values, and two ranges are a union with no access path
                let (WhereConstraint::Values(kept), WhereConstraint::Values(added)) =
                    (&mut previous.constraint, next.constraint)
                else {
                    return Err(ShqlParseError::new(
                        format!(
                            "'{}' cannot be OR'd with a range. OR chooses between values for one \
                             field, and a union of ranges is not something shoal can read - bound \
                             the field from each end with AND instead",
                            next.field
                        ),
                        next.field_start,
                        next.field_end,
                        original,
                    ));
                };
                kept.extend(added);
            }
        }
    }
    // fold the conditions naming one field together, refusing every repeat but a range
    let mut conditions = merge_field_clauses(conditions, original)?;
    // drop any repeated value so a query naming one partition twice only reads it once
    for condition in &mut conditions {
        dedup_values(condition);
    }
    Ok(conditions)
}

/// Parse a LIMIT clause "LIMIT <number>"
///
/// Parses an optional LIMIT clause that restricts the number of results returned.
/// Note: Expects whitespace before LIMIT to already be consumed by the caller.
///
/// A limit that does not fit in a `usize` is a parse error rather than a panic.
///
/// # Arguments
///
/// * `input` - Mutable reference to the input string slice being parsed
fn limit_clause(input: &mut &str) -> winnow::Result<usize> {
    // parse the LIMIT keyword (case-insensitive)
    winnow::ascii::Caseless("LIMIT").parse_next(input)?;
    // skip any whitespace after LIMIT
    multispace1.parse_next(input)?;
    // parse the limit number, failing if it does not fit in a usize
    digit1
        .try_map(|digits: &str| digits.parse::<usize>().map_err(|_| InvalidNumber))
        .parse_next(input)
}

/// The projection a query named in place of a star
///
/// Whether the name is one the table declared is a question only the generated binder can
/// answer, so the offsets are carried alongside it for the error it raises when it is not.
#[derive(Debug, Clone)]
pub struct ParsedProjection {
    /// The name of the projection this query asked for
    pub name: String,
    /// The byte offset the name starts at in the original query
    pub start: usize,
    /// The byte offset just past the end of the name in the original query
    pub end: usize,
}

/// A parsed SELECT query
#[derive(Debug, Clone)]
pub struct ParsedSelect {
    /// The name of the table this query is for
    pub table_name: String,
    /// Where that name was written, for the error the binder raises when no table has it
    pub table_span: Span,
    /// The projection this query asked for, or None if it wrote a star
    pub projection: Option<ParsedProjection>,
    /// The aggregates it asks of its partitions, in the order written, or none for one of rows
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    pub aggregates: Vec<ParsedAggregate>,
    /// The uncategorized conditions in this query
    pub conditions: Vec<WhereClause>,
    /// Where the whole `WHERE` clause was written, for the error the binder raises when it names no partition key
    pub where_span: Span,
    /// Optional limit on the number of results to return
    pub limit: Option<usize>,
}

impl ParsedSelect {
    /// Parse a complete SHQL SELECT statement (returns intermediate representation)
    ///
    /// Parses a full SHQL SELECT query including the SELECT clause, optional WHERE clause,
    /// optional LIMIT clause, and optional semicolon terminator.
    ///
    /// `SELECT <aggregate>, ... FROM <table> WHERE ...` asks for the totals of the rows its keys and filters keep
    /// instead of the rows ([F195](../../../../docs/src/features/partition-totals.md)), and takes no `LIMIT`.
    ///
    /// # Arguments
    ///
    /// * `query` - The query to parse
    ///
    /// # Returns
    ///
    /// A ParsedSelect containing the table name, WHERE conditions, and optional LIMIT on success, or a parse error
    pub fn new(query: &str) -> Result<Self, ShqlParseError> {
        // create a mutable str for winnow to consume as it parses
        let mut parsable = query;
        // parse and consume any leading whitespace before the SELECT keyword
        ws.parse_next(&mut parsable)
            .map_err(|e| ShqlParseError::at_position(format!("Parse error: {}", e), 0, query))?;
        // remember where the SELECT keyword starts, so a bad projection can be pointed at
        //
        // the clause is parsed as a whole, so the offset of what it named is worked out from
        // what it consumed rather than being handed back by it
        let select_start = query.len() - parsable.len();
        // a paren after the first name is an aggregate's, which a projection's name never has
        let mut aggregates = Vec::new();
        let clause = if is_total(query) {
            parsable = &parsable["SELECT".len()..];
            // the aggregates, through their FROM, and then the table they are of
            aggregates = aggregate_list(&mut parsable, query)?;
            let _ = ws.parse_next(&mut parsable);
            identifier.parse_next(&mut parsable).map(|table| (None, table))
        } else {
            select_from.parse_next(&mut parsable)
        };
        let (projected, table_name) = clause.map_err(|e| {
            // what is left begins with the word the clause could not take, so that word alone is blamed
            let start = query.len() - parsable.len();
            ShqlParseError::new(
                format!("Expected SELECT <projection> FROM <table>: {}", e),
                start,
                start + word_len(parsable),
                query,
            )
        })?;
        // the table's name is the last thing that clause consumed, so it ends where parsing has got to
        let table_end = query.len() - parsable.len();
        let table_span = (table_end - table_name.len(), table_end);
        // find where a named projection was written, so a name no table declared can be shown
        let projection = projected.map(|name| {
            // the projection follows the SELECT keyword and the whitespace after it
            let after_select = select_start + "SELECT".len();
            let leading = query[after_select..].len() - query[after_select..].trim_start().len();
            let start = after_select + leading;
            ParsedProjection {
                end: start + name.len(),
                start,
                name,
            }
        });
        // bail out early with a descriptive error if there is no WHERE clause to parse, so a
        // missing clause does not get a generic failure from inside the WHERE parser
        if !starts_with_keyword(parsable.trim_start(), "WHERE") {
            return Err(ShqlParseError::at_position(
                "A WHERE clause is required, and it must constrain a partition key",
                query.len() - parsable.len(),
                query,
            ));
        }
        // remember where the clause starts, at its keyword rather than the whitespace before it
        let where_start = query.len() - parsable.trim_start().len();
        // parse the conditions making up the WHERE clause
        let conditions = where_conditions(&mut parsable, query)?;
        // the clause ends with its last comparison, not with any whitespace read looking for another
        let where_end = query[..query.len() - parsable.len()].trim_end().len();
        // parse any whitespace after the WHERE clause
        ws.parse_next(&mut parsable)
            .map_err(|e| ShqlParseError::at_position(format!("Parse error: {}", e), 0, query))?;
        // a total is one answer of every row its conditions keep, so neither clause that would cut or split it is taken
        if !aggregates.is_empty() {
            for (keyword, why) in [
                ("LIMIT", "A SELECT of aggregates takes no LIMIT: it answers one total of every row it keeps"),
                ("GROUP", "A SELECT of aggregates takes no GROUP BY: only a SCAN's are grouped"),
            ] {
                if starts_with_keyword(parsable, keyword) {
                    let start = query.len() - parsable.len();
                    return Err(ShqlParseError::new(why, start, start + keyword.len(), query));
                }
            }
        }
        // parse a LIMIT clause if one is present, reporting a malformed one rather than letting
        // it fall through and get reported as trailing input
        let limit = if starts_with_keyword(parsable, "LIMIT") {
            // record where the clause starts so we can point at it if it is malformed
            let limit_start = query.len() - parsable.len();
            // parse the clause, failing the whole query if the limit itself is unusable
            let parsed_limit = limit_clause(&mut parsable).map_err(|e| {
                ShqlParseError::at_position(
                    format!("Error parsing LIMIT clause: {}", e),
                    limit_start,
                    query,
                )
            })?;
            Some(parsed_limit)
        } else {
            None
        };
        // parse any whitespace after the LIMIT clause (or after WHERE if no LIMIT)
        let _ = ws.parse_next(&mut parsable);
        // optionally parse a semicolon terminator if present
        let _ = opt::<_, _, winnow::error::ContextError, _>(";").parse_next(&mut parsable);
        // parse any trailing whitespace after the optional semicolon
        let _ = ws.parse_next(&mut parsable);
        // reject anything left over so a malformed tail is not silently discarded
        if !parsable.is_empty() {
            return Err(ShqlParseError::at_position(
                format!("Unexpected trailing input: '{}'", parsable),
                query.len() - parsable.len(),
                query,
            ));
        }
        // return the successfully parsed query structure
        Ok(ParsedSelect {
            table_name,
            table_span,
            projection,
            aggregates,
            conditions,
            where_span: (where_start, where_end),
            limit,
        })
    }
}

/// A parsed SCAN statement: a table read whole, by its filter fields alone
///
/// `SCAN [<projection> FROM] <table> [WHERE <filter conditions>] [LIMIT <n>][;]`. A statement of its own, so a
/// `SELECT` that forgets its partition key is still an error and never quietly a scan
/// ([F146](../../../../docs/src/features/shql-scan.md)). Whether a condition names a filter field
/// is a question only the generated binder can answer, as for a select, and so is whether a name before a
/// `FROM` is one of the table's projections ([F197](../../../../docs/src/features/shql-scan-projection.md)).
///
/// `SCAN <aggregate>, ... FROM <table> [WHERE <filter conditions>][;]` asks an aggregate instead, each
/// page answering its part of it ([F156](../../../../docs/src/features/shard-aggregates.md)): `COUNT(*)`,
/// and `SUM`, `MIN`, `MAX` or `AVG` of a field. Whether a field aggregates is the binder's to say too.
///
/// `COUNT(<field>, ..)` counts the rows with a value for each field, `COUNT(DISTINCT <field>)` a field's
/// distinct values and `APPROX_COUNT_DISTINCT(<field>)` an estimate of them, and `GROUP BY <field>` after the
/// `WHERE` answers every aggregate for each value of a field
/// ([F191](../../../../docs/src/features/grouped-aggregates.md)), or for each values met together of several
/// ([F194](../../../../docs/src/features/group-by-several-fields.md)).
#[derive(Debug, Clone)]
pub struct ParsedScan {
    /// The name of the table this scan reads
    pub table_name: String,
    /// Where that name was written, for the error the binder raises when no table has it
    pub table_span: Span,
    /// The projection its rows are handed out as, or none for whole rows
    /// ([F197](../../../../docs/src/features/shql-scan-projection.md))
    pub projection: Option<ParsedProjection>,
    /// The uncategorized conditions of its WHERE clause, none when it has no clause
    pub conditions: Vec<WhereClause>,
    /// Optional limit on the number of rows to hand out
    pub limit: Option<usize>,
    /// The aggregates it asks, in the order written, or none for a scan of rows
    pub aggregates: Vec<ParsedAggregate>,
    /// The fields its aggregates are grouped by together, each once and in the order written, none for one total
    pub group_by: Vec<ParsedGroupBy>,
    /// For `SCAN <table> UNDER ..`, a declared order's placement value and bounds, none for a scan of the
    /// whole table ([F169](../../../../docs/src/features/shql-ordered-scan.md))
    pub ordered: Option<ParsedOrdered>,
}

/// An ordered SCAN's clauses before they are bound to a table's fields: `UNDER <placement field> = v[, ..]
/// [FROM <order field> = v[, ..]] [TO <order field> = v[, ..]] [ROWS]`
/// ([F169](../../../../docs/src/features/shql-ordered-scan.md))
///
/// Each clause is one field named once with `=`; which fields a table places and orders by is the
/// binder's to say, as a filter's is for a scan.
#[derive(Debug, Clone)]
pub struct ParsedOrdered {
    /// The placement fields' values, from `UNDER`
    pub under: Vec<WhereClause>,
    /// The order fields' values it reads from, inclusive, from `FROM`; none from the placement's first
    pub from: Vec<WhereClause>,
    /// The order fields' values it reads to, exclusive, from `TO`; none to the placement's last
    pub to: Vec<WhereClause>,
    /// Whether it asks for whole rows rather than entries, from `ROWS`
    pub rows: bool,
}

impl ParsedOrdered {
    /// One clause's value of a field, converted to the field's type, or none if no clause names it
    ///
    /// # Arguments
    ///
    /// * `clauses` - The clauses
    /// * `field` - The field
    /// * `query` - The statement, for pointing at an error
    ///
    /// # Errors
    ///
    /// A value the field's type cannot hold, pointing at it.
    pub fn value_of<T: serde::de::DeserializeOwned>(
        clauses: &[WhereClause],
        field: &str,
        query: &str,
    ) -> Result<Option<T>, ShqlParseError> {
        let Some(clause) = clauses.iter().find(|clause| clause.field == field) else {
            return Ok(None);
        };
        // every clause holds exactly one value, which its parse held
        let found = &clause.as_values().expect("an ordered clause holds one value")[0];
        found.value.read::<T>().map(Some).map_err(|error| {
            ShqlParseError::new(
                format!("'{field}' cannot hold this value: {error}"),
                found.start,
                found.end,
                query,
            )
        })
    }

    /// Refuse a clause naming a field outside a set, by name
    ///
    /// # Arguments
    ///
    /// * `clauses` - The clauses
    /// * `fields` - The fields they may name
    /// * `what` - What those fields are, for the error
    /// * `query` - The statement, for pointing at an error
    ///
    /// # Errors
    ///
    /// The first clause naming another field.
    pub fn only(clauses: &[WhereClause], fields: &[&str], what: &str, query: &str) -> Result<(), ShqlParseError> {
        match clauses.iter().find(|clause| !fields.contains(&clause.field.as_str())) {
            Some(clause) => Err(ShqlParseError::new(
                format!("'{}' is not {what}. Valid fields are: {fields:?}", clause.field),
                clause.field_start,
                clause.field_end,
                query,
            )),
            None => Ok(()),
        }
    }
}

/// Parse one of an ordered SCAN's clauses, its keyword already seen: `<field> = <value>[, ..]`, each field
/// once ([F169](../../../../docs/src/features/shql-ordered-scan.md))
///
/// # Arguments
///
/// * `input` - The statement from its keyword on
/// * `original` - The whole statement, for pointing at errors
/// * `keyword` - The clause's keyword
///
/// # Errors
///
/// A comparison other than `=`, several values for a field, or a field named twice.
fn ordered_clause<'a>(
    input: &mut &'a str,
    original: &'a str,
    keyword: &str,
) -> Result<Vec<WhereClause>, ShqlParseError> {
    // the keyword, past the same whitespace its caller looked past to find it, so the keyword's bytes are
    // where its length is taken (Resolved #437); then the first comparison and any after a comma
    *input = input.trim_start();
    if !starts_with_keyword(input, keyword) {
        return Err(ShqlParseError::at_position(
            format!("Expected {keyword}"),
            original.len() - input.len(),
            original,
        ));
    }
    *input = &input[keyword.len()..];
    *input = input.trim_start();
    let mut clauses: Vec<WhereClause> = Vec::new();
    loop {
        let clause = comparison(input, original)?;
        let single = clause.as_values().is_some_and(|values| values.len() == 1);
        if !single {
            return Err(ShqlParseError::new(
                format!("{keyword} names each field once with =: '{}' is given another way", clause.field),
                clause.field_start,
                clause.field_end,
                original,
            ));
        }
        if clauses.iter().any(|named| named.field == clause.field) {
            return Err(ShqlParseError::new(
                format!("{keyword} names '{}' twice", clause.field),
                clause.field_start,
                clause.field_end,
                original,
            ));
        }
        clauses.push(clause);
        let _ = ws.parse_next(input);
        if let Some(rest) = input.strip_prefix(',') {
            *input = rest;
            let _ = ws.parse_next(input);
            continue;
        }
        return Ok(clauses);
    }
}

/// A field a SCAN statement's aggregates are grouped by ([F191](../../../../docs/src/features/grouped-aggregates.md))
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedGroupBy {
    /// The field, as written
    pub field: String,
    /// Where it starts in the statement
    pub start: usize,
    /// Where it ends in the statement
    pub end: usize,
}

/// Parse a SCAN statement's `GROUP BY <field>[, ..]`, from its keyword on
/// ([F194](../../../../docs/src/features/group-by-several-fields.md))
///
/// # Arguments
///
/// * `input` - The statement from `GROUP` on
/// * `query` - The whole statement, for pointing at errors
///
/// # Errors
///
/// No `BY`, no field, one named twice, or more than a page groups by, each pointing at where it went wrong.
fn group_by(input: &mut &str, query: &str) -> Result<Vec<ParsedGroupBy>, ShqlParseError> {
    *input = &input["GROUP".len()..];
    let _ = ws.parse_next(input);
    if !starts_with_keyword(input, "BY") {
        return Err(ShqlParseError::at_position("Expected GROUP BY <field>", query.len() - input.len(), query));
    }
    *input = &input["BY".len()..];
    let mut fields: Vec<ParsedGroupBy> = Vec::new();
    loop {
        let _ = ws.parse_next(input);
        let start = query.len() - input.len();
        let field = identifier
            .parse_next(input)
            .map_err(|_| ShqlParseError::at_position("Expected GROUP BY <field>", start, query))?;
        let end = query.len() - input.len();
        // a field twice would name every group by one value written twice
        if fields.iter().any(|named| named.field == field) {
            return Err(ShqlParseError::new(format!("GROUP BY names '{field}' twice"), start, end, query));
        }
        // and a page has room to name so many
        if fields.len() == MAX_GROUP_FIELDS {
            return Err(ShqlParseError::new(
                format!("GROUP BY takes at most {MAX_GROUP_FIELDS} fields"),
                start,
                end,
                query,
            ));
        }
        fields.push(ParsedGroupBy { field, start, end });
        // another field after a comma, or the end of the clause
        let _ = ws.parse_next(input);
        match input.strip_prefix(',') {
            Some(rest) => *input = rest,
            None => return Ok(fields),
        }
    }
}

/// What one aggregate of a SCAN statement computes
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggregateFunction {
    /// `COUNT(*)`: the rows the scan keeps
    Count,
    /// `COUNT(field)`: the rows that have a value for a field, and those that have none (F191)
    CountOf,
    /// `COUNT(DISTINCT field)`: a field's distinct values (F191)
    CountDistinct,
    /// `APPROX_COUNT_DISTINCT(field)`: an estimate of a field's distinct values (F191)
    ApproxCountDistinct,
    /// `SUM(field)`: the sum of a field's values
    Sum,
    /// `MIN(field)`: the least of them
    Min,
    /// `MAX(field)`: the greatest of them
    Max,
    /// `AVG(field)`: their sum over the rows that had one
    Avg,
}

impl AggregateFunction {
    /// Every name a function is spelled by, in the order they are offered in
    pub(crate) const NAMED: [(&'static str, Self); 6] = [
        ("COUNT", AggregateFunction::Count),
        ("SUM", AggregateFunction::Sum),
        ("MIN", AggregateFunction::Min),
        ("MAX", AggregateFunction::Max),
        ("AVG", AggregateFunction::Avg),
        ("APPROX_COUNT_DISTINCT", AggregateFunction::ApproxCountDistinct),
    ];

    /// The function a name spells, ignoring case
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::NAMED
            .iter()
            .find(|(spelled, _)| spelled.eq_ignore_ascii_case(name))
            .map(|(_, function)| *function)
    }

    /// The function's name, as SHQL spells it
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            AggregateFunction::Count | AggregateFunction::CountOf | AggregateFunction::CountDistinct => "COUNT",
            AggregateFunction::ApproxCountDistinct => "APPROX_COUNT_DISTINCT",
            AggregateFunction::Sum => "SUM",
            AggregateFunction::Min => "MIN",
            AggregateFunction::Max => "MAX",
            AggregateFunction::Avg => "AVG",
        }
    }
}

/// One aggregate a SCAN statement asks: a function, and the field it is over, none for `COUNT(*)`
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ParsedAggregate {
    /// What it computes
    pub function: AggregateFunction,
    /// The field it is over, as written
    pub field: Option<String>,
    /// Where its call starts in the statement
    pub start: usize,
    /// Where its call ends in the statement, past its closing parenthesis
    pub end: usize,
}

impl ParsedAggregate {
    /// The aggregate as SHQL spells it, a column's heading
    #[must_use]
    pub fn heading(&self) -> String {
        // a distinct count says so inside its call, as it was written
        let distinct = match self.function {
            AggregateFunction::CountDistinct => "DISTINCT ",
            _ => "",
        };
        format!(
            "{}({distinct}{})",
            self.function.name(),
            self.field.as_deref().unwrap_or("*")
        )
    }
}

/// The most aggregates one SCAN statement may name, past any page's terms, so a statement is refused here
/// rather than read without end
const MAX_PARSED_AGGREGATES: usize = 64;

/// Parse the aggregates a SCAN or a SELECT statement asks, up to and through its `FROM`
///
/// # Arguments
///
/// * `input` - The statement from its first aggregate on
/// * `query` - The whole statement, for pointing at errors
///
/// # Errors
///
/// A function it does not know, a `*` where a function takes a field, several fields where one takes one, an
/// unclosed call, too many aggregates, or no `FROM` after them, each pointing at where it went wrong.
fn aggregate_list(input: &mut &str, query: &str) -> Result<Vec<ParsedAggregate>, ShqlParseError> {
    let mut aggregates = Vec::new();
    loop {
        let _ = ws.parse_next(input);
        // the function's name, one of the six
        let start = query.len() - input.len();
        let name = identifier.parse_next(input).map_err(|_| {
            ShqlParseError::at_position("Expected COUNT, SUM, MIN, MAX, AVG or APPROX_COUNT_DISTINCT", start, query)
        })?;
        let function = AggregateFunction::from_name(&name).ok_or_else(|| {
            ShqlParseError::at_position(
                format!("{name} is not COUNT, SUM, MIN, MAX, AVG or APPROX_COUNT_DISTINCT"),
                start,
                query,
            )
        })?;
        // its argument in parentheses: a star or fields for a count, a field for every other
        let _ = ws.parse_next(input);
        let open = query.len() - input.len();
        *input = input
            .strip_prefix('(')
            .ok_or_else(|| ShqlParseError::at_position(format!("Expected ( after {name}"), open, query))?;
        let _ = ws.parse_next(input);
        let argument = query.len() - input.len();
        // what its call names: nothing for a star, or each field and where it is
        let mut function = function;
        let mut fields: Vec<(String, usize, usize)> = Vec::new();
        if let Some(rest) = input.strip_prefix('*') {
            if function != AggregateFunction::Count {
                return Err(ShqlParseError::at_position(
                    format!("{} takes a field, not *", function.name()),
                    argument,
                    query,
                ));
            }
            *input = rest;
        } else {
            // DISTINCT before a field, which a field of that name is not
            if function == AggregateFunction::Count && starts_with_keyword(input, "DISTINCT") {
                let mut rest = input["DISTINCT".len()..].trim_start();
                if identifier.parse_next(&mut rest).is_ok() {
                    function = AggregateFunction::CountDistinct;
                    *input = &input["DISTINCT".len()..];
                }
            }
            if function == AggregateFunction::Count {
                function = AggregateFunction::CountOf;
            }
            loop {
                let _ = ws.parse_next(input);
                let at = query.len() - input.len();
                let field = identifier
                    .parse_next(input)
                    .map_err(|_| ShqlParseError::at_position("Expected a field or *", at, query))?;
                fields.push((field, at, query.len() - input.len()));
                let _ = ws.parse_next(input);
                let Some(rest) = input.strip_prefix(',') else {
                    break;
                };
                // a count of rows takes several fields, each counted by itself, and nothing else does
                if function != AggregateFunction::CountOf {
                    return Err(ShqlParseError::at_position(
                        format!("{} takes one field here", function.name()),
                        query.len() - input.len(),
                        query,
                    ));
                }
                *input = rest;
            }
        }
        let _ = ws.parse_next(input);
        let close = query.len() - input.len();
        *input = input
            .strip_prefix(')')
            .ok_or_else(|| ShqlParseError::at_position("Expected )", close, query))?;
        let end = query.len() - input.len();
        // several fields are as many counts, each pointing at its own field
        let several = fields.len() > 1;
        if fields.is_empty() {
            aggregates.push(ParsedAggregate {
                function,
                field: None,
                start,
                end,
            });
        }
        aggregates.extend(fields.into_iter().map(|(field, from, to)| ParsedAggregate {
            function,
            field: Some(field),
            start: if several { from } else { start },
            end: if several { to } else { end },
        }));
        if aggregates.len() > MAX_PARSED_AGGREGATES {
            return Err(ShqlParseError::at_position(
                format!("A statement names at most {MAX_PARSED_AGGREGATES} aggregates"),
                start,
                query,
            ));
        }
        // another after a comma, or the end of the list
        let _ = ws.parse_next(input);
        match input.strip_prefix(',') {
            Some(rest) => *input = rest,
            None => break,
        }
    }
    // the table they are of
    let from = query.len() - input.len();
    if !starts_with_keyword(input, "FROM") {
        return Err(ShqlParseError::at_position(
            "Expected FROM <table> after the aggregates",
            from,
            query,
        ));
    }
    *input = &input["FROM".len()..];
    Ok(aggregates)
}

/// Split the `AT <level>` a statement may open with from the statement it names a latency level for
///
/// `AT CRITICAL`, `AT STANDARD` or `AT BULK`, in any case, goes before any statement, a `SELECT`, a `SCAN` or a
/// `LIST`, and asks for it at that level; a statement without one runs at its kind's default
/// ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)). The statement after it is returned as a
/// slice of the query, so a caller parses it as it parsed every statement before levels, and shifts what that parse
/// refuses back onto the whole query with [`within`].
///
/// # Arguments
///
/// * `query` - The statement, with or without a level before it
///
/// # Errors
///
/// An `AT` followed by anything but a level's name, or by no statement, pointing at where it went wrong.
///
/// # Examples
///
/// ```
/// use shoal_proto::shared::levels::LatencyLevel;
/// use shoal_proto::shared::queries::parser::latency_prefix;
///
/// let (level, rest) = latency_prefix("AT bulk SCAN Movie").unwrap();
/// assert_eq!(level, Some(LatencyLevel::Bulk));
/// assert_eq!(rest.trim(), "SCAN Movie");
/// assert_eq!(latency_prefix("SCAN Movie").unwrap().0, None);
/// assert!(latency_prefix("AT soon SCAN Movie").is_err());
/// ```
pub fn latency_prefix(query: &str) -> Result<(Option<LatencyLevel>, &str), ShqlParseError> {
    // a statement that opens with no AT names no level, and is the whole statement
    let trimmed = query.trim_start();
    if !starts_with_keyword(trimmed, "AT") {
        return Ok((None, query));
    }
    // the word after the AT, which has to name a level
    let after = trimmed["AT".len()..].trim_start();
    let start = query.len() - after.len();
    let word_len = after.find(char::is_whitespace).unwrap_or(after.len());
    let word = &after[..word_len];
    let level = LatencyLevel::parse(word).map_err(|_| {
        ShqlParseError::new(
            format!("AT names a latency level, CRITICAL, STANDARD or BULK, and {word:?} is none"),
            start,
            start + word_len,
            query,
        )
    })?;
    // and a statement after it, since a level alone asks for nothing
    let rest = &after[word_len..];
    if rest.trim().is_empty() {
        return Err(ShqlParseError::at_position(
            "Expected a statement after AT <level>",
            query.len(),
            query,
        ));
    }
    Ok((Some(level), rest))
}

/// A refusal of the statement after an `AT <level>`, moved onto the whole query it was cut from
///
/// # Arguments
///
/// * `error` - What parsing the statement after the prefix refused
/// * `query` - The whole query, prefix included
/// * `rest` - The statement after the prefix, a slice of `query` that [`latency_prefix`] returned
#[must_use]
pub fn within(mut error: ShqlParseError, query: &str, rest: &str) -> ShqlParseError {
    // the statement is the query's tail, so every position in it is the prefix's length further on
    let offset = query.len() - rest.len();
    error.start += offset;
    error.end += offset;
    error.input = query.to_string();
    error
}

/// Whether a statement is a SELECT of aggregates, which is answered with a total and not with rows
/// ([F195](../../../../docs/src/features/partition-totals.md))
///
/// # Arguments
///
/// * `query` - The statement
#[must_use]
pub fn is_total(query: &str) -> bool {
    let query = query.trim_start();
    if !starts_with_keyword(query, "SELECT") {
        return false;
    }
    // a call where a projection's name would be
    let mut rest = query["SELECT".len()..].trim_start();
    identifier.parse_next(&mut rest).is_ok() && rest.trim_start().starts_with('(')
}

/// Whether a statement is a SCAN, by its first keyword
///
/// # Arguments
///
/// * `query` - The statement
#[must_use]
pub fn is_scan(query: &str) -> bool {
    starts_with_keyword(query.trim_start(), "SCAN")
}

/// Whether a statement is an ordered SCAN, `SCAN <table> UNDER ..`, of a declared order
/// ([F169](../../../../docs/src/features/shql-ordered-scan.md))
///
/// # Arguments
///
/// * `query` - The statement
#[must_use]
pub fn is_ordered_scan(query: &str) -> bool {
    // a SCAN whose word after its table is UNDER, read without parsing the rest
    let Some(rest) = query.trim_start().get(4..) else {
        return false;
    };
    if !is_scan(query) {
        return false;
    }
    let mut rest = rest.trim_start();
    if identifier.parse_next(&mut rest).is_err() {
        return false;
    }
    starts_with_keyword(rest.trim_start(), "UNDER")
}

/// Parse a SCAN statement's `<projection> FROM`, taking nothing where its first name is a table's
///
/// # Arguments
///
/// * `input` - What is left of the statement after its keyword and the whitespace after that
/// * `query` - The statement, for where the name was written
fn scan_projection(input: &mut &str, query: &str) -> Option<ParsedProjection> {
    // the name is a projection's only once a FROM is seen after it, so nothing is taken until then
    let mut rest = *input;
    let start = query.len() - rest.len();
    let name = identifier.parse_next(&mut rest).ok()?;
    let end = query.len() - rest.len();
    // the FROM is a word of its own
    if !rest.starts_with(char::is_whitespace) {
        return None;
    }
    let after = rest.trim_start();
    if !starts_with_keyword(after, "FROM") {
        return None;
    }
    // the table's name is what follows, past the whitespace after the FROM
    *input = after["FROM".len()..].trim_start();
    Some(ParsedProjection { name, start, end })
}

impl ParsedScan {
    /// Parse a complete SHQL SCAN statement (returns intermediate representation)
    ///
    /// # Arguments
    ///
    /// * `query` - The statement to parse
    ///
    /// # Errors
    ///
    /// A statement that is not a scan, names no table, has a malformed WHERE or LIMIT clause, or
    /// has anything after them, each pointing at where it went wrong.
    pub fn new(query: &str) -> Result<Self, ShqlParseError> {
        // create a mutable str for winnow to consume as it parses
        let mut parsable = query;
        // parse and consume any leading whitespace before the SCAN keyword
        ws.parse_next(&mut parsable)
            .map_err(|e| ShqlParseError::at_position(format!("Parse error: {}", e), 0, query))?;
        // the keyword itself, as a whole word
        if !starts_with_keyword(parsable, "SCAN") {
            return Err(ShqlParseError::at_position(
                "Expected SCAN <table>",
                query.len() - parsable.len(),
                query,
            ));
        }
        parsable = &parsable["SCAN".len()..];
        let _ = ws.parse_next(&mut parsable);
        // an aggregate's list, known by the parenthesis after its first name, which a table's name never has
        let aggregates = {
            let mut probe = parsable;
            if identifier.parse_next(&mut probe).is_ok() && probe.trim_start().starts_with('(') {
                aggregate_list(&mut parsable, query)?
            } else {
                Vec::new()
            }
        };
        let _ = ws.parse_next(&mut parsable);
        // a projection, known by the FROM right after its name, which no table's name has: an ordered scan's comes
        // only after its UNDER (F197)
        let projection = if aggregates.is_empty() { scan_projection(&mut parsable, query) } else { None };
        // the table it reads
        let table_start = query.len() - parsable.len();
        let table_name = identifier.parse_next(&mut parsable).map_err(|e| {
            ShqlParseError::at_position(format!("Expected SCAN <table>: {}", e), table_start, query)
        })?;
        let table_span = (table_start, query.len() - parsable.len());
        // a declared order's placement value and bounds, which name no filter and no aggregate (F169)
        let ordered = if starts_with_keyword(parsable.trim_start(), "UNDER") {
            let at = query.len() - parsable.len();
            if !aggregates.is_empty() {
                return Err(ShqlParseError::at_position(
                    "An ordered SCAN hands out entries or rows, never an aggregate",
                    at,
                    query,
                ));
            }
            // nor are its rows cut to a projection's fields: an entry is what it has in place of one
            if projection.is_some() {
                return Err(ShqlParseError::at_position(
                    "An ordered SCAN hands out entries or whole rows, never a projection",
                    query.len() - parsable.trim_start().len(),
                    query,
                ));
            }
            let under = ordered_clause(&mut parsable, query, "UNDER")?;
            let from = match starts_with_keyword(parsable.trim_start(), "FROM") {
                true => ordered_clause(&mut parsable, query, "FROM")?,
                false => Vec::new(),
            };
            let to = match starts_with_keyword(parsable.trim_start(), "TO") {
                true => ordered_clause(&mut parsable, query, "TO")?,
                false => Vec::new(),
            };
            let _ = ws.parse_next(&mut parsable);
            // ROWS may end the statement, or come before its semicolon or its LIMIT
            let rows = parsable
                .get(.."ROWS".len())
                .is_some_and(|found| found.eq_ignore_ascii_case("ROWS"))
                && parsable["ROWS".len()..]
                    .chars()
                    .next()
                    .is_none_or(|next| next.is_whitespace() || next == ';');
            if rows {
                parsable = &parsable["ROWS".len()..];
            }
            if starts_with_keyword(parsable.trim_start(), "WHERE") {
                return Err(ShqlParseError::at_position(
                    "An ordered SCAN reads its range whole: it takes no WHERE",
                    query.len() - parsable.trim_start().len(),
                    query,
                ));
            }
            Some(ParsedOrdered { under, from, to, rows })
        } else {
            None
        };
        // a WHERE clause is optional: a scan with none reads every row. The clause's own parser
        // takes the whitespace before its keyword
        let conditions = if starts_with_keyword(parsable.trim_start(), "WHERE") {
            where_conditions(&mut parsable, query)?
        } else {
            Vec::new()
        };
        let _ = ws.parse_next(&mut parsable);
        // the fields its aggregates are grouped by, which a scan of rows has none to group (F191)
        let group_by = if starts_with_keyword(parsable, "GROUP") {
            if aggregates.is_empty() {
                return Err(ShqlParseError::at_position(
                    "GROUP BY groups aggregates: SCAN COUNT(*) FROM <table> GROUP BY <field>",
                    query.len() - parsable.len(),
                    query,
                ));
            }
            group_by(&mut parsable, query)?
        } else {
            Vec::new()
        };
        let _ = ws.parse_next(&mut parsable);
        // parse a LIMIT clause if one is present, reporting a malformed one rather than letting
        // it fall through and get reported as trailing input
        let limit = if starts_with_keyword(parsable, "LIMIT") {
            let limit_start = query.len() - parsable.len();
            // an aggregate hands out one total, which no limit cuts
            if !aggregates.is_empty() {
                return Err(ShqlParseError::at_position(
                    "An aggregate takes no LIMIT: it hands out its whole total",
                    limit_start,
                    query,
                ));
            }
            let parsed_limit = limit_clause(&mut parsable).map_err(|e| {
                ShqlParseError::at_position(
                    format!("Error parsing LIMIT clause: {}", e),
                    limit_start,
                    query,
                )
            })?;
            Some(parsed_limit)
        } else {
            None
        };
        // an optional semicolon, and nothing after it
        let _ = ws.parse_next(&mut parsable);
        let _ = opt::<_, _, winnow::error::ContextError, _>(";").parse_next(&mut parsable);
        let _ = ws.parse_next(&mut parsable);
        if !parsable.is_empty() {
            return Err(ShqlParseError::at_position(
                format!("Unexpected trailing input: '{}'", parsable),
                query.len() - parsable.len(),
                query,
            ));
        }
        Ok(ParsedScan {
            table_name,
            table_span,
            projection,
            conditions,
            limit,
            aggregates,
            group_by,
            ordered,
        })
    }
}

/// Whether a statement is a LIST, by its first keyword
/// ([F160](../../../../docs/src/features/shql-list.md))
///
/// # Arguments
///
/// * `query` - The statement
#[must_use]
pub fn is_list(query: &str) -> bool {
    starts_with_keyword(query.trim_start(), "LIST")
}

/// A SHQL `LIST <bucket> [LIMIT n][;]` statement, before its bucket is bound to a schema's
/// ([F160](../../../../docs/src/features/shql-list.md))
///
/// A listing of a bucket's live objects, a page at a time, in no order: a statement of its own, as
/// `SCAN` is, naming a bucket by its marker's name and nothing a table has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedList {
    /// The name of the bucket this lists, its marker's
    pub bucket_name: String,
    /// Where the bucket's name starts in the statement, and where it ends, for an error naming it
    pub bucket_span: (usize, usize),
    /// Optional limit on the number of objects to hand out
    pub limit: Option<usize>,
}

impl ParsedList {
    /// Parse a complete SHQL LIST statement
    ///
    /// # Arguments
    ///
    /// * `query` - The statement to parse
    ///
    /// # Errors
    ///
    /// A statement that is not a listing, names no bucket, has a malformed LIMIT clause, or has
    /// anything after it, each pointing at where it went wrong.
    pub fn new(query: &str) -> Result<Self, ShqlParseError> {
        // create a mutable str for winnow to consume as it parses
        let mut parsable = query;
        // parse and consume any leading whitespace before the LIST keyword
        ws.parse_next(&mut parsable)
            .map_err(|e| ShqlParseError::at_position(format!("Parse error: {}", e), 0, query))?;
        // the keyword itself, as a whole word
        if !starts_with_keyword(parsable, "LIST") {
            return Err(ShqlParseError::at_position(
                "Expected LIST <bucket>",
                query.len() - parsable.len(),
                query,
            ));
        }
        parsable = &parsable["LIST".len()..];
        let _ = ws.parse_next(&mut parsable);
        // the bucket it lists
        let bucket_start = query.len() - parsable.len();
        let bucket_name = identifier.parse_next(&mut parsable).map_err(|e| {
            ShqlParseError::at_position(format!("Expected LIST <bucket>: {}", e), bucket_start, query)
        })?;
        let bucket_end = query.len() - parsable.len();
        let _ = ws.parse_next(&mut parsable);
        // parse a LIMIT clause if one is present, reporting a malformed one rather than letting it
        // fall through and get reported as trailing input
        let limit = if starts_with_keyword(parsable, "LIMIT") {
            let limit_start = query.len() - parsable.len();
            let parsed_limit = limit_clause(&mut parsable).map_err(|e| {
                ShqlParseError::at_position(format!("Error parsing LIMIT clause: {}", e), limit_start, query)
            })?;
            Some(parsed_limit)
        } else {
            None
        };
        // an optional semicolon, and nothing after it
        let _ = ws.parse_next(&mut parsable);
        let _ = opt::<_, _, winnow::error::ContextError, _>(";").parse_next(&mut parsable);
        let _ = ws.parse_next(&mut parsable);
        if !parsable.is_empty() {
            return Err(ShqlParseError::at_position(
                format!("Unexpected trailing input: '{}'", parsable),
                query.len() - parsable.len(),
                query,
            ));
        }
        Ok(ParsedList {
            bucket_name,
            bucket_span: (bucket_start, bucket_end),
            limit,
        })
    }
}
