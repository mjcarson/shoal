//! SHQL's writes: `INSERT`, `UPDATE` and `DELETE` ([F172](../../../../../docs/src/features/shql-writes.md)), and
//! the `IF` that holds one to the row it was meant for ([F173](../../../../../docs/src/features/shql-conditions.md))
//!
//! A write is a [`ParsedWrite`]: a table, and fields paired with values. It comes from text by
//! [`ParsedWrite::new`], or is built with no text at all, as an import builds one, and either way it prints
//! back as the statement it is. What it means to a schema is `QuerySupport::bind_write`'s to say, whose
//! generated half is built out of [`check_insert`], [`check_update`], [`check_delete`], [`read_field`],
//! [`read_set_field`] and [`read_condition_field`], and answers a [`BoundWrite`].
//!
//! # Grammar
//!
//! ```text
//! write   := ws ( insert | update | delete ) [ws ";"] ws eof
//! insert  := "INSERT" ws1 "INTO" ws1 identifier ws "(" name { "," name } ")" ws "VALUES" ws "(" literal { "," literal } ")" [ ws "IF" ws1 "NOT" ws1 "EXISTS" ]
//! update  := "UPDATE" ws1 identifier ws1 "SET" ws1 assign { "," assign } ws "WHERE" ws1 key [ "IF" ws1 held ]
//! delete  := "DELETE" ws1 "FROM" ws1 identifier ws1 "WHERE" ws1 key [ "IF" ws1 held ]
//! key     := assign { "AND" assign }
//! held    := assign { "AND" assign }
//! assign  := ws identifier ws "=" ws literal ws
//! literal := value | "[" [ literal { "," literal } ] "]" | "{" [ string ":" literal { "," string ":" literal } ] "}"
//! ```
//!
//! `value` is a read's literal. A key names every partition field, and in a sorted table every sort field,
//! which is the binder's to check since only it knows them. An `IF` names filter fields, which is its to check too.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::DeserializeOwned;
use winnow::prelude::*;

use super::{
    ColumnInfo, ColumnRole, Literal, RefusedNumber, field_roles, identifier, is_ident_continue, rename, starts_with_in,
    string_literal, value, ws,
};
use crate::client::{ShqlFix, ShqlParseError};
use crate::shared::queries::{Conditional, ConditionalWrite};
use crate::shared::traits::TableSchemaSupport;

#[cfg(test)]
mod tests;

/// The most lists and maps a write's literal may nest inside one another
///
/// A literal is read by a function that calls itself for each one, so an uncapped one would overflow the
/// stack of whatever parsed it. No row nests near this deep.
pub const LITERAL_NESTING_CAP: usize = 32;

/// Where something was written in a statement, as the byte offsets it starts and ends at
pub type Span = (usize, usize);

/// Why a write could not be parsed or bound, and the part of the statement to blame where one is known
///
/// A statement built with no text has no part to point at, so the span is optional where a
/// [`ShqlParseError`]'s is not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteError {
    /// What went wrong
    pub message: String,
    /// The part of the statement to blame, if it has text and one part of it is
    pub span: Option<Span>,
    /// The one rewrite this refusal asks for, if it asks for one
    pub fix: Option<ShqlFix>,
}

impl WriteError {
    /// Create an error blaming a part of the statement
    ///
    /// # Arguments
    ///
    /// * `message` - What went wrong
    /// * `span` - The part to blame, if one is known
    pub fn new<M: Into<String>>(message: M, span: Option<Span>) -> Self {
        WriteError {
            message: message.into(),
            span,
            fix: None,
        }
    }

    /// Offer a fix with this error, or none
    ///
    /// # Arguments
    ///
    /// * `fix` - The rewrite this refusal asks for, if it asks for one
    #[must_use]
    pub fn with_fix(mut self, fix: Option<ShqlFix>) -> Self {
        self.fix = fix;
        self
    }

    /// Turn this into the error a parse gives, pointing into the text it came from
    ///
    /// An error that blames no part of the statement is given all of it.
    ///
    /// # Arguments
    ///
    /// * `statement` - The text of the statement
    #[must_use]
    pub fn into_parse_error(self, statement: &str) -> ShqlParseError {
        // blame the whole statement when nothing narrower is known
        let (start, end) = self.span.unwrap_or((0, statement.len()));
        ShqlParseError::new(self.message, start, end, statement).with_fix(self.fix)
    }
}

impl fmt::Display for WriteError {
    /// Write what went wrong
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for WriteError {}

/// A field a write names and the value it gives it
///
/// Two are equal when they name the same field and value, wherever either was written.
#[derive(Debug, Clone)]
pub struct WriteField {
    /// The name of the field
    pub name: String,
    /// The value it is given
    pub value: Literal,
    /// Where the name was written, if this came from text
    pub name_span: Option<Span>,
    /// Where the value was written, if this came from text
    pub value_span: Option<Span>,
}

impl WriteField {
    /// Name a field and its value, with no text behind either
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the field
    /// * `value` - The value it is given
    pub fn new<N: Into<String>, V: Into<Literal>>(name: N, value: V) -> Self {
        WriteField {
            name: name.into(),
            value: value.into(),
            name_span: None,
            value_span: None,
        }
    }
}

impl PartialEq for WriteField {
    /// Whether two fields say the same thing, wherever each was written
    ///
    /// # Arguments
    ///
    /// * `other` - The field to compare against
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.value == other.value
    }
}

/// The table a write names
///
/// Two are equal when they name the same table, wherever either was written.
#[derive(Debug, Clone)]
pub struct WriteTable {
    /// The name of the table, its row's Rust struct name
    pub name: String,
    /// Where the name was written, if this came from text
    pub span: Option<Span>,
}

impl<N: Into<String>> From<N> for WriteTable {
    /// Name a table with no text behind it
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the table
    fn from(name: N) -> Self {
        WriteTable {
            name: name.into(),
            span: None,
        }
    }
}

impl PartialEq for WriteTable {
    /// Whether two name the same table, wherever each was written
    ///
    /// # Arguments
    ///
    /// * `other` - The table to compare against
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

/// An `INSERT` of one row
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedInsert {
    /// The table the row goes in
    pub table: WriteTable,
    /// The row's fields, in the order they were named
    pub fields: Vec<WriteField>,
    /// Whether the row goes in only if no row has its key, which is `IF NOT EXISTS`
    pub if_absent: bool,
}

/// An `UPDATE` of one row
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedUpdate {
    /// The table the row is in
    pub table: WriteTable,
    /// The fields it sets, in the order they were named
    pub set: Vec<WriteField>,
    /// The fields of the row's key, in the order they were named
    pub key: Vec<WriteField>,
    /// The filter fields its `IF` holds the row to, in the order they were named; empty is no condition at all
    pub condition: Vec<WriteField>,
}

/// A `DELETE` of one row
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedDelete {
    /// The table the row is in
    pub table: WriteTable,
    /// The fields of the row's key, in the order they were named
    pub key: Vec<WriteField>,
    /// The filter fields its `IF` holds the row to, in the order they were named; empty is no condition at all
    pub condition: Vec<WriteField>,
}

/// A SHQL write, before it is bound to a schema
///
/// # Examples
///
/// ```
/// use shoal_proto::shared::queries::parser::ParsedWrite;
///
/// let write = ParsedWrite::new("update Movie set overview = 'it''s good' where id = 550;")?;
///
/// assert_eq!(write.table().name, "Movie");
/// assert_eq!(write.to_string(), "UPDATE Movie SET overview = 'it''s good' WHERE id = 550");
/// # Ok::<(), shoal_proto::client::ShqlParseError>(())
/// ```
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedWrite {
    /// Put a row in
    Insert(ParsedInsert),
    /// Set some fields of a row
    Update(ParsedUpdate),
    /// Take a row out
    Delete(ParsedDelete),
}

/// A write bound to its table's typed query, on its own or with the condition its `IF` asked for
///
/// The generated binders answer this rather than the typed query alone, so whoever sends one cannot leave its
/// condition behind ([F173](../../../../../docs/src/features/shql-conditions.md)).
#[derive(Debug, Clone)]
pub enum BoundWrite<Q: ConditionalWrite> {
    /// A write applied whatever row is stored under its key
    Plain(Q),
    /// A write applied only if the row stored under its key is as its condition says
    Conditional(Conditional<Q>),
}

impl<Q: ConditionalWrite> BoundWrite<Q> {
    /// Turn this into the query kinds of its schema
    #[must_use]
    pub fn into_query<K: From<Q> + From<Conditional<Q>>>(self) -> K {
        // each is converted the way a caller's own typed write is
        match self {
            BoundWrite::Plain(write) => write.into(),
            BoundWrite::Conditional(write) => write.into(),
        }
    }
}

/// Whether a statement is a write, by its first keyword
///
/// # Arguments
///
/// * `statement` - The statement
#[must_use]
pub fn is_write(statement: &str) -> bool {
    // a keyword here is a whole word, so a bare `DELETE` is a malformed write rather than a malformed read
    let mut input = statement.trim_start();
    ["INSERT", "UPDATE", "DELETE"]
        .iter()
        .any(|keyword| take_keyword(&mut input, keyword))
}

/// Consume a keyword if the input starts with it as a whole word
///
/// # Arguments
///
/// * `input` - The text left to parse
/// * `keyword` - The keyword to look for, in any case
fn take_keyword(input: &mut &str, keyword: &str) -> bool {
    // take as many bytes as the keyword has, bailing out where they end inside a character
    let Some(found) = input.get(..keyword.len()) else {
        return false;
    };
    let rest = &input[keyword.len()..];
    // a longer identifier that starts with the keyword is not it
    if !found.eq_ignore_ascii_case(keyword) || rest.starts_with(is_ident_continue) {
        return false;
    }
    *input = rest;
    true
}

/// A clause of a write that joins fields and their values by `AND`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Matching {
    /// The `WHERE`, which names the row's key
    Key,
    /// The `IF`, which names what the row has to hold
    Condition,
}

impl Matching {
    /// What an error says was expected where a field of this clause goes
    fn field(self) -> &'static str {
        match self {
            Matching::Key => "a field of the row's key",
            Matching::Condition => "a field to hold the row to",
        }
    }

    /// Say why this clause takes a field by `=` alone
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the field
    fn equals_alone(self, name: &str) -> String {
        let why = match self {
            Matching::Key => "A write names one row",
            Matching::Condition => "An IF holds each field to one value",
        };
        format!("{why}, so '{name}' takes '=' and one value, never a range or a list of them")
    }

    /// Say why this clause takes no `OR`
    fn and_alone(self) -> &'static str {
        match self {
            Matching::Key => "A write names one row, so its WHERE takes AND and never OR",
            Matching::Condition => {
                "An IF holds a row to every field it names, so it takes AND and never OR"
            }
        }
    }
}

/// A statement part way through being parsed
struct Reader<'a> {
    /// The whole statement, which every offset is into
    original: &'a str,
    /// What is left of it to parse
    input: &'a str,
}

impl<'a> Reader<'a> {
    /// The byte offset parsing has got to
    fn at(&self) -> usize {
        self.original.len() - self.input.len()
    }

    /// Skip any whitespace
    fn skip(&mut self) {
        // this matches nothing at all too, so it cannot fail
        let _ = ws.parse_next(&mut self.input);
    }

    /// Build an error pointing at the next character
    ///
    /// # Arguments
    ///
    /// * `message` - What went wrong
    fn error<M: Into<String>>(&self, message: M) -> ShqlParseError {
        // the span covers the one character that is wrong, or nothing at the statement's end
        let start = self.at();
        let end = start + self.input.chars().next().map_or(0, char::len_utf8);
        ShqlParseError::new(message, start, end, self.original)
    }

    /// Consume a keyword, or say what was expected
    ///
    /// # Arguments
    ///
    /// * `keyword` - The keyword to consume
    /// * `expected` - What the error says was expected
    fn keyword(&mut self, keyword: &str, expected: &str) -> Result<(), ShqlParseError> {
        // whitespace may always come before a keyword
        self.skip();
        if take_keyword(&mut self.input, keyword) {
            Ok(())
        } else {
            Err(self.error(format!("Expected {expected}")))
        }
    }

    /// Consume a character if it is next, skipping any whitespace before it
    ///
    /// # Arguments
    ///
    /// * `wanted` - The character to consume
    fn take(&mut self, wanted: char) -> bool {
        self.skip();
        // step past the character only when it is there
        match self.input.strip_prefix(wanted) {
            Some(rest) => {
                self.input = rest;
                true
            }
            None => false,
        }
    }

    /// Parse a name and the span it was written at
    ///
    /// # Arguments
    ///
    /// * `expected` - What the error says was expected
    fn name(&mut self, expected: &str) -> Result<(String, Span), ShqlParseError> {
        // find where the name starts, past any whitespace
        self.skip();
        let start = self.at();
        match identifier.parse_next(&mut self.input) {
            Ok(name) => Ok((name, (start, self.at()))),
            Err(_) => Err(self.error(format!("Expected {expected}"))),
        }
    }

    /// Parse the table a write names
    ///
    /// # Arguments
    ///
    /// * `expected` - What the error says was expected
    fn table(&mut self, expected: &str) -> Result<WriteTable, ShqlParseError> {
        let (name, span) = self.name(expected)?;
        Ok(WriteTable {
            name,
            span: Some(span),
        })
    }

    /// Parse a literal: a read's value, a list or a map
    ///
    /// # Arguments
    ///
    /// * `what` - What the literal is for, named in any error
    /// * `depth` - How many lists and maps this one is inside
    fn literal(&mut self, what: &str, depth: usize) -> Result<Literal, ShqlParseError> {
        self.skip();
        // a list or a map may be nested only so deep, checked before it is read
        if self.input.starts_with(['[', '{']) && depth >= LITERAL_NESTING_CAP {
            return Err(self.error(nesting_refusal(what)));
        }
        // read whichever kind of literal this is
        if self.input.starts_with('[') {
            return self.list(what, depth);
        }
        if self.input.starts_with('{') {
            return self.map(what, depth);
        }
        // a float written wrong is refused whole, before the integer it begins with is taken for it
        if let Some(refused) = RefusedNumber::read(self.input) {
            return Err(refused.refuse(what, self.at(), self.original));
        }
        // remember what is left, so a literal that runs on into a word points at its start
        let before = self.input;
        match value.parse_next(&mut self.input) {
            Ok(found) if !self.input.starts_with(is_ident_continue) => Ok(found),
            _ => {
                self.input = before;
                Err(self.error(format!(
                    "Expected a value for {what}, which must be a quoted string, a number, a boolean, null, \
                     a [list] or a {{'map': of values}}"
                )))
            }
        }
    }

    /// Parse a list literal, whose `[` is next
    ///
    /// # Arguments
    ///
    /// * `what` - What the literal is for, named in any error
    /// * `depth` - How many lists and maps this one is inside
    fn list(&mut self, what: &str, depth: usize) -> Result<Literal, ShqlParseError> {
        // step into the list, which may hold nothing
        self.take('[');
        let mut items = Vec::new();
        if self.take(']') {
            return Ok(Literal::List(items));
        }
        loop {
            // a comma has to be followed by another value
            items.push(self.literal(what, depth + 1)?);
            if self.take(']') {
                return Ok(Literal::List(items));
            }
            if !self.take(',') {
                return Err(self.error(format!("Expected ',' or ']' in the list for {what}")));
            }
        }
    }

    /// Parse a map literal, whose `{` is next
    ///
    /// # Arguments
    ///
    /// * `what` - What the literal is for, named in any error
    /// * `depth` - How many lists and maps this one is inside
    fn map(&mut self, what: &str, depth: usize) -> Result<Literal, ShqlParseError> {
        // step into the map, which may hold nothing
        self.take('{');
        let mut entries = BTreeMap::new();
        if self.take('}') {
            return Ok(Literal::Map(entries));
        }
        loop {
            // every entry is keyed by a quoted string
            self.skip();
            let start = self.at();
            let Ok(Literal::String(key)) = string_literal.parse_next(&mut self.input) else {
                self.input = &self.original[start..];
                return Err(self.error(format!("Expected a quoted key in the map for {what}")));
            };
            // one key written twice would keep only its last value, so it is refused
            if entries.contains_key(&key) {
                return Err(ShqlParseError::new(
                    format!("The map for {what} names the key '{key}' twice"),
                    start,
                    self.at(),
                    self.original,
                ));
            }
            if !self.take(':') {
                return Err(self.error(format!("Expected ':' after a key in the map for {what}")));
            }
            entries.insert(key, self.literal(what, depth + 1)?);
            if self.take('}') {
                return Ok(Literal::Map(entries));
            }
            if !self.take(',') {
                return Err(self.error(format!("Expected ',' or '}}' in the map for {what}")));
            }
        }
    }

    /// Parse a literal for a field already named, and pair the two
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the field
    /// * `name_span` - Where the name was written
    fn field_value(&mut self, name: String, name_span: Span) -> Result<WriteField, ShqlParseError> {
        // find where the literal starts, past any whitespace
        self.skip();
        let start = self.at();
        let value = self.literal(&format!("field '{name}'"), 0)?;
        Ok(WriteField {
            name,
            value,
            name_span: Some(name_span),
            value_span: Some((start, self.at())),
        })
    }

    /// Parse the fields a `SET` gives values to
    fn assignments(&mut self) -> Result<Vec<WriteField>, ShqlParseError> {
        let mut fields = Vec::new();
        loop {
            // a field, and the value it is set to
            let (name, span) = self.name("a field to SET")?;
            refuse_repeat(&fields, &name, span)
                .map_err(|error| error.into_parse_error(self.original))?;
            if !self.take('=') {
                return Err(self.error(format!("Expected '=' after field '{name}'")));
            }
            fields.push(self.field_value(name, span)?);
            // a comma has to be followed by another field
            if !self.take(',') {
                return Ok(fields);
            }
        }
    }

    /// Parse the `WHERE` of a write: the key of the one row it writes, a value a field
    fn key(&mut self) -> Result<Vec<WriteField>, ShqlParseError> {
        // a write with no WHERE would write every row, which nothing here does
        self.keyword("WHERE", "WHERE, naming every field of the row's key")?;
        self.matching(Matching::Key)
    }

    /// Parse the `IF` of an update or a delete if it has one: what the row has to hold, a value a field
    ///
    /// No `IF` is no fields, which is no condition.
    fn condition(&mut self) -> Result<Vec<WriteField>, ShqlParseError> {
        self.skip();
        if !take_keyword(&mut self.input, "IF") {
            return Ok(Vec::new());
        }
        // an insert's condition would never let either of these do anything, so it is refused by name
        self.skip();
        let before = self.input;
        if self.not_exists() {
            self.input = before;
            return Err(self.error(
                "IF NOT EXISTS is an INSERT's alone, since this write needs a row: IF names fields and \
                 their values here",
            ));
        }
        self.input = before;
        self.matching(Matching::Condition)
    }

    /// Parse the `IF NOT EXISTS` of an insert, answering whether it has one
    fn if_absent(&mut self) -> Result<bool, ShqlParseError> {
        self.skip();
        if !take_keyword(&mut self.input, "IF") {
            return Ok(false);
        }
        // point at what follows the IF, rather than part way into it
        self.skip();
        let before = self.input;
        if self.not_exists() {
            return Ok(true);
        }
        self.input = before;
        Err(self.error("Expected NOT EXISTS, the one condition an INSERT's IF takes"))
    }

    /// Consume `NOT EXISTS` if it is next, which leaves the input part way through where only `NOT` is
    fn not_exists(&mut self) -> bool {
        self.skip();
        if !take_keyword(&mut self.input, "NOT") {
            return false;
        }
        self.skip();
        take_keyword(&mut self.input, "EXISTS")
    }

    /// Parse the fields of a clause and their values, joined by `AND`
    ///
    /// # Arguments
    ///
    /// * `clause` - The clause, which says how each error reads
    fn matching(&mut self, clause: Matching) -> Result<Vec<WriteField>, ShqlParseError> {
        let mut fields = Vec::new();
        loop {
            // a field of the clause, and its value
            let (name, span) = self.name(clause.field())?;
            refuse_repeat(&fields, &name, span)
                .map_err(|error| error.into_parse_error(self.original))?;
            self.skip();
            // a read's other operators name more than one value, so say why they are refused here
            if self.input.starts_with(['<', '>']) || starts_with_in(self.input) {
                return Err(self.error(clause.equals_alone(&name)));
            }
            if !self.take('=') {
                return Err(self.error(format!("Expected '=' after field '{name}'")));
            }
            fields.push(self.field_value(name, span)?);
            // another field, or the clause's end
            self.skip();
            let before = self.input;
            if take_keyword(&mut self.input, "OR") {
                // point at the OR rather than past it
                self.input = before;
                return Err(self.error(clause.and_alone()));
            }
            if !take_keyword(&mut self.input, "AND") {
                return Ok(fields);
            }
        }
    }

    /// Parse what follows `INSERT`
    fn insert(&mut self) -> Result<ParsedInsert, ShqlParseError> {
        // name what an insert looks like in each error of its opening
        let shape = "INSERT INTO <table> (<field>, ..) VALUES (<value>, ..)";
        self.keyword("INTO", shape)?;
        let table = self.table(shape)?;
        if !self.take('(') {
            return Err(self.error(format!(
                "Expected '(' and the fields of the row, as in {shape}"
            )));
        }
        // the fields, each named once
        let mut names: Vec<WriteField> = Vec::new();
        loop {
            let (name, span) = self.name("the name of a field")?;
            refuse_repeat(&names, &name, span)
                .map_err(|error| error.into_parse_error(self.original))?;
            names.push(WriteField {
                name,
                value: Literal::Null,
                name_span: Some(span),
                value_span: None,
            });
            if self.take(')') {
                break;
            }
            if !self.take(',') {
                return Err(self.error("Expected ',' or ')' after the name of a field"));
            }
        }
        self.keyword("VALUES", "VALUES and a value for each field")?;
        if !self.take('(') {
            return Err(self.error("Expected '(' and a value for each field"));
        }
        // a value for each of them, in the same order
        let wanted = names.len();
        let mut fields = Vec::with_capacity(wanted);
        for (at, named) in names.into_iter().enumerate() {
            // the fields before this one were each followed by a comma
            if at > 0 && !self.take(',') {
                self.skip();
                return Err(self.error(if self.input.starts_with(')') {
                    format!(
                        "{wanted} fields are named and only {at} given a value: '{}' has none",
                        named.name
                    )
                } else {
                    "Expected ',' or ')' after a value".to_owned()
                }));
            }
            let span = named.name_span.unwrap_or_default();
            fields.push(self.field_value(named.name, span)?);
        }
        if self.take(')') {
            let if_absent = self.if_absent()?;
            return Ok(ParsedInsert {
                table,
                fields,
                if_absent,
            });
        }
        // anything but a comma here is a malformed value, and a comma is one value too many
        self.skip();
        Err(self.error(if self.input.starts_with(',') {
            format!("More values than the {wanted} fields named")
        } else {
            "Expected ',' or ')' after a value".to_owned()
        }))
    }

    /// Parse what follows `UPDATE`
    fn update(&mut self) -> Result<ParsedUpdate, ShqlParseError> {
        let table = self.table("UPDATE <table> SET <field> = <value>, .. WHERE <key>")?;
        // what it sets, the row it sets it in, and what that row has to hold
        self.keyword("SET", "SET and the fields to change")?;
        let set = self.assignments()?;
        let key = self.key()?;
        let condition = self.condition()?;
        Ok(ParsedUpdate {
            table,
            set,
            key,
            condition,
        })
    }

    /// Parse what follows `DELETE`
    fn delete(&mut self) -> Result<ParsedDelete, ShqlParseError> {
        let shape = "DELETE FROM <table> WHERE <key>";
        self.keyword("FROM", shape)?;
        let table = self.table(shape)?;
        let key = self.key()?;
        let condition = self.condition()?;
        Ok(ParsedDelete {
            table,
            key,
            condition,
        })
    }
}

/// Say that a literal nests too deep
///
/// # Arguments
///
/// * `what` - What the literal is for
fn nesting_refusal(what: &str) -> String {
    format!(
        "The value for {what} nests more than {LITERAL_NESTING_CAP} lists and maps inside one another"
    )
}

/// Refuse a field already named
///
/// # Arguments
///
/// * `fields` - The fields named so far
/// * `name` - The field named now
/// * `span` - Where it was named
fn refuse_repeat(fields: &[WriteField], name: &str, span: Span) -> Result<(), WriteError> {
    // a field given two values has no one value to write
    if fields.iter().any(|field| field.name == name) {
        return Err(WriteError::new(
            format!("'{name}' is named twice"),
            Some(span),
        ));
    }
    Ok(())
}

impl ParsedWrite {
    /// Parse a complete SHQL `INSERT`, `UPDATE` or `DELETE`
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement to parse
    ///
    /// # Errors
    ///
    /// A statement that is no write, or a malformed one, pointing at where it went wrong.
    pub fn new(statement: &str) -> Result<Self, ShqlParseError> {
        let mut reader = Reader {
            original: statement,
            input: statement,
        };
        reader.skip();
        // the first keyword says which write this is
        let write = if take_keyword(&mut reader.input, "INSERT") {
            ParsedWrite::Insert(reader.insert()?)
        } else if take_keyword(&mut reader.input, "UPDATE") {
            ParsedWrite::Update(reader.update()?)
        } else if take_keyword(&mut reader.input, "DELETE") {
            ParsedWrite::Delete(reader.delete()?)
        } else {
            return Err(reader.error("Expected INSERT, UPDATE or DELETE"));
        };
        // an optional semicolon, and nothing after it
        reader.take(';');
        reader.skip();
        if !reader.input.is_empty() {
            return Err(ShqlParseError::at_position(
                format!("Unexpected trailing input: '{}'", reader.input),
                reader.at(),
                statement,
            ));
        }
        Ok(write)
    }

    /// The table this writes to
    #[must_use]
    pub fn table(&self) -> &WriteTable {
        match self {
            ParsedWrite::Insert(insert) => &insert.table,
            ParsedWrite::Update(update) => &update.table,
            ParsedWrite::Delete(delete) => &delete.table,
        }
    }
}

/// Parse a literal on its own, as a write's `SET` or `VALUES` takes one
///
/// # Arguments
///
/// * `text` - The literal, with nothing but whitespace around it
///
/// # Errors
///
/// Text that is no literal, or that goes on past one, pointing at where it went wrong.
pub fn parse_literal(text: &str) -> Result<Literal, ShqlParseError> {
    let mut reader = Reader {
        original: text,
        input: text,
    };
    let value = reader.literal("this field", 0)?;
    // nothing may follow it
    reader.skip();
    if reader.input.is_empty() {
        Ok(value)
    } else {
        Err(reader.error("Expected nothing after the value"))
    }
}

/// Parse the list or the map that a read's value is, answering with it and what is left after it
///
/// # Arguments
///
/// * `input` - What is left of the statement, at the opening bracket
/// * `original` - The whole statement
/// * `what` - What the literal is for, named in any error
///
/// # Errors
///
/// One that is malformed or nests past [`LITERAL_NESTING_CAP`], pointing at where it went wrong.
pub(super) fn nested_literal<'a>(
    input: &'a str,
    original: &'a str,
    what: &str,
) -> Result<(Literal, &'a str), ShqlParseError> {
    let mut reader = Reader { original, input };
    let value = reader.literal(what, 0)?;
    Ok((value, reader.input))
}

/// Print a value as the literal [`parse_literal`] reads back as it
///
/// # Arguments
///
/// * `value` - The value to print
#[must_use]
pub fn literal(value: &Literal) -> String {
    Printed(value).to_string()
}

/// A value printed as a literal
struct Printed<'a>(&'a Literal);

impl fmt::Display for Printed<'_> {
    /// Write the value as a literal
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_literal(self.0, f)
    }
}

/// Write a value as the literal that parses back to it
///
/// # Arguments
///
/// * `value` - The value to write
/// * `f` - The formatter to write to
fn write_literal(value: &Literal, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match value {
        Literal::Null => f.write_str("null"),
        Literal::Bool(flag) => write!(f, "{flag}"),
        // an infinity and a NaN are words, which no point belongs in
        Literal::Float(float) if !float.is_finite() => write!(f, "{float}"),
        // a float is written with a point, which is what parses it back as a float, and never with the
        // exponent JSON would give it, though SHQL reads one
        Literal::Float(float) => {
            let digits = float.to_string();
            let point = if digits.contains('.') { "" } else { ".0" };
            write!(f, "{digits}{point}")
        }
        Literal::Int(int) => write!(f, "{int}"),
        Literal::Uint(int) => write!(f, "{int}"),
        Literal::String(text) => write_string(text, f),
        Literal::List(items) => {
            f.write_str("[")?;
            for (at, item) in items.iter().enumerate() {
                // every value but the first follows a comma
                if at > 0 {
                    f.write_str(", ")?;
                }
                write_literal(item, f)?;
            }
            f.write_str("]")
        }
        Literal::Map(entries) => {
            f.write_str("{")?;
            for (at, (key, item)) in entries.iter().enumerate() {
                // every entry but the first follows a comma
                if at > 0 {
                    f.write_str(", ")?;
                }
                write_string(key, f)?;
                f.write_str(": ")?;
                write_literal(item, f)?;
            }
            f.write_str("}")
        }
    }
}

/// Write a string as a quoted literal, each quote inside it doubled
///
/// # Arguments
///
/// * `text` - The string to write
/// * `f` - The formatter to write to
fn write_string(text: &str, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "'{}'", text.replace('\'', "''"))
}

/// Write fields as `name = value`, joined by a separator
///
/// # Arguments
///
/// * `fields` - The fields to write
/// * `joined_by` - What goes between two of them
/// * `f` - The formatter to write to
fn write_assignments(
    fields: &[WriteField],
    joined_by: &str,
    f: &mut fmt::Formatter<'_>,
) -> fmt::Result {
    for (at, field) in fields.iter().enumerate() {
        // every field but the first follows the separator
        if at > 0 {
            f.write_str(joined_by)?;
        }
        write!(f, "{} = ", field.name)?;
        write_literal(&field.value, f)?;
    }
    Ok(())
}

/// Write the `IF` of an update or a delete, or nothing where it has no condition
///
/// # Arguments
///
/// * `condition` - The fields the row is held to
/// * `f` - The formatter to write to
fn write_condition(condition: &[WriteField], f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // an IF of nothing would not parse back
    if condition.is_empty() {
        return Ok(());
    }
    f.write_str(" IF ")?;
    write_assignments(condition, " AND ", f)
}

impl fmt::Display for ParsedWrite {
    /// Write this as the statement that parses back to it
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParsedWrite::Insert(insert) => {
                // the fields, then their values in the same order
                write!(f, "INSERT INTO {} (", insert.table.name)?;
                for (at, field) in insert.fields.iter().enumerate() {
                    write!(f, "{}{}", if at > 0 { ", " } else { "" }, field.name)?;
                }
                f.write_str(") VALUES (")?;
                for (at, field) in insert.fields.iter().enumerate() {
                    f.write_str(if at > 0 { ", " } else { "" })?;
                    write_literal(&field.value, f)?;
                }
                // and what has to be true of the row's key, if anything does
                f.write_str(if insert.if_absent { ") IF NOT EXISTS" } else { ")" })
            }
            ParsedWrite::Update(update) => {
                // what it sets, then the row it sets it in and what that row has to hold
                write!(f, "UPDATE {} SET ", update.table.name)?;
                write_assignments(&update.set, ", ", f)?;
                f.write_str(" WHERE ")?;
                write_assignments(&update.key, " AND ", f)?;
                write_condition(&update.condition, f)
            }
            ParsedWrite::Delete(delete) => {
                write!(f, "DELETE FROM {} WHERE ", delete.table.name)?;
                write_assignments(&delete.key, " AND ", f)?;
                write_condition(&delete.condition, f)
            }
        }
    }
}

/// Whether a value nests lists and maps deeper than a literal may
///
/// This stops at the cap, so it is safe on a value that nests any depth.
///
/// # Arguments
///
/// * `value` - The value to look into
/// * `depth` - How many lists and maps it is inside
fn nests_too_deep(value: &Literal, depth: usize) -> bool {
    match value {
        Literal::List(_) | Literal::Map(_) if depth >= LITERAL_NESTING_CAP => true,
        Literal::List(items) => items.iter().any(|item| nests_too_deep(item, depth + 1)),
        Literal::Map(entries) => entries.values().any(|item| nests_too_deep(item, depth + 1)),
        _ => false,
    }
}

/// Check what the parser would have refused in fields that may have come from no text
///
/// # Arguments
///
/// * `fields` - The fields to check
fn check_shape(fields: &[WriteField]) -> Result<(), WriteError> {
    for (at, field) in fields.iter().enumerate() {
        // a field given two values has no one value to write
        refuse_repeat(
            &fields[..at],
            &field.name,
            field.name_span.unwrap_or_default(),
        )
        .map_err(|error| WriteError::new(error.message, field.name_span))?;
        // a value is held to the parser's cap before anything walks it
        if nests_too_deep(&field.value, 0) {
            let what = format!("field '{}'", field.name);
            return Err(WriteError::new(nesting_refusal(&what), field.value_span));
        }
    }
    Ok(())
}

/// Refuse a field a clause may not name: by the roles it has, or as unknown if it is no field
///
/// # Arguments
///
/// * `table` - The name of the table
/// * `field` - The field the clause named
/// * `why` - What the clause names instead, which follows what the field is
/// * `valid` - The fields the clause may name
fn refuse_field<T: TableSchemaSupport>(
    table: &str,
    field: &WriteField,
    why: &str,
    valid: &[&str],
) -> WriteError {
    let name = &field.name;
    // a field is refused by what it was declared to do, and any other name as unknown
    let Some(what) = field_roles::<T>(table, name) else {
        // and one that is unknown is offered the nearest the clause may name
        let fix = field.name_span.and_then(|span| rename(name, span, valid.iter().copied()));
        let message = format!("Unknown field '{name}'. Valid fields are: {valid:?}");
        return WriteError::new(message, field.name_span).with_fix(fix);
    };
    WriteError::new(format!("'{name}' is {what}, {why}. Valid fields are: {valid:?}"), field.name_span)
}

/// Check the key a write names: every partition and sort field of its table, and nothing else
///
/// # Arguments
///
/// * `table` - The name of the table
/// * `key` - The fields the write's `WHERE` names
fn check_key<T: TableSchemaSupport>(table: &str, key: &[WriteField]) -> Result<(), WriteError> {
    check_shape(key)?;
    // the fields that find a row, in declaration order
    let columns = T::columns();
    let fields: Vec<&str> = columns
        .iter()
        .filter(|column| {
            column.has_role(ColumnRole::Partition) || column.has_role(ColumnRole::Sort)
        })
        .map(|column| column.name)
        .collect();
    // a write finds its row by its key and never by what is in it
    if let Some(other) = key
        .iter()
        .find(|field| !fields.contains(&field.name.as_str()))
    {
        let why = "and a write's WHERE names the row's key alone";
        return Err(refuse_field::<T>(table, other, why, &fields));
    }
    // and by the whole of it, since part of a key names many rows
    let missing = quoted(
        fields
            .iter()
            .filter(|name| key.iter().all(|field| field.name != **name)),
    );
    if !missing.is_empty() {
        let message = format!(
            "A write names one row of {table} by its whole key, and this WHERE lacks {missing}"
        );
        return Err(WriteError::new(message, None));
    }
    Ok(())
}

/// Whether a condition may name a field: any but one of the key, which the `WHERE` holds to its value, unless the
/// table filters on it too ([F174](../../../../../docs/src/features/conditions-on-any-field.md))
///
/// # Arguments
///
/// * `column` - The field
pub(crate) fn may_condition(column: &ColumnInfo) -> bool {
    let keyed = column.has_role(ColumnRole::Partition) || column.has_role(ColumnRole::Sort);
    !keyed || column.has_role(ColumnRole::Filter)
}

/// Whether a condition can be judged by its table's filter: every field it names is a filter field, and none is held to a
/// `NaN`
///
/// Such a condition is sent as the filter, which a cluster takes from an earlier wire version than one that names any
/// other field (F174). A filter passes no row by a `NaN`, so a condition that names one is sent as the values the row has to
/// hold ([F185](../../../../../docs/src/features/conditions-on-a-nan.md)).
///
/// # Arguments
///
/// * `condition` - The fields the write's `IF` names
#[must_use]
pub fn fits_filter<T: TableSchemaSupport>(condition: &[WriteField]) -> bool {
    let columns = T::columns();
    condition.iter().all(|field| {
        !field.value.holds_nan()
            && columns
                .iter()
                .any(|column| column.name == field.name && column.has_role(ColumnRole::Filter))
    })
}

/// Check the condition of a write: fields of its table, and none its `WHERE` names
///
/// A write with no condition names none, which is always allowed.
///
/// # Arguments
///
/// * `table` - The name of the table
/// * `condition` - The fields the write's `IF` names
fn check_condition<T: TableSchemaSupport>(
    table: &str,
    condition: &[WriteField],
) -> Result<(), WriteError> {
    // nothing named is nothing to check, whatever the table can filter on
    let Some(first) = condition.first() else {
        return Ok(());
    };
    check_shape(condition)?;
    // any field of the row but those that found it
    let columns = T::columns();
    let fields: Vec<&str> = columns
        .iter()
        .filter(|column| may_condition(column))
        .map(|column| column.name)
        .collect();
    if fields.is_empty() {
        let message = format!("{table} has no field but its key, so no IF can hold a write of it to its row");
        return Err(WriteError::new(message, first.name_span));
    }
    if let Some(other) = condition
        .iter()
        .find(|field| !fields.contains(&field.name.as_str()))
    {
        let why = "which the WHERE names, and IF names any other field";
        return Err(refuse_field::<T>(table, other, why, &fields));
    }
    Ok(())
}

/// Quote names and join them with commas
///
/// # Arguments
///
/// * `names` - The names to join
fn quoted<'a>(names: impl Iterator<Item = &'a &'a str>) -> String {
    names
        .map(|name| format!("'{name}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Check that an `INSERT` names fields its table has, and every one that is not optional
///
/// # Arguments
///
/// * `insert` - The insert to check
///
/// # Errors
///
/// A field named twice, nested too deep or that the table lacks, and every field left out that cannot be.
pub fn check_insert<T: TableSchemaSupport>(insert: &ParsedInsert) -> Result<(), WriteError> {
    let table = &insert.table.name;
    check_shape(&insert.fields)?;
    // a row may be given any field its table has
    let columns = T::columns();
    let names: Vec<&str> = columns.iter().map(|column| column.name).collect();
    if let Some(other) = insert
        .fields
        .iter()
        .find(|field| !names.contains(&field.name.as_str()))
    {
        return Err(refuse_field::<T>(table, other, "", &names));
    }
    // and has to be given each one that cannot be left empty
    let required: Vec<&str> = columns
        .iter()
        .filter(|column| !column.optional)
        .map(|column| column.name)
        .collect();
    let missing = quoted(
        required
            .iter()
            .filter(|name| insert.fields.iter().all(|field| field.name != **name)),
    );
    if !missing.is_empty() {
        let message = format!(
            "A row of {table} needs every field that is not optional, and this INSERT lacks {missing}"
        );
        return Err(WriteError::new(message, None));
    }
    Ok(())
}

/// Check that an `UPDATE` sets only fields an update may, in a row named by its whole key
///
/// # Arguments
///
/// * `update` - The update to check
///
/// # Errors
///
/// A field `SET` or `IF` may not name, refused by its role, and a key named in part or by another field.
pub fn check_update<T: TableSchemaSupport>(update: &ParsedUpdate) -> Result<(), WriteError> {
    let table = &update.table.name;
    // the fields declared for an update to set
    let columns = T::columns();
    let fields: Vec<&str> = columns
        .iter()
        .filter(|column| column.has_role(ColumnRole::Update))
        .map(|column| column.name)
        .collect();
    // a table with none of them has rows that are only ever put in whole
    if fields.is_empty() {
        let message = format!(
            "{table} has no update field, so no UPDATE can change its rows: INSERT the whole row instead"
        );
        return Err(WriteError::new(message, update.table.span));
    }
    check_shape(&update.set)?;
    if let Some(other) = update
        .set
        .iter()
        .find(|field| !fields.contains(&field.name.as_str()))
    {
        let why = "and SET names update fields alone";
        return Err(refuse_field::<T>(table, other, why, &fields));
    }
    // the parser never hands over an update of nothing, and a statement built without it may
    if update.set.is_empty() {
        return Err(WriteError::new(
            format!("This UPDATE of {table} sets no field"),
            None,
        ));
    }
    check_key::<T>(table, &update.key)?;
    check_condition::<T>(table, &update.condition)
}

/// Check that a `DELETE` names its row by its whole key
///
/// # Arguments
///
/// * `delete` - The delete to check
///
/// # Errors
///
/// A key named in part, or by a field that is not of it, and a field `IF` may not name, refused by its role.
pub fn check_delete<T: TableSchemaSupport>(delete: &ParsedDelete) -> Result<(), WriteError> {
    check_key::<T>(&delete.table.name, &delete.key)?;
    check_condition::<T>(&delete.table.name, &delete.condition)
}

/// Read a value as the type of the field it is for
///
/// # Arguments
///
/// * `field` - The field and its value
fn read_value<F: DeserializeOwned>(field: &WriteField) -> Result<F, WriteError> {
    field.value.read().map_err(|error| {
        let message = format!("Type mismatch for field '{}': {error}", field.name);
        WriteError::new(message, field.value_span)
    })
}

/// Read a field of a row or of a key, as its type
///
/// A field left out reads as no value, which only an optional one has. [`check_insert`] and the checks of a
/// key have named the rest by then.
///
/// # Arguments
///
/// * `fields` - The fields the write names
/// * `name` - The field to read
///
/// # Errors
///
/// A value the field's type cannot hold, and a field left out that cannot be.
pub fn read_field<F: DeserializeOwned>(fields: &[WriteField], name: &str) -> Result<F, WriteError> {
    match fields.iter().find(|field| field.name == name) {
        Some(field) => read_value(field),
        None => Literal::Null
            .read()
            .map_err(|_| WriteError::new(format!("This statement lacks '{name}'"), None)),
    }
}

/// Read a field an update may set, as its type, or as nothing where it does not set it
///
/// # Arguments
///
/// * `fields` - The fields the update sets
/// * `name` - The field to read
///
/// # Errors
///
/// A value the field's type cannot hold.
pub fn read_set_field<F: DeserializeOwned>(
    fields: &[WriteField],
    name: &str,
) -> Result<Option<F>, WriteError> {
    // a field set to null is set to no value, which is not the same as one the update leaves alone
    fields
        .iter()
        .find(|field| field.name == name)
        .map(read_value)
        .transpose()
}

/// Read a field of a write's condition, as its table's filter holds it: the values it may be, or nothing where
/// the condition does not name it
///
/// # Arguments
///
/// * `fields` - The fields the condition names
/// * `name` - The field to read
///
/// # Errors
///
/// A value the field's type cannot hold.
pub fn read_condition_field<F: DeserializeOwned>(
    fields: &[WriteField],
    name: &str,
) -> Result<Option<Vec<F>>, WriteError> {
    // an IF gives a field one value, where a filter may hold it to any of several
    Ok(read_set_field(fields, name)?.map(|value| vec![value]))
}
