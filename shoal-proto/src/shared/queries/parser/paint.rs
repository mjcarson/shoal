//! What each part of a partially typed statement is, for a client to draw it by
//!
//! [`suggest`](super::suggest) answers for the cursor and [`schema_hint`](super::schema_hint) for the statement whole. This answers for each
//! word and sign of it: a keyword, a value, a field and the roles it has there. It asks a client's own schema and no server.
//!
//! **Where a word is in the grammar is completion's to say.** This walks the statement by the walk completion does, so a clause that has its
//! positions there is told apart here too. What a field may be named by is the hint's to say, so the two never disagree.

use std::ops::Range;

use super::complete::{
    is_keyword, is_literal_word, tokenize_placed, CompletionContext, Expecting, ExpectingScan, ExpectingShow, ExpectingWrite, Token, Walk,
};
use super::hint::{schema_hint, SchemaHint};
use super::{AggregateFunction, ColumnInfo, ColumnRole};
use crate::shared::traits::QuerySupport;

/// Every word of SHQL that is no name
pub const KEYWORDS: [&str; 47] = [
    "SELECT", "FROM", "WHERE", "AND", "OR", "IN", "LIMIT", "SCAN", "UNDER", "TO", "ROWS", "GROUP", "BY", "COUNT", "SUM", "MIN", "MAX",
    "AVG", "APPROX_COUNT_DISTINCT", "DISTINCT", "INSERT", "INTO", "VALUES", "IF", "NOT", "EXISTS", "UPDATE", "SET", "DELETE", "LIST",
    "SHOW", "LARGEST", "BUSIEST", "PARTITIONS", "OF", "OVER", "IS", "TRUE", "FALSE", "NULL", "AT", "CRITICAL", "STANDARD", "BULK",
    "INF", "INFINITY", "NAN",
];

/// What a part of a statement is
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Paint {
    /// A word of the grammar, or the name of an aggregate
    Keyword,
    /// A literal
    Value,
    /// An operator, a bracket or a separator
    Punctuation,
    /// The name of a table, a projection or a bucket, and any word nothing is known of
    Name,
    /// A field of the statement's table
    Field {
        /// The roles this kind of statement names it by, empty where it names it by none
        roles: Vec<ColumnRole>,
    },
    /// A word where a field is expected that is no field of the statement's table
    Unknown,
}

/// A part of a statement and what it is
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Painted {
    /// The bytes of the statement it is
    pub span: Range<usize>,
    /// What it is
    pub paint: Paint,
}

/// What a word is by where it is in the grammar
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// Where a field is named
    Field,
    /// Where a table, a projection or a bucket is
    Name,
    /// Where an aggregate is named
    Function,
    /// Where a keyword or a literal is
    Word,
    /// Where only a keyword is, though its word may be a literal's elsewhere
    Keyword,
    /// Where the unit of a time is, right after its number
    Unit,
    /// Past a mistake or the end, where the grammar says nothing
    Lost,
}

/// Where in the grammar a word is
///
/// # Arguments
///
/// * `expecting` - What the grammar expected before the word
/// * `word` - The word
/// * `next` - The token after it, if there is one
fn place(expecting: &Expecting, word: &str, next: Option<&Token>) -> Place {
    use ExpectingScan as Scan;
    use ExpectingWrite as Write;
    match expecting {
        Expecting::Field
        | Expecting::Write(Write::InsertField | Write::SetField | Write::KeyField | Write::ConditionField)
        | Expecting::Scan(Scan::FilterField | Scan::SameField | Scan::GroupField | Scan::OrderField { .. }) => Place::Field,
        // a DISTINCT with nothing after it but the end of its aggregate is a field of that name
        Expecting::Scan(Scan::Argument { function: AggregateFunction::Count })
            if is_keyword(word, "DISTINCT") && !matches!(next, Some(Token::CloseParen | Token::Comma)) =>
        {
            Place::Word
        }
        Expecting::Scan(Scan::Argument { .. }) => Place::Field,
        // a statement's first name is an aggregate's if a paren follows it, and a table's or a projection's if not
        Expecting::Star | Expecting::Scan(Scan::Source) if next == Some(&Token::OpenParen) => Place::Function,
        Expecting::Scan(Scan::Aggregate) => Place::Function,
        Expecting::Star
        | Expecting::Table
        | Expecting::Scan(Scan::Source | Scan::ProjectionTable | Scan::AggregateTable | Scan::Bucket)
        | Expecting::Show(ExpectingShow::Table) => Place::Name,
        // the NULL of a null test is no value
        Expecting::Scan(Scan::Null | Scan::NotNull) => Place::Keyword,
        Expecting::Show(ExpectingShow::WindowUnit) => Place::Unit,
        Expecting::Nothing => Place::Lost,
        _ => Place::Word,
    }
}

/// Whether a word is one of the grammar's
///
/// # Arguments
///
/// * `word` - The word, in any case
fn is_known(word: &str) -> bool {
    KEYWORDS.iter().any(|keyword| is_keyword(word, keyword))
}

/// What a statement names its fields from
struct Fields {
    /// What the statement may say of its table
    hint: SchemaHint,
    /// Every column of that table
    columns: Vec<ColumnInfo>,
}

impl Fields {
    /// The fields of the table a statement names, or nothing where it names none that has any
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    fn of<S: QuerySupport>(query: &str) -> Option<Self> {
        let hint = schema_hint::<S>(query)?;
        let columns = S::table_columns(hint.table)?;
        Some(Fields { hint, columns })
    }

    /// What a field is, or nothing where the table has none of the name
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    fn paint(&self, name: &str) -> Option<Paint> {
        // one the statement may not name is a field all the same, by no role
        let column = self.columns.iter().find(|column| column.name == name)?;
        let named = self.hint.fields.iter().find(|field| field.column.name == column.name);
        Some(Paint::Field { roles: named.map(|field| field.roles.clone()).unwrap_or_default() })
    }

    /// Whether a word is the start of a longer field's name
    ///
    /// # Arguments
    ///
    /// * `word` - The word
    fn begun_by(&self, word: &str) -> bool {
        self.columns.iter().any(|column| column.name.len() > word.len() && column.name.starts_with(word))
    }
}

/// What a word of a statement is
///
/// # Arguments
///
/// * `place` - Where in the grammar it is
/// * `word` - The word
/// * `next` - The token after it, if there is one
/// * `typing` - Whether the cursor is right after it, so that it may not be whole yet
/// * `fields` - The fields of the statement's table, if it names one
fn paint_word(place: Place, word: &str, next: Option<&Token>, typing: bool, fields: Option<&Fields>) -> Paint {
    let field = fields.and_then(|fields| fields.paint(word));
    match place {
        // of a table there is none of, no field is known to be wrong
        Place::Field => match (field, fields) {
            (Some(field), _) => field,
            (None, Some(fields)) if !(typing && fields.begun_by(word)) => Paint::Unknown,
            _ => Paint::Name,
        },
        Place::Name => Paint::Name,
        // a time is one value, though its number and its unit are two tokens
        Place::Unit => Paint::Value,
        Place::Keyword if is_known(word) => Paint::Keyword,
        Place::Keyword => Paint::Name,
        Place::Function if AggregateFunction::from_name(word).is_some() => Paint::Keyword,
        Place::Function => Paint::Name,
        Place::Word | Place::Lost => {
            // past a mistake, a word with an operator after it is a field even if it is spelled as a keyword is
            let compared = match next {
                Some(Token::Equals | Token::RangeOperator) => true,
                Some(Token::Ident(next)) => is_keyword(next, "IN") || is_keyword(next, "IS"),
                _ => false,
            };
            match field {
                Some(field) if place == Place::Lost && (compared || !is_known(word)) => field,
                _ if is_literal_word(word) => Paint::Value,
                _ if is_known(word) => Paint::Keyword,
                _ => Paint::Name,
            }
        }
    }
}

/// Say what each part of a partially typed statement is, in the order they are written
///
/// Nothing is said of the whitespace between them. A word that is no field of its table is [`Paint::Unknown`] only where a field is expected, and
/// not while the cursor is at its end and it begins a field's name. Past a mistake the grammar says nothing, so there only keywords and the
/// table's own fields are told apart.
///
/// # Arguments
///
/// * `query` - The statement, whole
/// * `cursor` - The byte offset of the cursor in it
#[must_use]
pub fn paint<S: QuerySupport>(query: &str, cursor: usize) -> Vec<Painted> {
    let tokens = tokenize_placed(query);
    let fields = Fields::of::<S>(query);
    // the walk keeps the table and the fields named for completion, which nothing here reads
    let mut walk = Walk::default();
    let mut context = CompletionContext {
        expecting: Expecting::Nothing,
        table: None,
        named: Vec::new(),
        word_start: 0,
        word_end: 0,
        word: String::new(),
        level: None,
    };
    let mut painted = Vec::with_capacity(tokens.len());
    for (at, (token, span)) in tokens.iter().enumerate() {
        let next = tokens.get(at + 1).map(|(token, _)| token);
        let text = &query[span.clone()];
        let paint = match token {
            Token::Ident(word) => paint_word(place(&walk.expecting, word, next), word, next, cursor == span.end, fields.as_ref()),
            Token::String => Paint::Value,
            // whatever begins no other token is read as a number, a map's colon among it
            Token::Number if text.starts_with(':') => {
                painted.push(Painted { span: span.start..span.start + 1, paint: Paint::Punctuation });
                Paint::Value
            }
            Token::Number if text.starts_with(|c: char| c.is_ascii_digit() || matches!(c, '-' | '+' | '.')) => Paint::Value,
            Token::Number => Paint::Name,
            _ => Paint::Punctuation,
        };
        // what is left of the token, which is nothing of a colon alone
        let start = if text.starts_with(':') { span.start + 1 } else { span.start };
        if start < span.end {
            painted.push(Painted { span: start..span.end, paint });
        }
        walk.step(token, &mut context);
    }
    painted
}
