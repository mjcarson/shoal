//! Cursor aware completion for partially typed SHQL queries
//!
//! [`ParsedSelect::new`](super::ParsedSelect::new) is all or nothing — it either binds a whole
//! query or fails, which makes it useless for a query box where the text is almost never valid
//! yet. This module answers a different question: given a query and a cursor, what is the user
//! in the middle of typing, and what could it become?
//!
//! That happens in two steps:
//!
//! 1. [`analyze`] walks the text before the cursor with a deliberately forgiving scanner and
//!    reports the grammar position the cursor sits in. It knows nothing about any schema, so it
//!    is always available.
//! 2. [`suggest`] turns that position into a ranked list of [`Suggestion`]s by asking a client's
//!    `QuerySupport` impl for the tables and fields it knows about. It is only available with
//!    the `shql-complete` feature since it fuzzy matches with `nucleo-matcher`.

#[cfg(feature = "shql-complete")]
use std::collections::BTreeMap;
use std::ops::Range;

use super::{is_ident_continue, is_ident_start, nonfinite};
use crate::shared::levels::LatencyLevel;

#[cfg(feature = "shql-complete")]
use nucleo_matcher::pattern::{CaseMatching, Normalization, Pattern};
#[cfg(feature = "shql-complete")]
use nucleo_matcher::{Config, Matcher};
#[cfg(feature = "shql-complete")]
use super::{ColumnInfo, ColumnRole, FieldRole, Literal, TypeValidator};
#[cfg(feature = "shql-complete")]
use crate::shared::traits::QuerySupport;

mod scan;
mod show;

#[cfg(test)]
mod tests;

pub use scan::{ExpectingScan, OrderClause};
pub use show::ExpectingShow;

/// The kind of thing the grammar expects at the cursor
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expecting {
    /// The keyword that starts a statement: a read's `SELECT`, `SCAN`, `LIST` or `SHOW`, or a write's `INSERT`, `UPDATE` or
    /// `DELETE`, or the `AT` that names its latency level first
    Select,
    /// The latency level an `AT` names: `CRITICAL`, `STANDARD` or `BULK` (F173)
    Level,
    /// The `*` that asks for whole rows, the name of a projection, or the first of its aggregates
    Star,
    /// The `FROM` keyword
    From,
    /// The name of a table
    Table,
    /// The `WHERE` keyword
    Where,
    /// The name of a field to constrain
    Field,
    /// The operator that separates a field from what it is constrained to
    ///
    /// This carries the field so that the range operators can be offered only on a sort key,
    /// which is the only role a range binds against.
    Operator {
        /// The field this operator is being written for
        field: String,
    },
    /// A literal value for a field
    Value {
        /// The field this value is being written for
        field: String,
    },
    /// The `(` that opens the value list of an `IN`
    OpenList {
        /// The field this list is being written for
        field: String,
    },
    /// A literal value inside the value list of an `IN`
    ValueList {
        /// The field this list is being written for
        field: String,
    },
    /// Another value in an `IN` list, or the `)` that closes it
    ListContinuation {
        /// The field this list is being written for
        field: String,
    },
    /// The count for a `LIMIT` clause
    LimitCount,
    /// Another condition, a limit, or the end of the query
    Continuation,
    /// Nothing but the end of the query
    End,
    /// A part of an `INSERT`, `UPDATE` or `DELETE` that no read has
    Write(ExpectingWrite),
    /// A part of a `SCAN` or a `LIST` that no `SELECT` has
    Scan(ExpectingScan),
    /// A part only a `SHOW` has
    Show(ExpectingShow),
    /// Nothing at all, either because the query is already complete or because it is malformed
    Nothing,
}

/// The kind of thing a write's grammar expects at the cursor
/// ([F188](../../../../../docs/src/features/shql-writes.md))
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectingWrite {
    /// The `INTO` of an `INSERT`
    Into,
    /// The `(` that opens an `INSERT`'s fields
    OpenFields,
    /// The name of a field an `INSERT` gives a value
    InsertField,
    /// Another of an `INSERT`'s fields, or the `)` that closes them
    InsertFieldEnd,
    /// The `VALUES` of an `INSERT`
    Values,
    /// The `(` that opens an `INSERT`'s values
    OpenValues,
    /// Another of an `INSERT`'s values, or the `)` that closes them
    InsertValueEnd {
        /// Whether every field named has its value
        filled: bool,
    },
    /// The end of an `INSERT`, or the `IF` before its `NOT EXISTS`
    /// ([F189](../../../../../docs/src/features/shql-conditions.md))
    InsertEnd,
    /// The `NOT` of an `IF NOT EXISTS`
    Not,
    /// The `EXISTS` of an `IF NOT EXISTS`
    Exists,
    /// The `SET` of an `UPDATE`
    Set,
    /// The name of a field an `UPDATE` sets
    SetField,
    /// Another field to set, or the `WHERE` that names the row
    SetEnd,
    /// The name of a field of the row's key
    KeyField,
    /// Another field of the row's key, the `IF` that holds the row to more, or the end of the statement
    KeyEnd,
    /// The name of a filter field an `IF` holds the row to
    ConditionField,
    /// Another field to hold the row to, or the end of the statement
    ConditionEnd,
    /// The `=` between a field and its value
    Equals {
        /// The field whose value comes next
        field: String,
    },
    /// A literal value, which may be a list or a map
    Value {
        /// The field this value is being written for
        field: String,
    },
}

/// The statement a cursor is in, by its first keyword
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Statement {
    /// A read
    Select,
    /// An `INSERT`
    Insert,
    /// An `UPDATE`
    Update,
    /// A `DELETE`
    Delete,
}

/// The clause of a write the tokens have got to, which says what follows a value in it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteClause {
    /// The values of an `INSERT`
    Values,
    /// The `SET` of an `UPDATE`
    Set,
    /// The `WHERE` of an `UPDATE` or a `DELETE`
    Key,
    /// The `IF` of an `UPDATE` or a `DELETE`
    Condition,
}

/// Where the cursor sits in a partially typed query
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionContext {
    /// What the grammar expects at the cursor
    pub expecting: Expecting,
    /// The table named after `FROM`, or by a write or a scan, if one has been typed yet
    ///
    /// An aggregate comes before its table, so in one this is the table named after the cursor, if there is one.
    pub table: Option<String>,
    /// The fields the clause of a write or a scan has named before the cursor, in order; empty in a `SELECT`
    pub named: Vec<String>,
    /// The byte offset the word under the cursor starts at
    pub word_start: usize,
    /// The byte offset the word under the cursor ends at, which is always the cursor
    pub word_end: usize,
    /// The word under the cursor, which is empty when the cursor follows whitespace
    pub word: String,
    /// The latency level an `AT` before the query named, if one did, after which no second `AT` is offered
    /// ([Resolved #533](../../../../../docs/src/appendix/resolved/m40-review-edges.md))
    pub level: Option<LatencyLevel>,
}

/// A single token in the text before the word under the cursor
///
/// This is far coarser than the real grammar on purpose — it only needs to be good enough to
/// track which clause we are in, and it must never fail on text that is still being typed.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Token {
    /// An identifier or a keyword
    Ident(String),
    /// The `*` projection
    Star,
    /// An `=` sign
    Equals,
    /// One of the range operators `<`, `<=`, `>`, or `>=`
    RangeOperator,
    /// The `(` opening an `IN` list
    OpenParen,
    /// The `)` closing an `IN` list
    CloseParen,
    /// A `,` separating the values of an `IN` list
    Comma,
    /// The `[` or `{` opening a list or a map
    OpenNested,
    /// The `]` or `}` closing one
    CloseNested,
    /// A `;` terminator
    Semicolon,
    /// A quoted string literal
    String,
    /// A numeric literal
    Number,
}

/// Whether two strings are the same ignoring case
///
/// # Arguments
///
/// * `token` - The token to compare
/// * `keyword` - The keyword to compare it against
pub(super) fn is_keyword(token: &str, keyword: &str) -> bool {
    token.eq_ignore_ascii_case(keyword)
}

/// Whether a token is a whole literal
///
/// # Arguments
///
/// * `token` - The token
fn is_literal(token: &Token) -> bool {
    match token {
        Token::String | Token::Number => true,
        // the literals that are spelled as words
        Token::Ident(word) => is_literal_word(word),
        _ => false,
    }
}

/// Whether a word is a literal: a boolean, a null, an infinity or a `NaN`
///
/// # Arguments
///
/// * `word` - The word, in any case
pub(super) fn is_literal_word(word: &str) -> bool {
    ["true", "false", "null"].iter().any(|literal| is_keyword(word, literal)) || nonfinite(word).is_some()
}

/// How long the infinity some text begins with is, if a sign and then the whole of its word are there
///
/// # Arguments
///
/// * `text` - The text
fn signed_infinity(text: &str) -> Option<usize> {
    // one with no sign is a word as any other is
    let word = text.strip_prefix(['-', '+'])?;
    let len = text.len() - word.trim_start_matches(is_ident_continue).len();
    nonfinite(&text[..len]).map(|_| len)
}

/// The table an aggregate being typed is of, from the `FROM` after the cursor, if there is one
///
/// # Arguments
///
/// * `rest` - The text after the cursor
fn table_after(rest: &str) -> Option<String> {
    let mut tokens = tokenize(rest).into_iter();
    // the first FROM there is, and the name right after it
    tokens.find(|token| matches!(token, Token::Ident(word) if is_keyword(word, "FROM")))?;
    match tokens.next() {
        Some(Token::Ident(name)) => Some(name),
        _ => None,
    }
}

/// Find the word the cursor is sitting in
///
/// This walks backwards over identifier characters, which is the same set the parser's
/// `identifier` rule accepts, so the word we highlight can never disagree with the word the
/// parser would read. Numeric literals are picked up too since digits continue an identifier.
///
/// # Arguments
///
/// * `query` - The query being typed
/// * `cursor` - The byte offset of the cursor in the query
fn word_start(query: &str, cursor: usize) -> usize {
    // walk backwards from the cursor for as long as we see identifier characters
    query[..cursor]
        .char_indices()
        .rev()
        .take_while(|(_, c)| is_ident_continue(*c))
        .map(|(index, _)| index)
        .last()
        .unwrap_or(cursor)
}

/// Whether the cursor is inside an unterminated string literal
///
/// A quote inside a string literal is written twice, which adds two quotes and so never changes
/// the parity, so an odd number of quotes before the cursor still means we are inside one and
/// have no business suggesting identifiers.
///
/// # Arguments
///
/// * `head` - The text before the cursor
fn in_string_literal(head: &str) -> bool {
    head.chars().filter(|c| *c == '\'').count() % 2 == 1
}

/// Break the text before the word under the cursor into coarse tokens
///
/// # Arguments
///
/// * `head` - The text before the word under the cursor
pub(super) fn tokenize(head: &str) -> Vec<Token> {
    // where each token was is only for what draws them
    tokenize_placed(head).into_iter().map(|(token, _)| token).collect()
}

/// Break text into coarse tokens, each with the bytes of the text it was read from
///
/// Anything that isn't recognized is skipped rather than raising an error, since this runs
/// against text that is still being typed.
///
/// # Arguments
///
/// * `head` - The text to break up
pub(super) fn tokenize_placed(head: &str) -> Vec<(Token, Range<usize>)> {
    // build the tokens we find in this text
    let mut tokens = Vec::new();
    // step through our text a character at a time
    let mut chars = head.char_indices().peekable();
    while let Some((index, current)) = chars.next() {
        let token = match current {
            // skip over any whitespace between tokens
            _ if current.is_whitespace() => continue,
            // the projection star
            '*' => Token::Star,
            // the equals sign separating a field from its value
            '=' => Token::Equals,
            // a range operator, whose one and two character spellings both start the same way
            '<' | '>' => {
                // swallow the `=` of `<=` and `>=` so it is not read as a second operator
                if chars.peek().is_some_and(|(_, next)| *next == '=') {
                    chars.next();
                }
                Token::RangeOperator
            }
            // the parens wrapping the values of an IN list
            '(' => Token::OpenParen,
            ')' => Token::CloseParen,
            // the brackets of a list and the braces of a map, which a write's values may be
            '[' | '{' => Token::OpenNested,
            ']' | '}' => Token::CloseNested,
            // the separator between the values of an IN list
            ',' => Token::Comma,
            // the optional query terminator
            ';' => Token::Semicolon,
            // a string literal, which runs until a quote that is not doubled or the end of the text
            '\'' => {
                // consume everything up to and including the closing quote
                while let Some((_, next)) = chars.next() {
                    // a quote followed by another is one quote inside the literal, not its end
                    if next == '\'' && chars.next_if(|(_, after)| *after == '\'').is_none() {
                        break;
                    }
                }
                Token::String
            }
            // an identifier or keyword
            _ if is_ident_start(current) => {
                // find the end of this identifier
                let mut end = index + current.len_utf8();
                while let Some((next_index, next)) = chars.peek() {
                    // stop as soon as we see something that can't continue an identifier
                    if !is_ident_continue(*next) {
                        break;
                    }
                    end = next_index + next.len_utf8();
                    chars.next();
                }
                Token::Ident(head[index..end].to_string())
            }
            // an infinity and the sign before it, which are one number
            _ if signed_infinity(&head[index..]).is_some() => {
                // the sign is taken already, and the word goes on for as long as one does
                while chars.next_if(|(_, next)| is_ident_continue(*next)).is_some() {}
                Token::Number
            }
            // a numeric literal, which can't start an identifier so it must be a number
            _ => {
                // consume the rest of this number
                let mut last = current;
                while let Some((at, next)) = chars.peek().copied() {
                    // an exponent is part of its number, and its sign with it, once it is no word
                    if matches!(next, 'e' | 'E') && (last.is_ascii_digit() || last == '.') {
                        let after = &head[at + 1..];
                        let digits = after.strip_prefix(['-', '+']).unwrap_or(after);
                        if digits.starts_with(is_ident_continue) && !digits.starts_with(|c: char| c.is_ascii_digit()) {
                            break;
                        }
                        // step over the `e`, and over the sign if there is one
                        chars.next();
                        if digits.len() < after.len() {
                            chars.next();
                        }
                        last = next;
                        continue;
                    }
                    if !next.is_ascii_digit() && next != '.' {
                        break;
                    }
                    last = next;
                    chars.next();
                }
                Token::Number
            }
        };
        // it ends where the next character begins
        let end = chars.peek().map_or(head.len(), |(next, _)| *next);
        tokens.push((token, index..end));
    }
    tokens
}

/// How far the tokens of a write have got
#[derive(Debug)]
struct WriteWalk {
    /// The statement the tokens are of
    statement: Statement,
    /// The clause they have got to, which a value's end depends on
    clause: WriteClause,
    /// How many of an `INSERT`'s fields have been given a value
    filled: usize,
    /// How many lists and maps of a value are still open
    nested: usize,
}

impl Default for WriteWalk {
    /// Start before any token, in what is a read until a keyword says otherwise
    fn default() -> Self {
        WriteWalk {
            statement: Statement::Select,
            clause: WriteClause::Key,
            filled: 0,
            nested: 0,
        }
    }
}

impl WriteWalk {
    /// Step past a token of a write, or answer `None` for one of a read
    ///
    /// # Arguments
    ///
    /// * `current` - What the grammar expected before this token
    /// * `token` - The token
    /// * `context` - The context being built, whose table and named fields this keeps
    fn step(&mut self, current: &Expecting, token: &Token, context: &mut CompletionContext) -> Option<Expecting> {
        // the first keyword says whether this is a write at all, and which
        if *current == Expecting::Select {
            let Token::Ident(word) = token else {
                return None;
            };
            let (statement, next) = if is_keyword(word, "INSERT") {
                (Statement::Insert, Expecting::Write(ExpectingWrite::Into))
            } else if is_keyword(word, "UPDATE") {
                (Statement::Update, Expecting::Table)
            } else if is_keyword(word, "DELETE") {
                (Statement::Delete, Expecting::From)
            } else {
                return None;
            };
            self.statement = statement;
            return Some(next);
        }
        // the table a write names, and what its statement has next
        let next = match (self.statement, current, token) {
            (Statement::Select, _, _) => return None,
            (Statement::Delete, Expecting::From, Token::Ident(word)) if is_keyword(word, "FROM") => Expecting::Table,
            (statement, Expecting::Table, Token::Ident(name)) => {
                context.table = Some(name.clone());
                match statement {
                    Statement::Insert => Expecting::Write(ExpectingWrite::OpenFields),
                    Statement::Update => Expecting::Write(ExpectingWrite::Set),
                    Statement::Select | Statement::Delete => Expecting::Where,
                }
            }
            (_, Expecting::Where, Token::Ident(word)) if is_keyword(word, "WHERE") => {
                self.start(WriteClause::Key, context)
            }
            (_, Expecting::Write(expecting), token) => self.step_write(expecting, token, context),
            // anything else means this write is malformed
            _ => Expecting::Nothing,
        };
        Some(next)
    }

    /// Step past a token where the grammar expected a part only a write has
    ///
    /// # Arguments
    ///
    /// * `current` - What the grammar expected before this token
    /// * `token` - The token
    /// * `context` - The context being built, whose named fields this keeps
    fn step_write(&mut self, current: &ExpectingWrite, token: &Token, context: &mut CompletionContext) -> Expecting {
        use ExpectingWrite as Write;
        let next = match (current, token) {
            // the keywords and parens around an insert's fields and its values
            (Write::Into, Token::Ident(word)) if is_keyword(word, "INTO") => return Expecting::Table,
            (Write::OpenFields, Token::OpenParen) => Write::InsertField,
            (Write::InsertField, Token::Ident(field)) => {
                context.named.push(field.clone());
                Write::InsertFieldEnd
            }
            (Write::InsertFieldEnd, Token::Comma) => Write::InsertField,
            (Write::InsertFieldEnd, Token::CloseParen) => Write::Values,
            (Write::Values, Token::Ident(word)) if is_keyword(word, "VALUES") => Write::OpenValues,
            (Write::OpenValues, Token::OpenParen) => {
                self.clause = WriteClause::Values;
                return self.next_insert_value(context);
            }
            (Write::InsertValueEnd { filled: false }, Token::Comma) => return self.next_insert_value(context),
            // the one condition an insert takes, after which nothing is left
            (Write::InsertValueEnd { filled: true }, Token::CloseParen) => Write::InsertEnd,
            (Write::InsertEnd, Token::Ident(word)) if is_keyword(word, "IF") => Write::Not,
            (Write::Not, Token::Ident(word)) if is_keyword(word, "NOT") => Write::Exists,
            // an update's fields, up to the WHERE that names its row
            (Write::Set, Token::Ident(word)) if is_keyword(word, "SET") => {
                return self.start(WriteClause::Set, context);
            }
            (Write::SetEnd, Token::Comma) => Write::SetField,
            (Write::SetEnd, Token::Ident(word)) if is_keyword(word, "WHERE") => {
                return self.start(WriteClause::Key, context);
            }
            // the fields of the key, joined by AND alone, up to an IF
            (Write::KeyEnd, Token::Ident(word)) if is_keyword(word, "AND") => Write::KeyField,
            (Write::KeyEnd, Token::Ident(word)) if is_keyword(word, "IF") => {
                return self.start(WriteClause::Condition, context);
            }
            // the fields of the condition, joined the same way
            (Write::ConditionEnd, Token::Ident(word)) if is_keyword(word, "AND") => Write::ConditionField,
            // a field, its equals sign and its value
            (Write::SetField | Write::KeyField | Write::ConditionField, Token::Ident(field)) => {
                context.named.push(field.clone());
                Write::Equals { field: field.clone() }
            }
            (Write::Equals { field }, Token::Equals) => Write::Value { field: field.clone() },
            (Write::Value { field }, token) => return self.step_value(field, token, context),
            // anything else means this write is malformed or finished
            _ => return Expecting::Nothing,
        };
        Expecting::Write(next)
    }

    /// Step past a token of a value, which ends once every list and map in it is closed
    ///
    /// # Arguments
    ///
    /// * `field` - The field the value is for
    /// * `token` - The token
    /// * `context` - The context being built
    fn step_value(&mut self, field: &str, token: &Token, context: &CompletionContext) -> Expecting {
        // keep count of the lists and maps this value is inside
        match token {
            Token::OpenNested => self.nested += 1,
            Token::CloseNested if self.nested > 0 => self.nested -= 1,
            // a literal on its own is a whole value
            token if is_literal(token) => (),
            // anything may be between the brackets of a value, and nothing else is one
            _ if self.nested > 0 => (),
            _ => return Expecting::Nothing,
        }
        // a value still open goes on
        if self.nested > 0 {
            return Expecting::Write(ExpectingWrite::Value { field: field.to_owned() });
        }
        // and what follows a whole one is its clause's to say
        Expecting::Write(match self.clause {
            WriteClause::Values => {
                self.filled += 1;
                ExpectingWrite::InsertValueEnd {
                    filled: self.filled >= context.named.len(),
                }
            }
            WriteClause::Set => ExpectingWrite::SetEnd,
            WriteClause::Key => ExpectingWrite::KeyEnd,
            WriteClause::Condition => ExpectingWrite::ConditionEnd,
        })
    }

    /// Start a clause that names fields of its own
    ///
    /// # Arguments
    ///
    /// * `clause` - The clause to start
    /// * `context` - The context being built, whose named fields are forgotten
    fn start(&mut self, clause: WriteClause, context: &mut CompletionContext) -> Expecting {
        self.clause = clause;
        context.named.clear();
        Expecting::Write(match clause {
            // an insert's values name no field, and are never started here
            WriteClause::Key | WriteClause::Values => ExpectingWrite::KeyField,
            WriteClause::Set => ExpectingWrite::SetField,
            WriteClause::Condition => ExpectingWrite::ConditionField,
        })
    }

    /// Expect the value of the next field an `INSERT` named
    ///
    /// # Arguments
    ///
    /// * `context` - The context being built, which holds those fields
    fn next_insert_value(&self, context: &CompletionContext) -> Expecting {
        match context.named.get(self.filled) {
            Some(field) => Expecting::Write(ExpectingWrite::Value { field: field.clone() }),
            None => Expecting::Nothing,
        }
    }
}

/// How far the tokens of a statement of any kind have got
#[derive(Debug)]
pub(super) struct Walk {
    /// What the grammar expects next, which is nothing once the statement is malformed or finished
    pub(super) expecting: Expecting,
    /// How far they have got as a write
    writing: WriteWalk,
    /// How far they have got as a scan or a listing
    scanning: scan::ScanWalk,
    /// How far they have got as a `SHOW`
    showing: show::ShowWalk,
    /// How many lists and maps of a read's value are still open
    nested: usize,
}

impl Default for Walk {
    /// Start before any token, where a statement begins
    fn default() -> Self {
        Walk {
            expecting: Expecting::Select,
            writing: WriteWalk::default(),
            scanning: scan::ScanWalk::default(),
            showing: show::ShowWalk::default(),
            nested: 0,
        }
    }
}

impl Walk {
    /// Step past a token
    ///
    /// # Arguments
    ///
    /// * `token` - The token
    /// * `context` - The context being built, whose table and named fields this keeps
    pub(super) fn step(&mut self, token: &Token, context: &mut CompletionContext) {
        // take what we expected before this token so we can match on it by value
        let current = std::mem::replace(&mut self.expecting, Expecting::Nothing);
        // there is no recovering from a malformed statement, and nothing after a finished one
        if current == Expecting::Nothing {
            return;
        }
        // a read's value may be a list or a map, which ends once every one it opened is closed
        if matches!(current, Expecting::Value { .. } | Expecting::ValueList { .. })
            && (self.nested > 0 || matches!(token, Token::OpenNested))
        {
            match token {
                Token::OpenNested => self.nested += 1,
                Token::CloseNested => self.nested -= 1,
                // anything may be between its brackets
                _ => (),
            }
            self.expecting = match current {
                open if self.nested > 0 => open,
                Expecting::ValueList { field } => Expecting::ListContinuation { field },
                _ => self.scanning.settle(Expecting::Continuation),
            };
            return;
        }
        // a write has a walk of its own past its first keyword, and so do a scan with a listing, and a SHOW
        let own = self.writing.step(&current, token, context);
        let own = own.or_else(|| self.scanning.step(&current, token, context));
        if let Some(next) = own.or_else(|| self.showing.step(&current, token, context)) {
            self.expecting = next;
            return;
        }
        let next = match (current, token) {
            // the SELECT that starts every query
            (Expecting::Select, Token::Ident(word)) if is_keyword(word, "SELECT") => {
                Expecting::Star
            }
            // an AT before it, naming the query's latency level (F173), once at most (Resolved #533)
            (Expecting::Select, Token::Ident(word)) if is_keyword(word, "AT") && context.level.is_none() => {
                Expecting::Level
            }
            // the level it names, after which the query starts as it always does
            (Expecting::Level, Token::Ident(word)) => match LatencyLevel::parse(word) {
                Ok(level) => {
                    context.level = Some(level);
                    Expecting::Select
                }
                Err(_) => Expecting::Nothing,
            },
            // the projection, which is either a star or the name of a projection
            (Expecting::Star, Token::Star) => Expecting::From,
            (Expecting::Star, Token::Ident(_)) => Expecting::From,
            // the FROM naming which table to read
            (Expecting::From, Token::Ident(word)) if is_keyword(word, "FROM") => Expecting::Table,
            // the table itself, which we hang on to so we can complete its fields later
            (Expecting::Table, Token::Ident(name)) => {
                context.table = Some(name.clone());
                Expecting::Where
            }
            // the mandatory WHERE clause
            (Expecting::Where, Token::Ident(word)) if is_keyword(word, "WHERE") => Expecting::Field,
            // a field name to constrain, which we hang on to so we can suggest its values
            (Expecting::Field, Token::Ident(field)) => Expecting::Operator {
                field: field.clone(),
            },
            // the equals sign separating that field from its value
            (Expecting::Operator { field }, Token::Equals) => Expecting::Value { field },
            // a range operator, which bounds that field at the value that follows it
            (Expecting::Operator { field }, Token::RangeOperator) => Expecting::Value { field },
            // the IN keyword, which gives that field a whole list of values instead
            (Expecting::Operator { field }, Token::Ident(word)) if is_keyword(word, "IN") => {
                Expecting::OpenList { field }
            }
            // the paren opening that list
            (Expecting::OpenList { field }, Token::OpenParen) => Expecting::ValueList { field },
            // a literal value, completing this condition
            (Expecting::Value { .. }, Token::String | Token::Number) => Expecting::Continuation,
            // a literal that is a word, which also completes this condition
            (Expecting::Value { .. }, Token::Ident(word)) if is_literal_word(word) => Expecting::Continuation,
            // a literal value inside a list, which can be followed by another
            (Expecting::ValueList { field }, Token::String | Token::Number) => {
                Expecting::ListContinuation { field }
            }
            // a literal that is a word inside a list
            (Expecting::ValueList { field }, Token::Ident(word)) if is_literal_word(word) => {
                Expecting::ListContinuation { field }
            }
            // a comma joining another value onto this list
            (Expecting::ListContinuation { field }, Token::Comma) => Expecting::ValueList { field },
            // the paren closing this list, which completes the condition
            (Expecting::ListContinuation { .. }, Token::CloseParen) => Expecting::Continuation,
            // another condition joined onto this one
            (Expecting::Continuation, Token::Ident(word)) if is_keyword(word, "AND") => {
                Expecting::Field
            }
            // another value for a field, written as an OR rather than as an IN list
            (Expecting::Continuation, Token::Ident(word)) if is_keyword(word, "OR") => {
                Expecting::Field
            }
            // a limit on how many rows to return
            (Expecting::Continuation, Token::Ident(word)) if is_keyword(word, "LIMIT") => {
                Expecting::LimitCount
            }
            // the count for that limit, after which only the terminator is left
            (Expecting::LimitCount, Token::Number) => Expecting::End,
            // the terminator, which ends the query
            (Expecting::Continuation | Expecting::End, Token::Semicolon) => Expecting::Nothing,
            // anything else means this query is malformed, so we have nothing to offer
            _ => Expecting::Nothing,
        };
        // what follows a condition of a scan is not what follows a read's
        self.expecting = self.scanning.settle(next);
    }
}

/// Work out where the cursor sits in a partially typed query
///
/// # Arguments
///
/// * `query` - The query being typed
/// * `cursor` - The byte offset of the cursor in the query, which must be on a character boundary
///
/// # Examples
///
/// ```
/// use shoal_proto::shared::queries::parser::{analyze, Expecting};
///
/// let query = "SELECT * FROM Movie WHERE ti";
/// let context = analyze(query, query.len());
///
/// assert_eq!(context.expecting, Expecting::Field);
/// assert_eq!(context.table.as_deref(), Some("Movie"));
/// assert_eq!(context.word, "ti");
/// ```
pub fn analyze(query: &str, cursor: usize) -> CompletionContext {
    // clamp the cursor so a stale cursor can never panic on a slice
    let cursor = cursor.min(query.len());
    // find the word we are in the middle of typing
    let start = word_start(query, cursor);
    // build the context we will return, which we only ever change the expectation of
    let mut context = CompletionContext {
        expecting: Expecting::Nothing,
        table: None,
        named: Vec::new(),
        word_start: start,
        word_end: cursor,
        word: query[start..cursor].to_string(),
        level: None,
    };
    // a cursor inside a string literal is typing data, not anything we can complete
    if in_string_literal(&query[..start]) {
        return context;
    }
    // walk the tokens before this word to find out what the grammar expects here
    let mut walk = Walk::default();
    for token in tokenize(&query[..start]) {
        walk.step(&token, &mut context);
        // there is no recovering from a malformed query, so stop walking it
        if walk.expecting == Expecting::Nothing {
            break;
        }
    }
    let Walk { expecting, writing, nested, .. } = walk;
    // an aggregate's table comes after it, so look for it past the cursor
    if matches!(expecting, Expecting::Scan(ExpectingScan::Argument { .. })) {
        context.table = table_after(&query[cursor..]);
    }
    // inside a list or a map anything could be typed, so there is nothing to offer
    context.expecting = if writing.nested + nested > 0 { Expecting::Nothing } else { expecting };
    context
}

/// The kind of thing a suggestion is
#[cfg(feature = "shql-complete")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuggestionKind {
    /// A SHQL keyword or piece of punctuation
    Keyword,
    /// The name of a table
    Table,
    /// The name of a field
    Field,
    /// The name of a projection
    Projection,
    /// The name of a bucket
    Bucket,
    /// A literal value
    Value,
}

/// A single thing the user could type at the cursor
#[cfg(feature = "shql-complete")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Suggestion {
    /// The text to splice into the query
    pub text: String,
    /// The kind of thing this suggestion is
    pub kind: SuggestionKind,
    /// A short annotation describing this suggestion, which may be empty
    pub detail: String,
}

#[cfg(feature = "shql-complete")]
impl Suggestion {
    /// Create a new suggestion
    ///
    /// # Arguments
    ///
    /// * `text` - The text to splice into the query
    /// * `kind` - The kind of thing this suggestion is
    /// * `detail` - A short annotation describing this suggestion
    fn new<T: Into<String>, D: Into<String>>(text: T, kind: SuggestionKind, detail: D) -> Self {
        Suggestion {
            text: text.into(),
            kind,
            detail: detail.into(),
        }
    }

    /// Get the text to splice into a query when this suggestion is accepted
    ///
    /// Most suggestions are followed by another token, so they get a trailing space. The ones
    /// that either open a literal or end the query do not.
    pub fn insert_text(&self) -> String {
        // an opening quote, paren, bracket or brace and a terminator are never followed by anything
        // we would add a space for, and neither is an aggregate's name with its paren
        if self.text.ends_with(['\'', ';', '(', '[', '{']) {
            self.text.clone()
        } else {
            format!("{} ", self.text)
        }
    }
}

/// A ranked list of suggestions and the span of the query they replace
#[cfg(feature = "shql-complete")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Completions {
    /// The suggestions themselves, best match first
    pub items: Vec<Suggestion>,
    /// The byte offset the accepted text should be spliced in at
    pub word_start: usize,
    /// The byte offset the accepted text should be spliced in up to
    pub word_end: usize,
    /// Whether the statement needs none of these: it runs as it stands, or it has no word begun where it may end
    ///
    /// A menu that takes the enter which runs a statement is to stay shut over one of these until it is asked for.
    pub whole: bool,
}

#[cfg(feature = "shql-complete")]
impl AsRef<str> for Suggestion {
    fn as_ref(&self) -> &str {
        &self.text
    }
}

/// Strip module paths out of a type name
///
/// [`std::any::type_name`] returns fully qualified names, so a `String` field comes back as
/// `alloc::string::String`. Only the last segment of each path is worth showing a user.
///
/// # Arguments
///
/// * `name` - The fully qualified type name to shorten
pub(super) fn short_type_name(name: &str) -> String {
    // build the shortened name
    let mut short = String::with_capacity(name.len());
    // the path segment we are currently reading
    let mut segment = String::new();
    // step through the name a character at a time
    let mut chars = name.chars().peekable();
    while let Some(current) = chars.next() {
        if is_ident_continue(current) {
            // this character is part of the segment we are reading
            segment.push(current);
        } else if current == ':' && chars.peek() == Some(&':') {
            // this segment was a module path, so drop it along with its separator
            segment.clear();
            chars.next();
        } else {
            // this segment was a real type name, so keep it and whatever ended it
            short.push_str(&segment);
            segment.clear();
            short.push(current);
        }
    }
    short.push_str(&segment);
    short
}

/// Probe a field's validator to find the name of its type
///
/// [`make_validator`](super::make_validator) hands back the field's type name whenever a value
/// deserializes, so feeding it one literal of each shape tells us what the field is without
/// needing the type itself.
///
/// # Arguments
///
/// * `validator` - The validator for the field to probe
#[cfg(feature = "shql-complete")]
fn probe_type_name(validator: TypeValidator) -> Option<String> {
    // try one literal of each shape until one of them deserializes
    [
        Literal::Bool(true),
        Literal::Int(0),
        Literal::String(String::new()),
        Literal::Null,
    ]
    .iter()
    .find_map(|value| validator(value).ok())
    .map(|name| short_type_name(&name))
}

/// Build the literals a field will accept
///
/// # Arguments
///
/// * `validator` - The validator for the field to build literals for
#[cfg(feature = "shql-complete")]
fn value_suggestions(validator: TypeValidator) -> Vec<Suggestion> {
    // build the literals this field accepts
    let mut suggestions = Vec::new();
    // booleans are the only values we can offer in full
    if let Ok(name) = validator(&Literal::Bool(true)) {
        let detail = short_type_name(&name);
        suggestions.push(Suggestion::new(
            "true",
            SuggestionKind::Value,
            detail.clone(),
        ));
        suggestions.push(Suggestion::new("false", SuggestionKind::Value, detail));
    }
    // a nullable field can be matched against null
    if let Ok(name) = validator(&Literal::Null) {
        suggestions.push(Suggestion::new(
            "null",
            SuggestionKind::Value,
            short_type_name(&name),
        ));
    }
    // a string field at least gets its opening quote
    if let Ok(name) = validator(&Literal::String(String::new())) {
        suggestions.push(Suggestion::new(
            "'",
            SuggestionKind::Value,
            short_type_name(&name),
        ));
    }
    suggestions
}

/// Build a keyword suggestion in the case the user is typing
///
/// Keywords are case insensitive in SHQL, so somebody typing `sel` should be offered `select`
/// rather than having their query shift under them.
///
/// # Arguments
///
/// * `keyword` - The canonical uppercase keyword
/// * `word` - The word the user is in the middle of typing
#[cfg(feature = "shql-complete")]
fn keyword_suggestion(keyword: &str, word: &str) -> Suggestion {
    // match the case the user has typed so far, defaulting to the canonical uppercase
    let text = if !word.is_empty() && !word.chars().any(char::is_uppercase) {
        keyword.to_lowercase()
    } else {
        keyword.to_string()
    };
    Suggestion::new(text, SuggestionKind::Keyword, "keyword")
}

/// Build the annotation shown next to a field
///
/// # Arguments
///
/// * `role` - The role this field plays in a query
/// * `type_name` - The name of this field's type, if we could probe it
#[cfg(feature = "shql-complete")]
fn field_detail(role: FieldRole, type_name: Option<String>) -> String {
    // name the role this field plays
    let role = match role {
        FieldRole::Partition => "partition",
        FieldRole::Sort => "sort",
        FieldRole::Filter => "filter",
    };
    // pair it with the field's type when we know it
    match type_name {
        Some(type_name) => format!("{} {}", role, type_name),
        None => role.to_string(),
    }
}

/// Build the annotation shown next to a column a write names
///
/// # Arguments
///
/// * `column` - The column
#[cfg(feature = "shql-complete")]
fn column_detail(column: &ColumnInfo) -> String {
    // every role it was declared with, then its type
    let mut words: Vec<String> = column.roles.iter().map(ToString::to_string).collect();
    words.push(if column.optional {
        format!("Option<{}>", column.type_name)
    } else {
        column.type_name.clone()
    });
    words.join(" ")
}

/// The columns that pass a test and that a clause has not named yet
///
/// # Arguments
///
/// * `columns` - The columns of the table
/// * `named` - The fields the clause has named
/// * `wanted` - The test
#[cfg(feature = "shql-complete")]
fn columns_left<'a>(columns: &'a [ColumnInfo], named: &[String], wanted: &dyn Fn(&ColumnInfo) -> bool) -> Vec<&'a ColumnInfo> {
    columns.iter().filter(|column| wanted(column) && !named.iter().any(|named| named == column.name)).collect()
}

/// Whether a column is one a row is found by
///
/// # Arguments
///
/// * `column` - The column
#[cfg(feature = "shql-complete")]
fn is_keyed(column: &ColumnInfo) -> bool {
    column.has_role(ColumnRole::Partition) || column.has_role(ColumnRole::Sort)
}

/// The literals a field of the statement's table will accept
///
/// # Arguments
///
/// * `context` - Where the cursor sits in the statement
/// * `field` - The field
#[cfg(feature = "shql-complete")]
fn field_values<S: QuerySupport>(context: &CompletionContext, field: &str) -> Vec<Suggestion> {
    let Some(validator) = context.table.as_ref().and_then(|table| S::table_field_validator(table, field)) else {
        return Vec::new();
    };
    let mut values = value_suggestions(validator);
    // the opening of a list or a map, where the field is one
    for (opening, empty) in [("[", Literal::List(Vec::new())), ("{", Literal::Map(BTreeMap::new()))] {
        if let Ok(name) = validator(&empty) {
            values.push(Suggestion::new(opening, SuggestionKind::Value, short_type_name(&name)));
        }
    }
    values
}

/// Build every candidate that could follow the cursor in a part only a write has
///
/// # Arguments
///
/// * `expecting` - What the write's grammar expects
/// * `context` - Where the cursor sits in the statement
#[cfg(feature = "shql-complete")]
fn write_candidates<S: QuerySupport>(expecting: &ExpectingWrite, context: &CompletionContext) -> Vec<Suggestion> {
    // the columns this clause has not named yet that pass a test, as suggestions
    let columns = context.table.as_ref().and_then(|table| S::table_columns(table)).unwrap_or_default();
    let left = |wanted: &dyn Fn(&ColumnInfo) -> bool| -> Vec<Suggestion> {
        columns_left(&columns, &context.named, wanted)
            .into_iter()
            .map(|column| Suggestion::new(column.name, SuggestionKind::Field, column_detail(column)))
            .collect()
    };
    // a keyword a whole statement may go on with, which [`may_end`] has the menu stay shut over until it is begun
    let optional = |keyword: &str| vec![keyword_suggestion(keyword, &context.word)];
    // the columns an update may set, and those a condition may hold a row to
    let settable = |column: &ColumnInfo| column.has_role(ColumnRole::Update);
    let filtered = super::write::may_condition;
    match expecting {
        // the keywords and punctuation that hold a write together
        ExpectingWrite::Into => vec![keyword_suggestion("INTO", &context.word)],
        ExpectingWrite::Values => vec![keyword_suggestion("VALUES", &context.word)],
        ExpectingWrite::Set => vec![keyword_suggestion("SET", &context.word)],
        ExpectingWrite::OpenFields => vec![Suggestion::new("(", SuggestionKind::Keyword, "start of the fields")],
        ExpectingWrite::OpenValues => vec![Suggestion::new("(", SuggestionKind::Keyword, "start of the values")],
        ExpectingWrite::Equals { .. } => vec![Suggestion::new("=", SuggestionKind::Keyword, "equals")],
        // a row has to be given every field that is not optional, so those come first
        ExpectingWrite::InsertField => {
            let mut fields = left(&|column| !column.optional);
            fields.extend(left(&|column| column.optional));
            fields
        }
        // the fields can end only once none that has to be given is left
        ExpectingWrite::InsertFieldEnd => {
            let mut next = Vec::new();
            if !left(&|_| true).is_empty() {
                next.push(Suggestion::new(",", SuggestionKind::Keyword, "another field"));
            }
            if left(&|column| !column.optional).is_empty() {
                next.push(Suggestion::new(")", SuggestionKind::Keyword, "end of the fields"));
            }
            next
        }
        ExpectingWrite::InsertValueEnd { filled: false } => {
            vec![Suggestion::new(",", SuggestionKind::Keyword, "another value")]
        }
        ExpectingWrite::InsertValueEnd { filled: true } => {
            vec![Suggestion::new(")", SuggestionKind::Keyword, "end of the values")]
        }
        // only what the binder would take
        ExpectingWrite::SetField => left(&settable),
        ExpectingWrite::SetEnd => {
            let mut next = vec![keyword_suggestion("WHERE", &context.word)];
            if !left(&settable).is_empty() {
                next.push(Suggestion::new(",", SuggestionKind::Keyword, "another field"));
            }
            next
        }
        ExpectingWrite::KeyField => left(&is_keyed),
        // a whole key may end the statement, or go on to an IF where the table has a field for one
        ExpectingWrite::KeyEnd if left(&is_keyed).is_empty() => {
            if columns.iter().any(filtered) { optional("IF") } else { Vec::new() }
        }
        ExpectingWrite::KeyEnd => vec![keyword_suggestion("AND", &context.word)],
        // only what a condition may name, and another only while one is left
        ExpectingWrite::ConditionField => left(&filtered),
        ExpectingWrite::ConditionEnd if left(&filtered).is_empty() => Vec::new(),
        ExpectingWrite::ConditionEnd => optional("AND"),
        // an insert's one condition, a word at a time
        ExpectingWrite::InsertEnd => optional("IF"),
        ExpectingWrite::Not => vec![keyword_suggestion("NOT", &context.word)],
        ExpectingWrite::Exists => vec![keyword_suggestion("EXISTS", &context.word)],
        // the literals this field will accept
        ExpectingWrite::Value { field } => field_values::<S>(context, field),
    }
}

/// Whether a statement may end where the cursor is, as its grammar has it
///
/// A `SELECT` is never said to, since one that lacks its partition key goes on with an `AND`. Whether one runs is [`runs`]'s to say.
///
/// # Arguments
///
/// * `context` - Where the cursor sits in the statement
#[cfg(feature = "shql-complete")]
fn may_end<S: QuerySupport>(context: &CompletionContext) -> bool {
    match &context.expecting {
        Expecting::Write(ExpectingWrite::InsertEnd | ExpectingWrite::ConditionEnd) => true,
        // a write's key is whole once each of its fields has a value
        Expecting::Write(ExpectingWrite::KeyEnd) => {
            let columns = context.table.as_ref().and_then(|table| S::table_columns(table)).unwrap_or_default();
            columns_left(&columns, &context.named, &is_keyed).is_empty()
        }
        Expecting::Scan(expecting) => scan::may_end::<S>(expecting, context),
        Expecting::Show(expecting) => show::may_end(*expecting),
        _ => false,
    }
}

/// Whether a statement runs as it stands: it parses, and binds to this schema
///
/// # Arguments
///
/// * `query` - The statement
#[cfg(feature = "shql-complete")]
fn runs<S: QuerySupport>(query: &str) -> bool {
    // each kind by the parser of its own
    if super::is_ordered_scan(query) {
        S::parse_ordered(query).is_ok()
    } else if super::is_scan(query) {
        S::parse_scan(query).is_ok()
    } else if super::is_list(query) {
        super::ParsedList::new(query).is_ok_and(|list| S::bucket_names().contains(&list.bucket_name.as_str()))
    } else if super::is_show(query) {
        crate::shared::queries::ShqlShow::parse::<S>(query).is_ok()
    } else if super::is_write(query) {
        S::parse_write(query).is_ok()
    } else if super::is_total(query) {
        S::parse_total(query).is_ok()
    } else {
        S::parse(query).is_ok()
    }
}

/// Every projection of the schema, each with the table it is of
#[cfg(feature = "shql-complete")]
fn projections<S: QuerySupport>() -> impl Iterator<Item = Suggestion> {
    let named = S::projection_names().iter();
    named.map(|(projection, table)| Suggestion::new(*projection, SuggestionKind::Projection, format!("projection of {table}")))
}

/// Build every candidate that could follow the cursor, before any filtering
///
/// # Arguments
///
/// * `context` - Where the cursor sits in the query
/// * `before` - The query up to the word under the cursor
#[cfg(feature = "shql-complete")]
fn candidates<S: QuerySupport>(context: &CompletionContext, before: &str) -> Vec<Suggestion> {
    match &context.expecting {
        // the keywords and punctuation that hold a query together, a write's first words, and the AT that may name its
        // level first, unless one has (Resolved #533)
        Expecting::Select => ["SELECT", "SCAN", "LIST", "SHOW", "INSERT", "UPDATE", "DELETE"]
            .iter()
            .map(|keyword| keyword_suggestion(keyword, &context.word))
            .chain(context.level.is_none().then(|| keyword_suggestion("AT", &context.word)))
            .collect(),
        // the latency levels an AT may name (F173)
        Expecting::Level => LatencyLevel::ALL
            .iter()
            .map(|level| keyword_suggestion(&level.name().to_ascii_uppercase(), &context.word))
            .collect(),
        // the parts only a write has
        Expecting::Write(expecting) => write_candidates::<S>(expecting, context),
        // and those only a scan or a listing has
        Expecting::Scan(expecting) => scan::scan_candidates::<S>(expecting, context, before),
        // and those only a SHOW has
        Expecting::Show(expecting) => show::show_candidates::<S>(*expecting, context),
        // a query asks for whole rows with a star, or for a subset of them by naming one of
        // this databases projections. the table is not known yet at this point in the query,
        // so every projection is offered and binding is what rejects one of another table
        Expecting::Star => {
            std::iter::once(Suggestion::new("*", SuggestionKind::Keyword, "all columns"))
                .chain(projections::<S>())
                // or for totals of them, and no row at all (F195)
                .chain(scan::functions(&context.word, true))
                .collect()
        }
        Expecting::From => vec![keyword_suggestion("FROM", &context.word)],
        Expecting::Where => vec![keyword_suggestion("WHERE", &context.word)],
        // the operators this field can be constrained by, which depends on the role it plays
        Expecting::Operator { field } => {
            // a scan may ask whether an optional field has a value, and compares its filter fields alone (F196)
            let scans = super::is_scan(before);
            let column = context
                .table
                .as_ref()
                .and_then(|table| S::table_columns(table))
                .and_then(|columns| columns.into_iter().find(|column| column.name == field.as_str()));
            let mut operators = Vec::new();
            // every other field can be matched against one value or against a list of them
            if !scans || column.as_ref().is_none_or(|column| column.has_role(ColumnRole::Filter)) {
                operators.push(Suggestion::new("=", SuggestionKind::Keyword, "equals"));
                operators.push(keyword_suggestion("IN", &context.word));
            }
            if scans && column.is_some_and(|column| column.optional) {
                operators.push(keyword_suggestion("IS", &context.word));
            }
            // only a sort key of one field can be bounded, so offering a range on anything else
            // teaches the wrong thing and lands the user on a binding error: a filter is a
            // membership test, and a field of a composite sort key takes points alone (item 42)
            let sort_key = context
                .table
                .as_ref()
                .and_then(|table| S::table_fields(table))
                .is_some_and(|fields| {
                    // the fields this table's rows are sorted by
                    let sort_fields: Vec<&str> = fields
                        .iter()
                        .filter(|found| found.role == Some(FieldRole::Sort))
                        .map(|found| found.name)
                        .collect();
                    sort_fields == [field.as_str()]
                });
            if sort_key {
                operators.extend([
                    Suggestion::new("<", SuggestionKind::Keyword, "less than"),
                    Suggestion::new("<=", SuggestionKind::Keyword, "at most"),
                    Suggestion::new(">", SuggestionKind::Keyword, "greater than"),
                    Suggestion::new(">=", SuggestionKind::Keyword, "at least"),
                ]);
            }
            operators
        }
        Expecting::OpenList { .. } => vec![Suggestion::new(
            "(",
            SuggestionKind::Keyword,
            "start of value list",
        )],
        Expecting::ListContinuation { .. } => vec![
            Suggestion::new(",", SuggestionKind::Keyword, "another value"),
            Suggestion::new(")", SuggestionKind::Keyword, "end of value list"),
        ],
        Expecting::Continuation => {
            let mut next = vec![keyword_suggestion("AND", &context.word), keyword_suggestion("OR", &context.word)];
            // a total is of every row it keeps, so it takes no limit
            if !super::is_total(before) {
                next.push(keyword_suggestion("LIMIT", &context.word));
            }
            next.push(Suggestion::new(";", SuggestionKind::Keyword, "end of query"));
            next
        }
        Expecting::End => vec![Suggestion::new(
            ";",
            SuggestionKind::Keyword,
            "end of query",
        )],
        // every table in this database a query can name, which leaves out a bucket's tables:
        // the parser refuses them, so they are never offered (F79)
        Expecting::Table => S::served()
            .tables
            .iter()
            .map(|name| Suggestion::new(*name, SuggestionKind::Table, "table"))
            .collect(),
        // the fields of the table this query is reading
        Expecting::Field => {
            // we can't name any fields until we know which table we are reading
            let Some(table) = &context.table else {
                return Vec::new();
            };
            let Some(fields) = S::table_fields(table) else {
                return Vec::new();
            };
            // only fields with a role can be used in a where clause
            let mut fields: Vec<(FieldRole, Suggestion)> = fields
                .into_iter()
                .filter_map(|field| {
                    // fields with no role are rejected by the parser, so never offer them
                    let role = field.role?;
                    // probe this field's validator so we can show its type
                    let type_name =
                        S::table_field_validator(table, field.name).and_then(probe_type_name);
                    let detail = field_detail(role, type_name);
                    Some((
                        role,
                        Suggestion::new(field.name, SuggestionKind::Field, detail),
                    ))
                })
                .collect();
            // a query has to constrain a partition key, so offer those first
            fields.sort_by_key(|(role, _)| match role {
                FieldRole::Partition => 0,
                FieldRole::Sort => 1,
                FieldRole::Filter => 2,
            });
            fields.into_iter().map(|(_, field)| field).collect()
        }
        // the literals the field being constrained will accept, on its own or in a list
        Expecting::Value { field } | Expecting::ValueList { field } => field_values::<S>(context, field),
        // there is nothing useful to offer for a limit count or a malformed query
        Expecting::LimitCount | Expecting::Nothing => Vec::new(),
    }
}

/// Suggest what could be typed at the cursor of a partially typed query
///
/// Candidates are fuzzy matched against the word under the cursor and returned best match
/// first, so `mvk` will find `MovieByKeyword`. Ties keep the order the candidates were built
/// in, which puts partition keys ahead of sort keys and filters.
///
/// # Arguments
///
/// * `query` - The query being typed
/// * `cursor` - The byte offset of the cursor in the query
#[cfg(feature = "shql-complete")]
pub fn suggest<S: QuerySupport>(query: &str, cursor: usize) -> Completions {
    // work out where in the grammar this cursor is
    let context = analyze(query, cursor);
    // build everything that could go here
    let items = candidates::<S>(&context, &query[..context.word_start]);
    // and whether any of it is needed
    let whole = (context.word.is_empty() && may_end::<S>(&context)) || runs::<S>(query);
    // narrow those down to what matches the word being typed
    let items = if context.word.is_empty() {
        items
    } else {
        // fuzzy match the way helix does, in smart case so a lowercase word ignores case
        let mut matcher = Matcher::new(Config::DEFAULT);
        let pattern = Pattern::parse(&context.word, CaseMatching::Smart, Normalization::Smart);
        pattern
            .match_list(items, &mut matcher)
            .into_iter()
            .map(|(item, _)| item)
            .collect()
    };
    Completions {
        items,
        word_start: context.word_start,
        word_end: context.word_end,
        whole,
    }
}
