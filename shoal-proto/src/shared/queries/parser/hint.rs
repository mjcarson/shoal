//! What a partially typed statement may say, and what it still has to
//!
//! [`suggest`](super::suggest) answers what could be typed at the cursor. This answers for the statement whole: the table it names, the
//! fields of it that it may name, and what it would be refused for leaving out. It asks a client's own schema and no server.
//!
//! A statement being typed almost never parses, so this reads the same coarse tokens completion does rather than what
//! [`ParsedSelect`](super::ParsedSelect) and the others make of it. **What it says is needed has to be what the binder refuses a statement
//! for leaving out**, which `shoalctl/tests/schema_hint.rs` holds the two to over every kind of statement.

use std::collections::BTreeSet;

use super::complete::{is_keyword, tokenize, Token};
use super::write::may_condition;
use super::{ColumnInfo, ColumnRole};
use crate::shared::traits::QuerySupport;

/// Something a statement is refused for leaving out
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Need {
    /// A value for a field, by its name
    Field(&'static str),
    /// A field for an `UPDATE` to set
    Set,
}

impl std::fmt::Display for Need {
    /// Write what is needed as a user reads it
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Need::Field(name) => name,
            Need::Set => "a field to SET",
        })
    }
}

/// A field a statement may name
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HintField {
    /// The field, its type and every role it was declared with
    pub column: ColumnInfo,
    /// The roles this kind of statement may name it by, empty for one it names by none
    pub roles: Vec<ColumnRole>,
    /// Whether only the `IF` of an `UPDATE` or a `DELETE` may name it
    pub condition: bool,
    /// Whether only an `IS NULL` or an `IS NOT NULL` of a `SCAN` may name it
    /// ([F196](../../../../../docs/src/features/null-tests.md))
    pub tested: bool,
    /// Whether the statement names it already
    pub named: bool,
}

/// What a partially typed statement may say of its table, and what it still has to
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaHint {
    /// The table the statement names
    pub table: &'static str,
    /// What it would be refused for leaving out, in the order it would be typed
    pub needs: Vec<Need>,
    /// The projections of the table that a `SCAN` of rows may still name before it, none once it names one or has a clause
    /// ([F197](../../../../../docs/src/features/shql-scan-projection.md))
    pub projections: Vec<&'static str>,
    /// Every field it may name, each once, those of the same roles together
    pub fields: Vec<HintField>,
}

/// The kind of statement a hint is of
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// A `SELECT` of rows
    Select,
    /// A `SELECT` of aggregates
    Total,
    /// A `SCAN` of rows
    Scan,
    /// A `SCAN` of aggregates
    Aggregate,
    /// A `SCAN .. UNDER`, which reads a declared order
    Ordered,
    /// An `INSERT`
    Insert,
    /// An `UPDATE`
    Update,
    /// A `DELETE`
    Delete,
}

impl Kind {
    /// Whether a statement of this kind may name a field by a role
    ///
    /// # Arguments
    ///
    /// * `role` - The role
    fn names_by(self, role: ColumnRole) -> bool {
        match self {
            Kind::Select => matches!(role, ColumnRole::Partition | ColumnRole::Sort | ColumnRole::Filter),
            Kind::Total => Kind::Select.names_by(role) || role == ColumnRole::Aggregate,
            Kind::Scan => role == ColumnRole::Filter,
            Kind::Aggregate => matches!(role, ColumnRole::Filter | ColumnRole::Aggregate),
            Kind::Ordered => matches!(role, ColumnRole::Place | ColumnRole::Order { .. }),
            // a row is given whole, so a field is named whatever it was declared to do
            Kind::Insert => true,
            Kind::Update => matches!(role, ColumnRole::Partition | ColumnRole::Sort | ColumnRole::Update),
            Kind::Delete => matches!(role, ColumnRole::Partition | ColumnRole::Sort),
        }
    }

    /// Whether a statement of this kind may name a field at all
    ///
    /// # Arguments
    ///
    /// * `column` - The field
    /// * `roles` - The roles it may name it by
    fn names(self, column: &ColumnInfo, roles: &[ColumnRole]) -> bool {
        match self {
            Kind::Insert => true,
            // an `IF` holds a row to any field but those that found it
            Kind::Update | Kind::Delete => !roles.is_empty() || may_condition(column),
            // a scan tests any field that may be without a value for one (F196)
            Kind::Scan | Kind::Aggregate => !roles.is_empty() || column.optional,
            _ => !roles.is_empty(),
        }
    }
}

/// The part of a statement a field was given a value in
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Clause {
    /// Before any clause
    Start,
    /// A `WHERE`
    Where,
    /// The `SET` of an `UPDATE`
    Set,
    /// The `IF` of a write
    Condition,
    /// The `UNDER` of an ordered `SCAN`
    Under,
    /// Its `FROM`
    From,
    /// Its `TO`
    To,
    /// What follows the fields, such as a `LIMIT`, which names none by a value
    Rest,
}

impl Clause {
    /// The clause a keyword begins, if it begins one
    ///
    /// # Arguments
    ///
    /// * `word` - The keyword
    fn begun_by(word: &str) -> Option<Self> {
        // each clause by the word it begins with, whatever its case
        [
            ("WHERE", Clause::Where),
            ("SET", Clause::Set),
            ("IF", Clause::Condition),
            ("UNDER", Clause::Under),
            ("FROM", Clause::From),
            ("TO", Clause::To),
            ("ROWS", Clause::Rest),
            ("GROUP", Clause::Rest),
            ("LIMIT", Clause::Rest),
        ]
        .into_iter()
        .find(|(keyword, _)| is_keyword(word, keyword))
        .map(|(_, clause)| clause)
    }
}

/// A field a clause gives a value
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Given<'a> {
    /// The clause it is given in
    clause: Clause,
    /// The field, as written
    field: &'a str,
    /// Whether it is given a bound or a null test rather than a value or a list of them
    bounded: bool,
}

/// What the tokens of a statement come to
#[derive(Debug)]
struct Read<'a> {
    /// The kind of statement they are of
    kind: Kind,
    /// The table it names, as written
    table: &'a str,
    /// The fields its clauses give a value
    given: Vec<Given<'a>>,
    /// The fields it names with no value beside them: an `INSERT`'s, an aggregate's and what those are grouped by
    listed: Vec<&'a str>,
    /// Whether it is no more than a `SCAN` and its table, whose rows may still be cut to a projection
    bare: bool,
}

/// The word a token is, if it is one
///
/// # Arguments
///
/// * `token` - The token, if there is one
fn word(token: Option<&Token>) -> Option<&str> {
    match token {
        Some(Token::Ident(word)) => Some(word),
        _ => None,
    }
}

/// Whether a token begins a literal
///
/// # Arguments
///
/// * `token` - The token, if there is one
fn begins_value(token: Option<&Token>) -> bool {
    match token {
        Some(Token::String | Token::Number | Token::OpenNested) => true,
        // the literals that are spelled as words
        Some(Token::Ident(word)) => ["true", "false", "null"].iter().any(|literal| is_keyword(word, literal)),
        _ => false,
    }
}

/// The names in a parenthesised list, or in several of them, up to a place in the tokens
///
/// # Arguments
///
/// * `tokens` - The tokens to look through
fn listed(tokens: &[Token]) -> Vec<&str> {
    let mut depth = 0usize;
    let mut names = Vec::new();
    for token in tokens {
        match token {
            Token::OpenParen => depth += 1,
            Token::CloseParen => depth = depth.saturating_sub(1),
            // a word outside the parens is a function's name, or a keyword
            Token::Ident(name) if depth > 0 => names.push(name.as_str()),
            _ => {}
        }
    }
    names
}

/// Read the kind of a statement, its table and the fields it names, or nothing where it names no table yet
///
/// # Arguments
///
/// * `tokens` - The tokens of the whole statement
fn read(tokens: &[Token]) -> Option<Read<'_>> {
    let first = word(tokens.first())?;
    // where the word after a keyword is, which is where three of the statements name their table
    let after = |keyword: &str| {
        let at = tokens.iter().position(|token| word(Some(token)).is_some_and(|word| is_keyword(word, keyword)))?;
        Some(at + 1)
    };
    // a paren after a statement's first name is an aggregate's, which a table's name never has, nor a projection's
    let called = word(tokens.get(1)).is_some() && tokens.get(2) == Some(&Token::OpenParen);
    let (mut kind, at) = if is_keyword(first, "SELECT") {
        (if called { Kind::Total } else { Kind::Select }, after("FROM")?)
    } else if is_keyword(first, "DELETE") {
        (Kind::Delete, after("FROM")?)
    } else if is_keyword(first, "INSERT") {
        (Kind::Insert, after("INTO")?)
    } else if is_keyword(first, "UPDATE") {
        (Kind::Update, 1)
    } else if is_keyword(first, "SCAN") {
        // a FROM right after its first name says that is a projection, and the table is what follows (F197)
        let projected = word(tokens.get(2)).is_some_and(|word| is_keyword(word, "FROM"));
        match called {
            true => (Kind::Aggregate, after("FROM")?),
            false if projected => (Kind::Scan, 3),
            false => (Kind::Scan, 1),
        }
    } else {
        return None;
    };
    let table = word(tokens.get(at))?;
    let rest = &tokens[at + 1..];
    // the fields that are named with no value beside them
    let mut names = match kind {
        Kind::Aggregate | Kind::Total => listed(&tokens[1..at]),
        // the first list is of fields, and what follows is their values
        Kind::Insert => {
            let end = rest.iter().position(|token| *token == Token::CloseParen).unwrap_or(rest.len());
            listed(&rest[..end])
        }
        _ => Vec::new(),
    };
    // walk what follows the table, keeping each field that is given a value and the clause it is in
    let mut clause = Clause::Start;
    let mut given = Vec::new();
    for (index, token) in rest.iter().enumerate() {
        let Token::Ident(name) = token else {
            continue;
        };
        // a word with an operator after it is a field, even one spelled as a keyword is
        let next = rest.get(index + 1);
        let (valued, bounded) = match next {
            Some(Token::Equals) => (begins_value(rest.get(index + 2)), false),
            Some(Token::RangeOperator) => (begins_value(rest.get(index + 2)), true),
            Some(Token::Ident(word)) if is_keyword(word, "IN") => {
                (rest.get(index + 2) == Some(&Token::OpenParen) && begins_value(rest.get(index + 3)), false)
            }
            // a null test names its field once it is whole, and no value of it
            Some(Token::Ident(is)) if is_keyword(is, "IS") => {
                let says = |at: usize, keyword: &str| word(rest.get(at)).is_some_and(|word| is_keyword(word, keyword));
                (says(index + 2, "NULL") || (says(index + 2, "NOT") && says(index + 3, "NULL")), true)
            }
            _ => {
                // what aggregates are grouped by is named alone, after the `BY`
                if is_keyword(name, "BY") && clause == Clause::Rest {
                    names.extend(word(next));
                }
                clause = Clause::begun_by(name).unwrap_or(clause);
                // an order is read by naming its placement
                if clause == Clause::Under && kind == Kind::Scan {
                    kind = Kind::Ordered;
                }
                continue;
            }
        };
        // a field with no value yet is still to be given one
        if valued {
            given.push(Given { clause, field: name, bounded });
        }
    }
    let bare = kind == Kind::Scan && at == 1 && clause == Clause::Start;
    Some(Read { kind, table, given, listed: names, bare })
}

/// What a statement would be refused for leaving out
///
/// # Arguments
///
/// * `read` - The statement
/// * `columns` - The columns of its table
fn needs(read: &Read<'_>, columns: &[ColumnInfo]) -> Vec<Need> {
    // the fields that pass a test and that a clause gives no value it can use
    let missing = |clause: Clause, wanted: &dyn Fn(&ColumnInfo) -> bool| -> Vec<Need> {
        columns
            .iter()
            .filter(|column| wanted(column))
            .filter(|column| {
                // a partition is found by its exact key, so a bound on it names none
                let exact = column.has_role(ColumnRole::Partition);
                !read
                    .given
                    .iter()
                    .any(|given| given.clause == clause && given.field == column.name && !(exact && given.bounded))
            })
            .map(|column| Need::Field(column.name))
            .collect()
    };
    // a key that may be left out is still named whole or not at all
    let whole = |clause: Clause, wanted: &dyn Fn(&ColumnInfo) -> bool| -> Vec<Need> {
        let left = missing(clause, wanted);
        let all = columns.iter().filter(|column| wanted(column)).count();
        if left.len() == all { Vec::new() } else { left }
    };
    let partition = |column: &ColumnInfo| column.has_role(ColumnRole::Partition);
    let sort = |column: &ColumnInfo| column.has_role(ColumnRole::Sort);
    let orders = |column: &ColumnInfo| column.roles.iter().any(|role| matches!(role, ColumnRole::Order { .. }));
    match read.kind {
        Kind::Select | Kind::Total => {
            let mut needs = missing(Clause::Where, &partition);
            needs.extend(whole(Clause::Where, &sort));
            needs
        }
        // a scan reads its table whole
        Kind::Scan | Kind::Aggregate => Vec::new(),
        Kind::Ordered => {
            let mut needs = missing(Clause::Under, &|column| column.has_role(ColumnRole::Place));
            // a field left out of both bounds is said once
            for need in whole(Clause::From, &orders).into_iter().chain(whole(Clause::To, &orders)) {
                if !needs.contains(&need) {
                    needs.push(need);
                }
            }
            needs
        }
        // a row is given every field that cannot be left empty
        Kind::Insert => columns
            .iter()
            .filter(|column| !column.optional && !read.listed.contains(&column.name))
            .map(|column| Need::Field(column.name))
            .collect(),
        Kind::Update | Kind::Delete => {
            let sets = read.given.iter().any(|given| given.clause == Clause::Set);
            let mut needs = Vec::new();
            if read.kind == Kind::Update && !sets {
                needs.push(Need::Set);
            }
            needs.extend(missing(Clause::Where, &|column| partition(column) || sort(column)));
            needs
        }
    }
}

/// Where a role's fields come among the others, the keys that find a row first
///
/// # Arguments
///
/// * `role` - The role
fn rank(role: ColumnRole) -> u8 {
    match role {
        ColumnRole::Partition => 0,
        ColumnRole::Sort => 1,
        ColumnRole::Place => 2,
        ColumnRole::Order { descending: false } => 3,
        ColumnRole::Order { descending: true } => 4,
        ColumnRole::Filter => 5,
        ColumnRole::Update => 6,
        ColumnRole::Aggregate => 7,
        ColumnRole::Cover => 8,
    }
}

/// Say what a partially typed statement may name of its table, and what it still has to
///
/// Nothing is said of a statement that names no table of the schema yet, of a `LIST`, whose bucket has no field to name, of a `SHOW`,
/// which takes none, or of a table a bucket generated, which no statement reaches.
///
/// # Arguments
///
/// * `query` - The statement being typed, whole, wherever the cursor is in it
#[must_use]
pub fn schema_hint<S: QuerySupport>(query: &str) -> Option<SchemaHint> {
    let tokens = tokenize(query);
    let read = read(&tokens)?;
    // the table, which has to be one a client can query
    let table = S::served().tables.into_iter().find(|table| *table == read.table)?;
    let columns = S::table_columns(table)?;
    let needs = needs(&read, &columns);
    // what its rows may be cut to, said while the table's name is still the last thing typed
    let of = S::projection_names().iter().filter(|(_, of)| read.bare && *of == table);
    let projections = of.map(|(projection, _)| *projection).collect();
    // every name in the statement that is a field's, wherever it is
    let named: BTreeSet<&str> = read.given.iter().map(|given| given.field).chain(read.listed.iter().copied()).collect();
    let mut fields: Vec<HintField> = columns
        .into_iter()
        .filter_map(|column| {
            let roles: Vec<ColumnRole> = column.roles.iter().copied().filter(|role| read.kind.names_by(*role)).collect();
            // a field the statement would be refused for naming is left out
            let condition = matches!(read.kind, Kind::Update | Kind::Delete) && roles.is_empty();
            let tested = matches!(read.kind, Kind::Scan | Kind::Aggregate) && roles.is_empty();
            let named = named.contains(column.name);
            read.kind.names(&column, &roles).then(|| HintField { named, column, roles, condition, tested })
        })
        .collect();
    // those of the same roles go together, one with none last, and an insert's that it cannot do without first
    fields.sort_by_cached_key(|field| {
        let spare = read.kind == Kind::Insert && field.column.optional;
        let ranks: Vec<u8> = field.roles.iter().copied().map(rank).collect();
        (spare, ranks.is_empty(), ranks)
    });
    Some(SchemaHint { table, needs, projections, fields })
}
