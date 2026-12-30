//! A statement of the query box, parsed and bound to the schema
//!
//! **What is run and what is only judged are parsed here alike**, so a saved query marked broken is one the query box would
//! refuse, and no other.

use shoal::client::{ShqlFix, ShqlParseError};
use shoal::shared::levels::LatencyLevel;
use shoal::shared::queries::parser::{self, ParsedWrite};
use shoal::shared::queries::{ShqlList, ShqlOrdered, ShqlScan, ShqlShow, ShqlTotal};
use shoal::traits::QuerySupport;
use std::path::PathBuf;
use std::time::Duration;

use super::grid::Grid;
use super::typed::path_typed;
use crate::imports::Import;
use crate::session::{Set, read_time};

/// A statement that a schema can be asked
pub enum Statement<S: QuerySupport> {
    /// An `INSERT`, `UPDATE` or `DELETE`, and the query it was bound to
    /// ([F188](../../../../docs/src/features/shql-writes.md))
    Write(ParsedWrite, S::QueryKinds),
    /// A `LIST` of a bucket ([F160](../../../../docs/src/features/shql-list.md))
    List(ShqlList),
    /// An ordered `SCAN` of a declared order ([F169](../../../../docs/src/features/shql-ordered-scan.md))
    Ordered(ShqlOrdered),
    /// A `SCAN`, of rows or an aggregate ([F146](../../../../docs/src/features/shql-scan.md))
    Scan(ShqlScan),
    /// A `SHOW` of a table's largest or busiest partitions ([F193](../../../../docs/src/features/hot-partitions.md))
    Show(ShqlShow),
    /// A `SELECT` of rows
    Get(S::QueryKinds),
    /// A `SELECT` of aggregates, answered with a total of the rows it would find
    /// ([F195](../../../../docs/src/features/partition-totals.md))
    Total(ShqlTotal<S::QueryKinds>),
    /// A `SOURCE` of a file of statements, which is shoalctl's own and no node's
    Source(PathBuf),
    /// An `IMPORT` of a file's rows, which is shoalctl's own too
    Import(Import),
    /// A `SET` of how the session's statements are read, which is shoalctl's own too
    Set(Set),
    /// An `EXPLAIN` of where a `SELECT` or a write would be sent, which is shoalctl's own too and sends nothing
    Explain {
        /// The statement it is of, as it is written
        statement: String,
        /// The query that statement is bound to
        query: S::QueryKinds,
    },
    /// A `WATCH` of a statement that reads, which is shoalctl's own too and runs it again on a timer
    Watch {
        /// How long from when one run begins to when the next does
        every: Duration,
        /// The statement it is of, held to [`WATCH_ROWS`] where it named no `LIMIT` and could read on past it
        statement: String,
    },
}

/// The word a statement that runs another on a timer begins with
const WATCH: &str = "WATCH";

/// How often a statement is run again where its `WATCH` does not say, as psql's `\watch` does
pub const WATCH_EVERY: Duration = Duration::from_secs(2);

/// The least time from one run of a watched statement to the next
const WATCH_FASTEST: Duration = Duration::from_millis(100);

/// The rows a watched `SCAN` or `LIST` that names no `LIMIT` is held to, as decided with the user (2026-12-24)
pub const WATCH_ROWS: u64 = 1_000;

/// What follows the word a statement begins with, or nothing where it begins with another
///
/// # Arguments
///
/// * `query` - The statement
/// * `word` - The word, in capitals
pub(super) fn after<'a>(query: &'a str, word: &str) -> Option<&'a str> {
    let statement = query.trim_start();
    let first = statement.get(..word.len()).filter(|first| first.eq_ignore_ascii_case(word))?;
    let rest = &statement[first.len()..];
    // a longer word is no keyword of ours
    (rest.is_empty() || rest.starts_with(|c: char| c.is_whitespace() || c == ';')).then_some(rest)
}

/// The interval a `WATCH` names, if it names one, and the part of the query it is of, or nothing where a statement is of another kind
///
/// # Arguments
///
/// * `query` - The statement
pub(super) fn watches(query: &str) -> Option<(Option<&str>, &str)> {
    let rest = after(query, WATCH)?;
    let typed = rest.trim_start();
    // no statement begins with a digit, so whatever does is meant as an interval
    if !typed.starts_with(|c: char| c.is_ascii_digit()) {
        return Some((None, rest));
    }
    let end = typed.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(typed.len());
    Some((Some(&typed[..end]), &typed[end..]))
}

/// A grid of the rows of a `SELECT` that found none, whose answer does not say what its columns are
///
/// # Arguments
///
/// * `query` - The statement
/// * `table` - The table it reads
pub(crate) fn found_none<S: QuerySupport>(query: &str, table: &str) -> Grid {
    // the schema does not say which fields a projection has, so nothing is said of one's
    let whole = parser::ParsedSelect::new(query).is_ok_and(|select| select.projection.is_none());
    let columns = S::table_columns(table).filter(|_| whole).unwrap_or_default();
    let names: Vec<&str> = columns.iter().map(|column| column.name).collect();
    Grid::of_rows::<S, _>(table, &names)
}

/// What a statement another is of was refused for, pointing into the whole of it
///
/// # Arguments
///
/// * `error` - What it was refused for
/// * `before` - How much of the whole statement comes before it, in bytes
/// * `query` - The whole statement
fn within(error: ShqlParseError, before: usize, query: &str) -> ShqlParseError {
    let fix = error.fix.map(|fix| fix.after(before));
    ShqlParseError::new(error.message, before + error.start, before + error.end, query).with_fix(fix)
}

/// The word a statement that says where another would be sent begins with
const EXPLAIN: &str = "EXPLAIN";

/// What an `EXPLAIN` is of, as the part of the query after its first word, or nothing where a statement is of another kind
///
/// # Arguments
///
/// * `query` - The statement
pub(super) fn explains(query: &str) -> Option<&str> {
    after(query, EXPLAIN)
}

/// The word a statement that runs a file begins with
const SOURCE: &str = "SOURCE";

/// The path a `SOURCE` names, or nothing where a statement is of another kind
///
/// The path is quoted as a string of SHQL is, or is all there is up to a `;` that ends it.
///
/// # Arguments
///
/// * `query` - The statement
///
/// # Errors
///
/// When it names no path, or one whose quote is not closed.
fn sourced(query: &str) -> Option<Result<PathBuf, ShqlParseError>> {
    let statement = query.trim();
    let word = statement.get(..SOURCE.len()).filter(|word| word.eq_ignore_ascii_case(SOURCE))?;
    let rest = &statement[word.len()..];
    // a longer word is no keyword of ours
    if !rest.is_empty() && !rest.starts_with([' ', '\t', '\n', '\r', ';', '\'']) {
        return None;
    }
    let typed = rest.trim().trim_end_matches(';').trim_end();
    let refused = |why: &str| {
        let start = query.len() - query.trim_start().len();
        Some(Err(ShqlParseError::new(why, start, start + statement.len(), query)))
    };
    let path = match typed.strip_prefix('\'') {
        Some(quoted) => match quoted.strip_suffix('\'') {
            // a quote in it is written twice
            Some(inner) if !inner.replace("''", "").contains('\'') => inner.replace("''", "'"),
            _ => return refused("The path's quotes do not match: a quote in it is written twice"),
        },
        None => typed.to_owned(),
    };
    if path.is_empty() {
        return refused("SOURCE takes the path of a file of statements, such as SOURCE ./movies.shql");
    }
    match path_typed(&path) {
        Ok(path) => Some(Ok(path)),
        Err(why) => refused(why),
    }
}

impl<S: QuerySupport> Statement<S> {
    /// The name of the table or the bucket this reads or writes, or none for one that is of neither
    #[must_use]
    pub fn of(&self) -> Option<String> {
        Some(match self {
            Statement::Write(write, _) => write.table().name.clone(),
            Statement::List(list) => list.bucket_name.to_owned(),
            Statement::Ordered(ordered) => ordered.table_name.to_owned(),
            Statement::Scan(scan) => scan.table_name.to_owned(),
            Statement::Show(show) => show.table_name.to_owned(),
            Statement::Total(total) => total.table_name.to_owned(),
            Statement::Get(query) | Statement::Explain { query, .. } => S::query_table_name(query).to_string(),
            Statement::Import(import) => import.table.clone(),
            // it is of whatever the statement it runs again is
            Statement::Watch { statement, .. } => return Self::parse(statement).ok()?.of(),
            Statement::Source(_) | Statement::Set(_) => return None,
        })
    }

    /// Parse a statement and bind it to the schema, a latency level it names before itself or not
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// When it is no statement, or names something the schema has none of, pointing at what was wrong.
    pub fn parse(query: &str) -> Result<Self, ShqlParseError> {
        // the level is the caller's to read, and this asks only whether the statement after it is one
        Self::leveled(query).map(|(_, statement)| statement)
    }

    /// Parse a statement and bind it to the schema, with the latency level it names before itself, if any
    /// ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md))
    ///
    /// # Arguments
    ///
    /// * `query` - The statement, which may open with `AT <level>`
    ///
    /// # Errors
    ///
    /// When its level is none, or the rest is no statement or names something the schema has none of, pointing at
    /// what was wrong in the whole query.
    pub fn leveled(query: &str) -> Result<(Option<LatencyLevel>, Self), ShqlParseError> {
        // the level a statement names before itself, `AT CRITICAL ..`
        let (level, rest) = parser::latency_prefix(query)?;
        // a refusal of the statement after the level, pointed at where it is in the whole query
        let statement = Self::bare(rest).map_err(|error| parser::within(error, query, rest))?;
        Ok((level, statement))
    }

    /// Parse a statement that names no latency level and bind it to the schema
    ///
    /// # Arguments
    ///
    /// * `query` - The statement, after any level it named
    ///
    /// # Errors
    ///
    /// When it is no statement, or names something the schema has none of, pointing at what was wrong.
    fn bare(query: &str) -> Result<Self, ShqlParseError> {
        if let Some(of) = explains(query) {
            return Self::explain(query, of);
        }
        if let Some((every, of)) = watches(query) {
            return Self::watch(query, every, of);
        }
        // each kind is told by how it begins, an ordered scan before the scan it is one of
        if parser::is_write(query) {
            let write = ParsedWrite::new(query)?;
            let bound = S::bind_write(&write).map_err(|error| error.into_parse_error(query))?;
            return Ok(Statement::Write(write, bound));
        }
        if parser::is_list(query) {
            return ShqlList::parse::<S>(query).map(Statement::List);
        }
        if parser::is_show(query) {
            return ShqlShow::parse::<S>(query).map(Statement::Show);
        }
        if parser::is_ordered_scan(query) {
            return S::parse_ordered(query).map(Statement::Ordered);
        }
        if parser::is_scan(query) {
            return S::parse_scan(query).map(Statement::Scan);
        }
        if let Some(path) = sourced(query) {
            return path.map(Statement::Source);
        }
        if let Some(import) = Import::parse::<S>(query) {
            return import.map(Statement::Import);
        }
        if let Some(set) = Set::parse(query) {
            return set.map(Statement::Set);
        }
        if parser::is_total(query) {
            return S::parse_total(query).map(Statement::Total);
        }
        S::parse(query).map(Statement::Get)
    }

    /// Parse the statement an `EXPLAIN` is of
    ///
    /// # Arguments
    ///
    /// * `query` - The whole statement
    /// * `of` - The part of it after `EXPLAIN`
    ///
    /// # Errors
    ///
    /// When it is of no `SELECT` or write, or of one that does not parse, pointing at what was wrong in the whole statement.
    fn explain(query: &str, of: &str) -> Result<Self, ShqlParseError> {
        // it is a part of the query's end, so how far along it begins is what is before it
        let before = query.len() - of.len();
        let named = of.trim().trim_end_matches(';').trim_end();
        let start = before + (of.len() - of.trim_start().len());
        let refused = |why: &str| Err(ShqlParseError::new(why, start, start + named.len(), query));
        if named.is_empty() {
            let start = before - EXPLAIN.len();
            let why = "EXPLAIN takes a SELECT or a write, such as EXPLAIN SELECT * FROM Movie WHERE id = 1";
            return Err(ShqlParseError::new(why, start, before, query));
        }
        // it takes no scan, so it is offered none in its statement's place
        let taken = |fix: &ShqlFix| !fix.apply(of).is_some_and(|fixed| parser::is_scan(&fixed));
        let parsed = Self::parse(of).map_err(|error| within(ShqlParseError { fix: error.fix.filter(taken), ..error }, before, query))?;
        match parsed {
            Statement::Get(bound) | Statement::Write(_, bound) => Ok(Statement::Explain { statement: named.to_owned(), query: bound }),
            // it is sent where the rows it is of are read
            Statement::Total(total) => Ok(Statement::Explain { statement: named.to_owned(), query: total.query }),
            Statement::Scan(_) | Statement::List(_) | Statement::Ordered(_) => {
                refused("EXPLAIN takes a SELECT or a write: a scan reads tablets of every member, which its rows' route pane lists")
            }
            Statement::Show(_) => refused("EXPLAIN takes a SELECT or a write: a SHOW is asked of every member"),
            _ => refused("EXPLAIN takes a SELECT or a write, and this is sent to no node"),
        }
    }

    /// Parse the statement a `WATCH` is of, giving one that would read on without end a `LIMIT`
    ///
    /// # Arguments
    ///
    /// * `query` - The whole statement
    /// * `every` - The interval it names, if it names one
    /// * `of` - The part of it after that
    ///
    /// # Errors
    ///
    /// When its interval is none, or it is of nothing that reads, or of a statement that does not parse, pointing at what was wrong in the
    /// whole statement.
    fn watch(query: &str, every: Option<&str>, of: &str) -> Result<Self, ShqlParseError> {
        // each part is a slice of the query, so where it is in it is how far along it begins
        let place = |part: &str| part.as_ptr() as usize - query.as_ptr() as usize;
        let refused = |why: String, part: &str| Err(ShqlParseError::new(why, place(part), place(part) + part.len(), query));
        let every = match every {
            None => WATCH_EVERY,
            Some(text) => match read_time(text) {
                Some(every) if every >= WATCH_FASTEST => every,
                Some(_) => return refused(format!("a query is watched every {WATCH_FASTEST:?} at the most often"), text),
                None => return refused(format!("`{text}` is no interval: write one such as 500ms, 5s or 2m"), text),
            },
        };
        let named = of.trim().trim_end_matches(';').trim_end();
        if named.is_empty() {
            let why = "WATCH takes a SELECT, a SCAN, a LIST or a SHOW, such as WATCH 5s SCAN COUNT(*) FROM Movie";
            return refused(why.to_owned(), query.trim());
        }
        let of = of.trim_start();
        let before = place(of);
        let parsed = Self::parse(of).map_err(|error| within(error, before, query))?;
        let endless = match parsed {
            // a select is answered whole, and an aggregate reads to its end for one total
            Statement::Get(_) | Statement::Total(_) => false,
            // it is never of more than its limit, named or not
            Statement::Show(_) => false,
            Statement::Scan(scan) => scan.limit.is_none() && scan.aggregate.is_none(),
            Statement::List(list) => list.limit.is_none(),
            Statement::Ordered(ordered) => ordered.limit.is_none(),
            _ => return refused("WATCH takes a SELECT, a SCAN, a LIST or a SHOW: nothing else reads rows, and nothing else is run again".to_owned(), named),
        };
        // the limit goes in the statement itself, so whatever runs it later reads what was watched
        let statement = if endless { format!("{named} LIMIT {WATCH_ROWS}") } else { named.to_owned() };
        Ok(Statement::Watch { every, statement })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A path is quoted or bare, and a word that only begins alike is no `SOURCE`
    #[test]
    fn a_source_names_a_path() {
        for (query, path) in [
            ("SOURCE ./a.shql", "./a.shql"),
            ("  source\t/x/two words.shql ; ", "/x/two words.shql"),
            ("SOURCE '/x/it''s;.shql';", "/x/it's;.shql"),
            ("SOURCE'a'", "a"),
        ] {
            let named = sourced(query).expect("it is a SOURCE").expect("it names a path");
            assert_eq!(named, PathBuf::from(path), "{query}");
        }
        for query in ["SOURCE", "SOURCE ;", "SOURCE ''", "SOURCE 'a", "SOURCE 'a'b'"] {
            assert!(sourced(query).expect("it is a SOURCE").is_err(), "{query}");
        }
        for query in ["SOURCES a", "SELECT * FROM Movie WHERE id = 1", "", "é"] {
            assert!(sourced(query).is_none(), "{query}");
        }
    }
}
