//! A statement of the query box, parsed and bound to the schema
//!
//! **What is run and what is only judged are parsed here alike**, so a saved query marked broken is one the query box would
//! refuse, and no other.

use shoal::client::ShqlParseError;
use shoal::shared::queries::parser::{self, ParsedWrite};
use shoal::shared::queries::{ShqlList, ShqlOrdered, ShqlScan};
use shoal::traits::QuerySupport;
use std::path::PathBuf;

use super::typed::path_typed;
use crate::imports::Import;
use crate::session::Set;

/// A statement that a schema can be asked
pub enum Statement<S: QuerySupport> {
    /// An `INSERT`, `UPDATE` or `DELETE`, and the query it was bound to
    /// ([F172](../../../../docs/src/features/shql-writes.md))
    Write(ParsedWrite, S::QueryKinds),
    /// A `LIST` of a bucket ([F160](../../../../docs/src/features/shql-list.md))
    List(ShqlList),
    /// An ordered `SCAN` of a declared order ([F169](../../../../docs/src/features/shql-ordered-scan.md))
    Ordered(ShqlOrdered),
    /// A `SCAN`, of rows or an aggregate ([F146](../../../../docs/src/features/shql-scan.md))
    Scan(ShqlScan),
    /// A `SELECT`
    Get(S::QueryKinds),
    /// A `SOURCE` of a file of statements, which is shoalctl's own and no node's
    Source(PathBuf),
    /// An `IMPORT` of a file's rows, which is shoalctl's own too
    Import(Import),
    /// A `SET` of how the session's statements are read, which is shoalctl's own too
    Set(Set),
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
    /// Parse a statement and bind it to the schema
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// When it is no statement, or names something the schema has none of, pointing at what was wrong.
    pub fn parse(query: &str) -> Result<Self, ShqlParseError> {
        // each kind is told by how it begins, an ordered scan before the scan it is one of
        if parser::is_write(query) {
            let write = ParsedWrite::new(query)?;
            let bound = S::bind_write(&write).map_err(|error| error.into_parse_error(query))?;
            return Ok(Statement::Write(write, bound));
        }
        if parser::is_list(query) {
            return ShqlList::parse::<S>(query).map(Statement::List);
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
        S::parse(query).map(Statement::Get)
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
