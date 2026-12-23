//! A statement of the query box, parsed and bound to the schema
//!
//! **What is run and what is only judged are parsed here alike**, so a saved query marked broken is one the query box would
//! refuse, and no other.

use shoal::client::ShqlParseError;
use shoal::shared::queries::parser::{self, ParsedWrite};
use shoal::shared::queries::{ShqlList, ShqlOrdered, ShqlScan};
use shoal::traits::QuerySupport;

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
        S::parse(query).map(Statement::Get)
    }
}
