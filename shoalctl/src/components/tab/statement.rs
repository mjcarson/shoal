//! A statement of the query box, parsed and bound to the schema
//!
//! **What is run and what is only judged are parsed here alike**, so a saved query marked broken is one the query box would
//! refuse, and no other.

use shoal::client::ShqlParseError;
use shoal::shared::levels::LatencyLevel;
use shoal::shared::queries::parser::{self, ParsedWrite};
use shoal::shared::queries::{ShqlList, ShqlOrdered, ShqlScan};
use shoal::traits::QuerySupport;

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
    /// A `SELECT`
    Get(S::QueryKinds),
}

impl<S: QuerySupport> Statement<S> {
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
