//! `SHOW LARGEST PARTITIONS OF <table> [LIMIT n]` and `SHOW BUSIEST PARTITIONS OF <table> [OVER 10s] [LIMIT n]`
//! ([F177](../../../../../docs/src/features/hot-partitions.md))
//!
//! A statement of its own, as `LIST` is. It reads no row a client could ask for: every node says what it knows of a
//! table's partitions, and the client folds that into one answer.

use std::time::Duration;

use winnow::combinator::opt;
use winnow::prelude::*;

use super::{identifier, is_ident_continue, limit_clause, starts_with_keyword, ws, Span};
use crate::client::ShqlParseError;
use crate::shared::protocol::partitions::{
    PARTITIONS_DEFAULT_LIMIT, PARTITIONS_DEFAULT_WINDOW_MS, PARTITIONS_MAX_LIMIT, PARTITIONS_MAX_WINDOW_MS, PARTITIONS_MIN_WINDOW_MS,
};

/// How a `SHOW` is written, for a refusal of one that is not
const WRITTEN: &str = "SHOW LARGEST PARTITIONS OF <table> [LIMIT n], or SHOW BUSIEST PARTITIONS OF <table> [OVER 10s] [LIMIT n]";

/// What a `SHOW` ranks a table's partitions by
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShowBy {
    /// The bytes each holds
    Largest,
    /// The queries that name each, counted for a while from when they are asked for
    Busiest {
        /// How long they are counted for
        window: Duration,
    },
}

/// A SHQL `SHOW` statement, before its table is bound to a schema's
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedShow {
    /// What the partitions are ranked by
    pub by: ShowBy,
    /// The name of the table they are of
    pub table_name: String,
    /// Where the table's name starts in the statement and where it ends, for an error naming it
    pub table_span: Span,
    /// The most partitions to show
    pub limit: u32,
}

/// Whether a query is a `SHOW` rather than another statement, by its first word
///
/// # Arguments
///
/// * `query` - The query
#[must_use]
pub fn is_show(query: &str) -> bool {
    starts_with_keyword(query.trim_start(), "SHOW")
}

/// Read a time written as a whole number of milliseconds, seconds or minutes, or nothing where it is none
///
/// # Arguments
///
/// * `text` - The time, such as `500ms`, `5s` or `2m`
#[must_use]
pub fn read_time(text: &str) -> Option<Duration> {
    let (number, unit) = text.split_at(text.find(|c: char| !c.is_ascii_digit())?);
    let number: u64 = number.parse().ok()?;
    let each = match unit.to_ascii_lowercase().as_str() {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        _ => return None,
    };
    // the wire has 32 bits of a time's milliseconds, and none at all is no time
    let ms = number.checked_mul(each).filter(|ms| (1..=u64::from(u32::MAX)).contains(ms))?;
    Some(Duration::from_millis(ms))
}

/// Whether what is left of a statement begins with a keyword, whole
///
/// # Arguments
///
/// * `input` - What is left of the statement
/// * `keyword` - The keyword
fn begins(input: &str, keyword: &str) -> bool {
    input.get(..keyword.len()).is_some_and(|found| found.eq_ignore_ascii_case(keyword))
        && !input[keyword.len()..].starts_with(is_ident_continue)
}

/// Step over a keyword and the space after it, or refuse what is there instead
///
/// # Arguments
///
/// * `input` - What is left of the statement
/// * `keyword` - The keyword
/// * `query` - The whole statement, for the refusal
fn keyword(input: &mut &str, keyword: &str, query: &str) -> Result<(), ShqlParseError> {
    if !begins(input, keyword) {
        let at = query.len() - input.len();
        return Err(ShqlParseError::at_position(format!("Expected {keyword}: {WRITTEN}"), at, query));
    }
    *input = input[keyword.len()..].trim_start();
    Ok(())
}

impl ParsedShow {
    /// Parse a complete SHQL `SHOW` statement
    ///
    /// # Arguments
    ///
    /// * `query` - The statement to parse
    ///
    /// # Errors
    ///
    /// A statement that is not a `SHOW` of a table's partitions, one that counts queries for too short or too long
    /// a time, that gives a time to what counts none, that asks for none or too many partitions, or that has anything
    /// after it, each pointing at where it went wrong.
    pub fn new(query: &str) -> Result<Self, ShqlParseError> {
        let mut input = query.trim_start();
        // the words that say what is shown
        keyword(&mut input, "SHOW", query)?;
        let busiest = begins(input, "BUSIEST");
        if !busiest && !begins(input, "LARGEST") {
            let at = query.len() - input.len();
            return Err(ShqlParseError::at_position(format!("Expected LARGEST or BUSIEST: {WRITTEN}"), at, query));
        }
        keyword(&mut input, if busiest { "BUSIEST" } else { "LARGEST" }, query)?;
        keyword(&mut input, "PARTITIONS", query)?;
        keyword(&mut input, "OF", query)?;
        // the table they are of
        let start = query.len() - input.len();
        let table_name = identifier
            .parse_next(&mut input)
            .map_err(|_| ShqlParseError::at_position(format!("Expected a table: {WRITTEN}"), start, query))?;
        let table_span = (start, query.len() - input.len());
        let _ = ws.parse_next(&mut input);
        // how long to count for, which only a count has
        let mut window = Duration::from_millis(u64::from(PARTITIONS_DEFAULT_WINDOW_MS));
        if begins(input, "OVER") {
            let over = query.len() - input.len();
            if !busiest {
                let message = "The largest partitions are as they are now, so OVER is only for the BUSIEST";
                return Err(ShqlParseError::new(message, over, over + "OVER".len(), query));
            }
            keyword(&mut input, "OVER", query)?;
            window = Self::window(&mut input, query)?;
            let _ = ws.parse_next(&mut input);
        }
        // how many to show
        let mut limit = PARTITIONS_DEFAULT_LIMIT;
        if starts_with_keyword(input, "LIMIT") {
            let start = query.len() - input.len();
            let given = limit_clause(&mut input)
                .map_err(|e| ShqlParseError::at_position(format!("Error parsing LIMIT clause: {e}"), start, query))?;
            // an answer is held whole on every hop, so it has a most
            limit = u32::try_from(given).ok().filter(|limit| (1..=PARTITIONS_MAX_LIMIT).contains(limit)).ok_or_else(|| {
                let end = query.len() - input.len();
                ShqlParseError::new(format!("A SHOW's LIMIT is from 1 to {PARTITIONS_MAX_LIMIT}"), start, end, query)
            })?;
        }
        // an optional semicolon, and nothing after it
        let _ = ws.parse_next(&mut input);
        let _ = opt::<_, _, winnow::error::ContextError, _>(";").parse_next(&mut input);
        let _ = ws.parse_next(&mut input);
        if !input.is_empty() {
            let at = query.len() - input.len();
            return Err(ShqlParseError::at_position(format!("Unexpected trailing input: '{input}'"), at, query));
        }
        let by = if busiest { ShowBy::Busiest { window } } else { ShowBy::Largest };
        Ok(ParsedShow { by, table_name, table_span, limit })
    }

    /// Read the time an `OVER` counts for
    ///
    /// # Arguments
    ///
    /// * `input` - What is left of the statement, from the time on
    /// * `query` - The whole statement, for a refusal
    fn window(input: &mut &str, query: &str) -> Result<Duration, ShqlParseError> {
        let start = query.len() - input.len();
        let end = input.find(|c: char| !is_ident_continue(c)).unwrap_or(input.len());
        let (text, rest) = input.split_at(end);
        // a time that is none, or that no node would count for
        let window = read_time(text).filter(|window| {
            (u128::from(PARTITIONS_MIN_WINDOW_MS)..=u128::from(PARTITIONS_MAX_WINDOW_MS)).contains(&window.as_millis())
        });
        let Some(window) = window else {
            let (least, most) = (PARTITIONS_MIN_WINDOW_MS / 1000, PARTITIONS_MAX_WINDOW_MS / 1000);
            let message = format!("OVER takes a time from {least}s to {most}s, such as 10s");
            return Err(ShqlParseError::new(message, start, start + end, query));
        };
        *input = rest;
        Ok(window)
    }
}
