//! What each part of a query is drawn in: its grammar in the theme's colours, and each field in its role's
//!
//! What a part is is [`parser::paint`]'s to say, from the client's own schema, so a clause that is completed is coloured too. It is read again
//! at each frame, since what is kept from one to the next may hold no colour.

use shoal::shared::queries::parser::{self, ColumnRole, Paint};
use shoal::traits::QuerySupport;
use std::ops::Range;

use super::statement::{after, explains, watches};
use crate::theme::Role;

/// The words that begin a statement of shoalctl's own whose rest is no SHQL
const OWN: [&str; 3] = ["SOURCE", "IMPORT", "SET"];

/// What a field is drawn in by the roles it is named by
///
/// # Arguments
///
/// * `roles` - The roles, the one that says the most first
pub(super) fn role_of(roles: &[ColumnRole]) -> Role {
    match roles.first() {
        Some(ColumnRole::Partition | ColumnRole::Place) => Role::PartitionKey,
        Some(ColumnRole::Sort | ColumnRole::Order { .. }) => Role::SortKey,
        Some(ColumnRole::Filter) => Role::Filter,
        _ => Role::Text,
    }
}

/// What a part of a statement is drawn in
///
/// # Arguments
///
/// * `paint` - What the part is
fn colour(paint: &Paint) -> Role {
    match paint {
        Paint::Keyword => Role::Keyword,
        Paint::Value => Role::Value,
        Paint::Punctuation => Role::Punctuation,
        Paint::Name => Role::Text,
        Paint::Field { roles } => role_of(roles),
        Paint::Unknown => Role::Unknown,
    }
}

/// The first word of a part of a query, as the bytes of the query it is
///
/// # Arguments
///
/// * `query` - The query
/// * `from` - Where the part begins
fn first_word(query: &str, from: usize) -> Range<usize> {
    let rest = &query[from..];
    let start = from + (rest.len() - rest.trim_start().len());
    let end = query[start..].find(|c: char| !parser::is_ident_continue(c)).map_or(query.len(), |end| start + end);
    start..end
}

/// Each part of a query that is not drawn as plain text is, and what it is drawn in, in the order they are written
///
/// # Arguments
///
/// * `query` - The query
/// * `cursor` - Where the cursor is in it, in bytes
pub(super) fn painted<S: QuerySupport>(query: &str, cursor: usize) -> Vec<(Range<usize>, Role)> {
    // a `SOURCE`, an `IMPORT` and a `SET` are shoalctl's own, and what follows the word is a path or a setting
    if OWN.iter().any(|word| after(query, word).is_some()) {
        return vec![(first_word(query, 0), Role::Keyword)];
    }
    // an `EXPLAIN` and a `WATCH` are too, and what each is of is a statement
    let mut parts = Vec::new();
    let of = if let Some(of) = explains(query) {
        parts.push((first_word(query, 0), Role::Keyword));
        of
    } else if let Some((every, of)) = watches(query) {
        parts.push((first_word(query, 0), Role::Keyword));
        // its interval is right before what it is of
        if let Some(every) = every {
            let end = query.len() - of.len();
            parts.push((end - every.len()..end, Role::Value));
        }
        of
    } else {
        query
    };
    // that statement is the query's end, so its places are that much further along
    let before = query.len() - of.len();
    // a cursor before it is at the end of none of its words
    let cursor = cursor.checked_sub(before).unwrap_or(usize::MAX);
    let of = parser::paint::<S>(of, cursor);
    parts.extend(of.iter().map(|part| (part.span.start + before..part.span.end + before, colour(&part.paint))));
    parts
}
