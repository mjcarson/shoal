//! The one rewrite a refused statement asks for, where it asks for one
//!
//! A refusal carries its fix as data, a span and what goes in its place ([`ShqlFix`]), so a client can draw it and put it in the
//! statement. **A fix is offered only where there is one**: a name with two others equally near it has none, and a `SCAN` is offered in a
//! `SELECT`'s place only once the binder has taken it, so what a scan may name is said in one place.

use winnow::prelude::*;

use super::{is_ident_continue, is_total, select_from, ws, ColumnInfo, FieldRole, ParsedAggregate, ParsedProjection, Span};
use crate::client::{ShqlFix, ShqlParseError};
use crate::shared::traits::{QuerySupport, TableSchemaSupport};

/// How many letters have to be changed, put in, left out or swapped with the one beside them to make one name of another, in any case
///
/// # Arguments
///
/// * `from` - The one name
/// * `to` - The other
fn distance(from: &[char], to: &[char]) -> usize {
    // the distances of the prefixes two and one letters shorter, and of this one, to every prefix of the other name
    let mut before: Vec<usize> = Vec::new();
    let mut last: Vec<usize> = (0..=to.len()).collect();
    for (i, a) in from.iter().enumerate() {
        let mut row = vec![i + 1];
        for (j, b) in to.iter().enumerate() {
            // a letter changed, left out or put in
            let mut least = (last[j] + usize::from(a != b)).min(last[j + 1] + 1).min(row[j] + 1);
            // or two beside each other typed the wrong way round, which is one slip and not two
            if i > 0 && j > 0 && *a == to[j - 1] && from[i - 1] == *b {
                least = least.min(before[j - 1] + 1);
            }
            row.push(least);
        }
        before = std::mem::replace(&mut last, row);
    }
    last[to.len()]
}

/// The one of some names that a misspelt one was most likely meant as, if one is near and no other is as near
///
/// A name is near where at most a third of the misspelt one's letters are wrong, or one of a short name's. Case is no difference, so a
/// name wrong in its case alone is the nearest there is.
///
/// # Arguments
///
/// * `name` - The name as it was written
/// * `known` - The names it may have been meant as
pub fn nearest<'a>(name: &str, known: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    // compared by letters, since a name is any Rust identifier
    let letters = |name: &str| name.to_lowercase().chars().collect::<Vec<char>>();
    let written = letters(name);
    let most = (written.len() / 3).max(1);
    let mut best: Option<(usize, &'a str)> = None;
    let mut tied = false;
    for candidate in known {
        let other = letters(candidate);
        let far = distance(&written, &other);
        // one with every letter wrong is another name and no misspelling
        if far > most || (far > 0 && far >= written.len().max(other.len())) {
            continue;
        }
        match best {
            Some((least, _)) if far > least => {}
            Some((least, _)) if far == least => tied = true,
            _ => {
                best = Some((far, candidate));
                tied = false;
            }
        }
    }
    best.filter(|_| !tied).map(|(_, candidate)| candidate)
}

/// The fix of a misspelt name: the one it was most likely meant as in its place
///
/// # Arguments
///
/// * `name` - The name as it was written
/// * `span` - Where it was written
/// * `known` - The names that may be written there
pub fn rename<'a>(name: &str, span: Span, known: impl IntoIterator<Item = &'a str>) -> Option<ShqlFix> {
    // a name that is one of them is wrong for another reason, and itself in its place mends nothing
    nearest(name, known).filter(|with| *with != name).map(|with| ShqlFix::new(span.0, span.1, with))
}

/// The fix of a misspelt table: the nearest a client may query
///
/// # Arguments
///
/// * `name` - The table as it was written
/// * `span` - Where it was written
pub fn rename_table<S: QuerySupport>(name: &str, span: Span) -> Option<ShqlFix> {
    // no query reaches a table a bucket generated, so none is offered one
    let generated = |table: &str| S::generated_tables().iter().any(|(name, _)| *name == table);
    rename(name, span, S::table_names().iter().copied().filter(|table| !generated(table)))
}

/// Refuse a name that is no projection of the table a statement reads, naming those it has
///
/// # Arguments
///
/// * `named` - The projection as it was written
/// * `table` - The table
/// * `known` - The table's projections
/// * `query` - The statement
#[must_use]
pub fn refused_projection(named: &ParsedProjection, table: &str, known: &[&str], query: &str) -> ShqlParseError {
    let message = format!("'{}' is not a projection of {table}. Its projections are: {known:?}", named.name);
    let span = (named.start, named.end);
    // one that is nearly one of them is most likely meant as it
    ShqlParseError::new(message, span.0, span.1, query).with_fix(rename(&named.name, span, known.iter().copied()))
}

/// Refuse a `SCAN` whose table is none of the schema's, saying so of a projection that was given no `FROM`
/// ([F181](../../../../../docs/src/features/shql-scan-projection.md))
///
/// # Arguments
///
/// * `name` - The table as it was written
/// * `span` - Where it was written
/// * `query` - The statement
#[must_use]
pub fn refused_scan_table<S: QuerySupport>(name: &str, span: Span, query: &str) -> ShqlParseError {
    // a projection alone names no table, though only one table has it
    if let Some((projection, table)) = S::projection_names().iter().find(|(projection, _)| *projection == name) {
        let from = format!("{projection} FROM {table}");
        // the clauses after it are the table's to judge, so the fix is offered only where they pass
        let fix = ShqlFix::new(span.0, span.1, from.clone());
        let taken = fix.apply(query).is_some_and(|scan| S::parse_scan(&scan).is_ok());
        let message = format!("'{name}' is a projection of {table}, not a table: SCAN {from}");
        return ShqlParseError::new(message, span.0, span.1, query).with_fix(taken.then_some(fix));
    }
    ShqlParseError::new(format!("Unknown table '{name}'"), span.0, span.1, query).with_fix(rename_table::<S>(name, span))
}

/// The fix of a misspelt field of a `WHERE`: the nearest that clause may name
///
/// A field the table has is no misspelling, whatever its role, so it is offered none.
///
/// # Arguments
///
/// * `name` - The field as it was written
/// * `span` - Where it was written
/// * `usable` - The roles the clause may name a field by
pub fn rename_field<T: TableSchemaSupport>(name: &str, span: Span, usable: &[FieldRole]) -> Option<ShqlFix> {
    if T::columns().iter().any(|column| column.name == name) {
        return None;
    }
    let fields = T::fields();
    let usable = fields.iter().filter(|info| info.role.is_some_and(|role| usable.contains(&role)));
    rename(name, span, usable.map(|info| info.name))
}

/// Where an aggregate's field was written in its call, or all of the call where it is not there to be found
///
/// # Arguments
///
/// * `aggregate` - The aggregate
/// * `query` - The statement it is of
pub fn aggregated_field(aggregate: &ParsedAggregate, query: &str) -> Span {
    let whole = (aggregate.start, aggregate.end);
    let (Some(name), Some(call)) = (aggregate.field.as_deref(), query.get(whole.0..whole.1)) else {
        return whole;
    };
    // the call's own name is before its parenthesis, and a field may begin another's name, so a whole word after it
    let open = call.find('(').unwrap_or_default();
    let alone = |at: usize| {
        let ends = |side: Option<char>| !side.is_some_and(is_ident_continue);
        ends(call[..at].chars().next_back()) && ends(call[at + name.len()..].chars().next())
    };
    let found = call.match_indices(name).map(|(at, _)| at).find(|at| *at > open && alone(*at));
    found.map_or(whole, |at| (whole.0 + at, whole.0 + at + name.len()))
}

/// The fix of a misspelt field of an aggregate or a `GROUP BY`: the nearest that may be named there
///
/// # Arguments
///
/// * `name` - The field as it was written
/// * `span` - Where it was written
/// * `usable` - Whether a column may be named there
pub fn rename_column<T: TableSchemaSupport>(name: &str, span: Span, usable: impl Fn(&ColumnInfo) -> bool) -> Option<ShqlFix> {
    let columns = T::columns();
    // a field the table has is no misspelling, whatever may be done with it
    if columns.iter().any(|column| column.name == name) {
        return None;
    }
    rename(name, span, columns.iter().filter(|column| usable(column)).map(|column| column.name))
}

/// Offer the `SCAN` of its filters with the refusal of a `SELECT` that names no partition key
///
/// It is offered only where the binder takes it, so never for a `SELECT` that names a key, a range or a table no scan reaches, or that is
/// wrong in another way too. One of a projection is offered the `SCAN` of that projection
/// ([F181](../../../../../docs/src/features/shql-scan-projection.md)), and one of aggregates the `SCAN` of the same ones.
///
/// # Arguments
///
/// * `error` - The refusal
/// * `query` - The `SELECT` it is of
#[must_use]
pub fn offer_scan<S: QuerySupport>(error: ShqlParseError, query: &str) -> ShqlParseError {
    // a refusal that has a fix of its own keeps it
    if error.fix.is_some() {
        return error;
    }
    let mut parsable = query;
    let _ = ws.parse_next(&mut parsable);
    let start = query.len() - parsable.len();
    // a scan's aggregates are written as a SELECT's are, so its first word alone is another (F179)
    if is_total(query) {
        let fix = ShqlFix::new(start, start + "SELECT".len(), "SCAN".to_owned());
        let taken = fix.apply(query).is_some_and(|scan| S::parse_scan(&scan).is_ok());
        return error.with_fix(taken.then_some(fix));
    }
    let Ok((projection, table)) = select_from.parse_next(&mut parsable) else {
        return error;
    };
    // a scan names its projection as a SELECT does, and whole rows by naming none
    let source = projection.map_or_else(|| table.clone(), |projection| format!("{projection} FROM {table}"));
    // the clauses after the table are written alike in both, so they stay as they are
    let fix = ShqlFix::new(start, query.len() - parsable.len(), format!("SCAN {source}"));
    let taken = fix.apply(query).is_some_and(|scan| S::parse_scan(&scan).is_ok());
    error.with_fix(taken.then_some(fix))
}
