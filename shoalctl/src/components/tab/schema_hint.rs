//! The line under a query that names its table, what it still needs and the fields it may name
//!
//! It is drawn in the query box's bottom rule, so it takes no row and nothing moves as it comes and goes. An open completion menu covers
//! the part under it, so what is needed is said first. What it says is [`parser::schema_hint`]'s, from the client's own schema.

use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use shoal::shared::queries::parser::{self, HintField, SchemaHint};
use shoal::traits::QuerySupport;
use unicode_width::UnicodeWidthStr;

use super::grid::cut;
use super::highlight::role_of;
use super::statement::{explains, watches};
use crate::theme::{Role, Theme};

/// The most of what a statement needs that is named, past which the rest is counted
const MAX_NEEDS: usize = 3;

/// What is between two parts of the line
const BETWEEN: &str = " · ";

/// What a query may say, stepping past the word of a statement that is of another
///
/// # Arguments
///
/// * `query` - The query being typed
fn hint_of<S: QuerySupport>(query: &str) -> Option<SchemaHint> {
    // an `EXPLAIN` and a `WATCH` are shoalctl's own, and what each is of is what has a table
    let of = explains(query).or_else(|| watches(query).map(|(_, of)| of)).unwrap_or(query);
    parser::schema_hint::<S>(of)
}

/// What the fields of the same roles are called, before the first of them
///
/// # Arguments
///
/// * `field` - One of the fields
fn label(field: &HintField) -> String {
    // what only an `IF` may name is called by it, and an `INSERT`'s field of no role by nothing
    if field.condition {
        return "if".to_owned();
    }
    // and what only a null test may, by how one begins
    if field.tested {
        return "is".to_owned();
    }
    field.roles.iter().map(ToString::to_string).collect::<Vec<_>>().join(" ")
}

/// The colour a field is named in
///
/// # Arguments
///
/// * `field` - The field
fn colour(field: &HintField) -> Role {
    // one that is named already has nothing left to say, and any other is drawn as it would be in the query
    if field.named { Role::Muted } else { role_of(&field.roles) }
}

/// What a statement still needs, the rest counted past the first few
///
/// # Arguments
///
/// * `hint` - What the statement may say
fn needed(hint: &SchemaHint) -> String {
    let first: Vec<String> = hint.needs.iter().take(MAX_NEEDS).map(ToString::to_string).collect();
    let more = match hint.needs.len().saturating_sub(MAX_NEEDS) {
        0 => String::new(),
        more => format!(" +{more}"),
    };
    format!("needs {}{more}", first.join(", "))
}

/// The line a query's hint is drawn as, or nothing where there is none or no room for one
///
/// What does not fit is left out from its end by whole fields, and counted.
///
/// # Arguments
///
/// * `query` - The query being typed
/// * `width` - The columns there are for it
/// * `theme` - What it is drawn in
pub(super) fn line<S: QuerySupport>(query: &str, width: usize, theme: &Theme) -> Option<Line<'static>> {
    let hint = hint_of::<S>(query)?;
    let muted = theme.fg(Role::Muted);
    // a space at either end keeps it off the rule it is drawn in
    let width = width.checked_sub(2).filter(|width| *width > 0)?;
    // the table, what is needed and its projections come first, and are cut only where nothing else is left to leave out
    let mut parts: Vec<(String, Style)> = vec![(hint.table.to_owned(), theme.fg(Role::Header).add_modifier(Modifier::BOLD))];
    if !hint.needs.is_empty() {
        parts.push((BETWEEN.to_owned(), muted));
        parts.push((needed(&hint), theme.fg(Role::Warning)));
    }
    // what its rows may be cut to is said before its fields, which a narrow box leaves out first (F197)
    if !hint.projections.is_empty() {
        parts.push((format!("{BETWEEN}as "), muted));
        parts.push((hint.projections.join(", "), theme.fg(Role::Header)));
    }
    let mut used: usize = parts.iter().map(|(text, _)| text.width()).sum();
    // then as many fields as fit, with room kept to count those that do not
    let mut last = None;
    for (at, field) in hint.fields.iter().enumerate() {
        let label = label(field);
        // fields of the same roles are named after them once
        let before = match last.as_ref() == Some(&label) {
            true => ", ".to_owned(),
            false if label.is_empty() => BETWEEN.to_owned(),
            false => format!("{BETWEEN}{label} "),
        };
        let optional = if field.column.optional { "?" } else { "" };
        let kind = format!(" {}{optional}", field.column.type_name);
        let wide = before.width() + field.column.name.width() + kind.width();
        let after = hint.fields.len() - at - 1;
        let kept = if after == 0 { 0 } else { format!(" +{after}").width() };
        if used + wide + kept > width {
            parts.push((format!(" +{}", after + 1), muted));
            break;
        }
        parts.push((before, muted));
        parts.push((field.column.name.to_owned(), theme.fg(colour(field))));
        parts.push((kind, muted));
        used += wide;
        last = Some(label);
    }
    // cut whatever is still too wide, which only the first parts can be
    let mut left = width;
    let mut spans = vec![Span::raw(" ")];
    for (text, style) in parts {
        if left == 0 {
            break;
        }
        let text = cut(&text, false, left);
        left -= text.width().min(left);
        // what was cut ends the line
        let ended = text.ends_with('…');
        spans.push(Span::styled(text, style));
        if ended {
            break;
        }
    }
    spans.push(Span::raw(" "));
    Some(Line::from(spans))
}
