//! Completion of a `SHOW`: where the cursor is in one, and what may be typed there
//! ([F193](../../../../../../docs/src/features/hot-partitions.md))

#[cfg(feature = "shql-complete")]
use super::{keyword_suggestion, Suggestion, SuggestionKind};
use super::{is_keyword, CompletionContext, Expecting, Token};
#[cfg(feature = "shql-complete")]
use crate::shared::traits::QuerySupport;

/// The kind of thing the grammar of a `SHOW` expects at the cursor
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectingShow {
    /// The `LARGEST` or the `BUSIEST`
    Rank,
    /// The `PARTITIONS` after it
    Partitions,
    /// The `OF` before the table
    Of,
    /// The table
    Table,
    /// The `OVER` of a count, the `LIMIT`, or the end of the statement
    TableEnd {
        /// Whether it counts queries, for a time an `OVER` may say
        busiest: bool,
    },
    /// The time after an `OVER`
    Window,
    /// The unit of that time, which is read as a word of its own
    WindowUnit,
    /// The `LIMIT` after an `OVER`, or the end of the statement
    WindowEnd,
}

/// How far the tokens of a `SHOW` have got
#[derive(Debug, Default)]
pub(super) struct ShowWalk {
    /// Whether the tokens are of one at all
    active: bool,
    /// Whether it counts queries
    busiest: bool,
}

impl ShowWalk {
    /// Step past a token of a `SHOW`, or answer `None` for one of another statement
    ///
    /// # Arguments
    ///
    /// * `current` - What the grammar expected before this token
    /// * `token` - The token
    /// * `context` - The context being built, whose table this keeps
    pub(super) fn step(&mut self, current: &Expecting, token: &Token, context: &mut CompletionContext) -> Option<Expecting> {
        use ExpectingShow as Show;
        let is = |keyword: &str| matches!(token, Token::Ident(word) if is_keyword(word, keyword));
        let next = match current {
            // the first keyword says whether this is one at all
            Expecting::Select if is("SHOW") => {
                self.active = true;
                Show::Rank
            }
            // nothing follows a limit's count
            Expecting::LimitCount if self.active => return Some(Expecting::Nothing),
            Expecting::Show(Show::Rank) if is("LARGEST") || is("BUSIEST") => {
                self.busiest = is("BUSIEST");
                Show::Partitions
            }
            Expecting::Show(Show::Partitions) if is("PARTITIONS") => Show::Of,
            Expecting::Show(Show::Of) if is("OF") => Show::Table,
            Expecting::Show(Show::Table) => match token {
                Token::Ident(name) => {
                    context.table = Some(name.clone());
                    Show::TableEnd { busiest: self.busiest }
                }
                _ => return Some(Expecting::Nothing),
            },
            Expecting::Show(Show::TableEnd { busiest: true }) if is("OVER") => Show::Window,
            // a time is a number and then its unit, with nothing between them
            Expecting::Show(Show::Window) if *token == Token::Number => Show::WindowUnit,
            Expecting::Show(Show::WindowUnit) if matches!(token, Token::Ident(_)) => Show::WindowEnd,
            Expecting::Show(Show::TableEnd { .. } | Show::WindowEnd) if is("LIMIT") => return Some(Expecting::LimitCount),
            // anything else means this is malformed or finished
            Expecting::Show(_) => return Some(Expecting::Nothing),
            _ => return None,
        };
        Some(Expecting::Show(next))
    }
}

/// Build every candidate that could follow the cursor in a part only a `SHOW` has
///
/// # Arguments
///
/// * `expecting` - What its grammar expects
/// * `context` - Where the cursor sits in the statement
#[cfg(feature = "shql-complete")]
pub(super) fn show_candidates<S: QuerySupport>(expecting: ExpectingShow, context: &CompletionContext) -> Vec<Suggestion> {
    use ExpectingShow as Show;
    let keyword = |keyword: &str| keyword_suggestion(keyword, &context.word);
    match expecting {
        Show::Rank => vec![keyword("LARGEST"), keyword("BUSIEST")],
        Show::Partitions => vec![keyword("PARTITIONS")],
        Show::Of => vec![keyword("OF")],
        // a bucket's tables are refused by name, so they are never offered
        Show::Table => S::served().tables.iter().map(|name| Suggestion::new(*name, SuggestionKind::Table, "table")).collect(),
        Show::TableEnd { busiest: true } => vec![keyword("OVER"), keyword("LIMIT")],
        Show::TableEnd { busiest: false } | Show::WindowEnd => vec![keyword("LIMIT")],
        // a time could be any, so a few that are whole are offered
        Show::Window => ["10s", "30s", "60s"].iter().map(|time| Suggestion::new(*time, SuggestionKind::Value, "time to count for")).collect(),
        Show::WindowUnit => Vec::new(),
    }
}

/// Whether a `SHOW` may end where the cursor is
///
/// # Arguments
///
/// * `expecting` - What its grammar expects
#[cfg(feature = "shql-complete")]
pub(super) const fn may_end(expecting: ExpectingShow) -> bool {
    matches!(expecting, ExpectingShow::TableEnd { .. } | ExpectingShow::WindowEnd)
}
