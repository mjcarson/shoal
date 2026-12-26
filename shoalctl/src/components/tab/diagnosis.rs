//! What is wrong with a query as it is typed, judged a pause after the last key
//!
//! The query is parsed and bound by [`Statement::parse`], which `Enter` runs by too, and sent nowhere. **Half a query almost never
//! parses, so what is said is only what typing on cannot put right**: a table, a field or a value that is wrong. What the text lacks so
//! far is the [schema hint](super::schema_hint)'s to say, and `Enter` says all of it.
//!
//! What is held back is held to by `shoalctl/tests/diagnosis.rs`, which types a good statement of every kind and finds no mistake in any
//! beginning of it.

use shoal::shared::queries::parser::{self, AggregateFunction, ColumnRole, KEYWORDS, Need, is_ident_continue};
use shoal::traits::QuerySupport;
use std::time::{Duration, Instant};

use super::error::{Offered, QueryError};
use super::statement::{Statement, explains, watches};

/// How long after the last key a query is judged
pub const PAUSE: Duration = Duration::from_millis(150);

/// The words of shoalctl's own statements, beside SHQL's
const OWN_KEYWORDS: [&str; 15] = [
    "EXPLAIN", "WATCH", "SOURCE", "IMPORT", "LEVEL", "PAGE", "COPIES", "DEADLINE", "NODE", "ONE", "QUORUM", "FOLLOWERS", "LEADERS", "ANY",
    "DEFAULT",
];

/// The words of SHQL and of shoalctl's own statements, which a word being typed may be the start of
fn keywords() -> impl Iterator<Item = &'static str> {
    KEYWORDS.into_iter().chain(OWN_KEYWORDS)
}

/// The mistake in a tab's query, and when it is to be looked for next
#[derive(Debug, Clone, Default)]
pub struct Diagnosis {
    /// The query as it was last seen
    query: String,
    /// Where the cursor was in it
    cursor: usize,
    /// When either last changed, until the query is judged as it is since
    changed: Option<Instant>,
    /// Whether a timer is out that says when the pause may be over
    timing: bool,
    /// The mistake in the query as it was last seen, if one was found
    found: Option<QueryError>,
    /// How many times a query was parsed for this
    parses: u64,
}

impl Diagnosis {
    /// Take the query as it is now, returning how long a timer is to run where one is to be started
    ///
    /// A mistake is of the text it was found in, so any change of it drops the mistake. A move of the cursor leaves it, and has the query
    /// judged again, since a word half typed is wrong once it is left.
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    /// * `cursor` - Where the cursor is in it
    /// * `now` - What time it is
    pub fn follow(&mut self, query: &str, cursor: usize, now: Instant) -> Option<Duration> {
        if self.query != query {
            query.clone_into(&mut self.query);
            self.found = None;
            self.changed = Some(now);
        }
        if self.cursor != cursor {
            self.cursor = cursor;
            self.changed = Some(now);
        }
        // an empty box has nothing in it to be wrong
        if query.trim().is_empty() {
            self.changed = None;
        }
        // one timer is out at most, however many keys come while it is
        let changed = self.changed.filter(|_| !self.timing)?;
        self.timing = true;
        Some(PAUSE.saturating_sub(now.saturating_duration_since(changed)))
    }

    /// Take that a timer has run out, judging the query if nothing has changed for the whole of the pause
    ///
    /// Where something has, the next [`Diagnosis::follow`] asks for a timer of what is left of it.
    ///
    /// # Arguments
    ///
    /// * `now` - What time it is
    pub fn timed_out<S: QuerySupport>(&mut self, now: Instant) {
        self.timing = false;
        if self.changed.is_some_and(|changed| now.saturating_duration_since(changed) >= PAUSE) {
            self.changed = None;
            self.parses += 1;
            self.found = mistake::<S>(&self.query, self.cursor);
        }
    }

    /// The mistake in a query, if one was found and the query is still as it was
    ///
    /// # Arguments
    ///
    /// * `query` - The query being drawn
    #[must_use]
    pub fn of(&self, query: &str) -> Option<&QueryError> {
        self.found.as_ref().filter(|_| self.query == query)
    }

    /// How many times a query was parsed for this
    #[must_use]
    pub fn parses(&self) -> u64 {
        self.parses
    }
}

/// The word a cursor is in or beside, and where it starts, empty where it is at none
///
/// # Arguments
///
/// * `query` - The query
/// * `cursor` - Where the cursor is
fn word_at(query: &str, cursor: usize) -> (usize, &str) {
    let (before, after) = query.split_at(cursor);
    let start = before.trim_end_matches(is_ident_continue).len();
    let end = cursor + (after.len() - after.trim_start_matches(is_ident_continue).len());
    (start, &query[start..end])
}

/// Whether a word is the start of a longer one of SHQL's or of shoalctl's own statements, in any case
///
/// # Arguments
///
/// * `word` - The word
fn begins_a_keyword(word: &str) -> bool {
    keywords().any(|known| known.len() > word.len() && known.get(..word.len()).is_some_and(|start| start.eq_ignore_ascii_case(word)))
}

/// Whether the word at the cursor may be the start of another: of a keyword or a name of the schema, or of what completion offers for it
///
/// # Arguments
///
/// * `query` - The query
/// * `of` - The statement, which is the end of the query
/// * `cursor` - Where the cursor is in the query
fn may_go_on<S: QuerySupport>(query: &str, of: &str, cursor: usize) -> bool {
    let (_, word) = word_at(query, cursor);
    if word.is_empty() {
        return false;
    }
    let columns = parser::schema_hint::<S>(of).and_then(|hint| S::table_columns(hint.table)).unwrap_or_default();
    // an aggregate's name is whole only with the parenthesis after it
    if AggregateFunction::from_name(word).is_some() {
        return true;
    }
    let mut names = S::table_names()
        .iter()
        .copied()
        .chain(S::bucket_ids().into_iter().map(|(name, _)| name))
        .chain(S::projection_names().iter().map(|(name, _)| *name))
        .chain(columns.iter().map(|column| column.name));
    // a name is told by its case, as the binder tells it
    if begins_a_keyword(word) || names.clone().any(|name| name.len() > word.len() && name.starts_with(word)) {
        return true;
    }
    // a name that is whole is offered too, and is the start of nothing
    if names.any(|name| name == word) {
        return false;
    }
    // completion finds a name by some of its letters, in the statements it knows
    let before = query.len() - of.len();
    cursor.checked_sub(before).is_some_and(|cursor| !parser::suggest::<S>(of, cursor).items.is_empty())
}

/// Whether the end of a query is only words that more is to follow, such as a `LIMIT` or an `IF NOT`
///
/// # Arguments
///
/// * `tail` - The end of the query, from what is blamed on
/// * `touching` - Whether the cursor is right after it, so that its last word may be the start of one
fn ends_in_keywords(tail: &str, touching: bool) -> bool {
    let is = |word: &str| keywords().any(|known| known.eq_ignore_ascii_case(word));
    let (before, last) = tail.rsplit_once(char::is_whitespace).unwrap_or(("", tail));
    before.split_whitespace().all(is) && (is(last) || (touching && begins_a_keyword(last)))
}

/// The table a statement names and where it starts, whether or not what follows it is whole
///
/// The parser refuses a `SELECT` that has yet to say `WHERE` before anybody is asked whether its table is one.
///
/// # Arguments
///
/// * `statement` - The statement
fn table_named(statement: &str) -> Option<(usize, &str)> {
    // each word and where it starts, up to the first string, which no table is named after
    let head = statement.split('\'').next().unwrap_or_default();
    let mut words = head
        .split(|c: char| !is_ident_continue(c))
        .filter(|word| !word.is_empty())
        .map(|word| (word.as_ptr() as usize - statement.as_ptr() as usize, word));
    let (_, first) = words.next()?;
    let is = |word: &str, known: &str| word.eq_ignore_ascii_case(known);
    // a scan names its table at once, unless it names aggregates or a projection first
    if is(first, "SCAN") {
        let (at, word) = words.next()?;
        let mut after = words.clone();
        if after.next().is_some_and(|(_, next)| is(next, "FROM")) {
            return after.next();
        }
        if !statement[at + word.len()..].trim_start().starts_with('(') {
            return Some((at, word));
        }
    }
    if is(first, "UPDATE") {
        return words.next();
    }
    // and every other after a word of its own
    let before = match first {
        _ if ["SELECT", "SCAN", "DELETE"].iter().any(|known| is(first, known)) => "FROM",
        _ if is(first, "INSERT") => "INTO",
        _ => return None,
    };
    words.find(|(_, word)| is(word, before))?;
    words.next()
}

/// What follows a projection that a `SCAN` names with no `FROM` after it, or nothing where it names none so
///
/// # Arguments
///
/// * `statement` - The statement
fn projection_scanned<S: QuerySupport>(statement: &str) -> Option<&str> {
    super::statement::after(statement, "SCAN")?;
    let (at, name) = table_named(statement)?;
    let is_projection = S::projection_names().iter().any(|(projection, _)| *projection == name);
    let rest = &statement[at + name.len()..];
    // where a FROM came before the name, it is a table's place it is in
    let first = statement[..at].split_whitespace().count() == 1;
    (first && is_projection && !S::table_names().contains(&name)).then_some(rest)
}

/// The mistake a statement's table is, if the schema has none of its name and the cursor has left it or it begins no other
///
/// # Arguments
///
/// * `query` - The query
/// * `of` - The statement, which is the end of the query
/// * `cursor` - Where the cursor is in the query
fn unknown_table<S: QuerySupport>(query: &str, of: &str, cursor: usize) -> Option<QueryError> {
    let (at, name) = table_named(of)?;
    let start = query.len() - of.len() + at;
    // a projection scanned with no FROM is no misspelt table, and the binder says what it lacks
    if projection_scanned::<S>(of).is_some() {
        return None;
    }
    if S::table_names().contains(&name) || (word_at(query, cursor).0 == start && may_go_on::<S>(query, of, cursor)) {
        return None;
    }
    let span = (start, start + name.len());
    let fix = parser::rename_table::<S>(name, span).map(|fix| Offered::new(query, fix));
    Some(QueryError { message: format!("Unknown table '{name}'"), span: Some(span), fix })
}

/// Whether what is blamed is a field of a key that is named in part, whose others may be yet to come
///
/// # Arguments
///
/// * `statement` - The statement
/// * `blamed` - The part of it that is blamed
fn part_of_a_key<S: QuerySupport>(statement: &str, blamed: &str) -> bool {
    let Some(hint) = parser::schema_hint::<S>(statement) else { return false };
    // a field of a key is one a row is found by
    let keyed = |role: &ColumnRole| matches!(role, ColumnRole::Partition | ColumnRole::Sort);
    let lacks = hint.needs.iter().any(|need| matches!(need, Need::Field(_)));
    lacks && hint.fields.iter().any(|field| field.named && field.column.name == blamed && field.column.roles.iter().any(keyed))
}

/// Whether what is blamed is the whole of a `SELECT`'s `WHERE` clause, which only a partition key it has yet to name is blamed on
///
/// # Arguments
///
/// * `statement` - The statement
/// * `blamed` - Where what is blamed is in it
fn lacks_its_key(statement: &str, blamed: (usize, usize)) -> bool {
    parser::ParsedSelect::new(statement).is_ok_and(|select| select.where_span == blamed)
}

/// Whether the end of a query is no number yet and what comes next may make it one, such as a `-`, a `5.`, a `1e` or a `-in`
///
/// # Arguments
///
/// * `tail` - The end of the query, from what is blamed on
fn number_goes_on(tail: &str) -> bool {
    // one that is whole already is wrong for what it is, such as a number given to a text
    let is_number = |text: &str| parser::parse_literal(text).is_ok_and(|value| value.is_number());
    // an infinity after its sign, as far as it is typed, which is no word on its own for a keyword to begin with
    let begins_infinity = tail.strip_prefix(['-', '+']).is_some_and(|word| {
        !word.is_empty() && "infinity".get(..word.len()).is_some_and(|start| start.eq_ignore_ascii_case(word))
    });
    !is_number(tail) && (begins_infinity || is_number(&format!("{tail}0")))
}

/// The mistake in a query that typing on cannot put right, if there is one
///
/// # Arguments
///
/// * `query` - The query, as far as it is typed
/// * `cursor` - Where the cursor is in it, in bytes
#[must_use]
pub fn mistake<S: QuerySupport>(query: &str, cursor: usize) -> Option<QueryError> {
    let error = Statement::<S>::parse(query).err()?;
    let cursor = if query.is_char_boundary(cursor) { cursor } else { query.len() };
    // an `EXPLAIN` and a `WATCH` are judged by the statement each is of
    let of = explains(query).or_else(|| watches(query).map(|(_, of)| of)).unwrap_or(query);
    // a projection whose FROM is yet to be typed, or is being, lacks only what comes next
    let begins_from = |rest: &str| "FROM".get(..rest.len()).is_some_and(|start| start.eq_ignore_ascii_case(rest));
    if cursor == query.len() && projection_scanned::<S>(of).is_some_and(|rest| begins_from(rest.trim())) {
        return None;
    }
    // a table there is none of comes before whatever else is wrong, and is wrong whatever the rest lacks
    if let Some(unknown) = unknown_table::<S>(query, of, cursor) {
        return Some(unknown);
    }
    let blamed = query.get(error.start..error.end.min(query.len()))?;
    // some errors begin at the whitespace before the word they are of
    let from = error.start + (blamed.len() - blamed.trim_start().len());
    // what is blamed on all of a statement points at nothing in it, and is Enter's to say
    if blamed.trim().len() >= of.trim().len() {
        return None;
    }
    // a key not named yet may be the next thing typed, wherever the cursor is, and is Enter's to say too
    let before = query.len() - of.len();
    if error.start >= before && lacks_its_key(of, (error.start - before, error.end - before)) {
        return None;
    }
    // everything typed from what is blamed on, and whether the cursor is after it, where the next character goes
    let tail = query[error.start..].trim();
    let typing = query[cursor..].trim().is_empty();
    let touching = typing && !query[..cursor].ends_with(char::is_whitespace);
    // a string, a number or a clause that is still open
    let open = tail.matches('\'').count() % 2 == 1 || (touching && number_goes_on(tail)) || ends_in_keywords(tail, touching);
    if typing && open {
        return None;
    }
    // what a statement of shoalctl's own is given is whole only once the cursor leaves it
    let own = ["SET", "SOURCE", "IMPORT"].iter().any(|word| super::statement::after(query, word).is_some());
    if error.end == cursor && own {
        return None;
    }
    // the word at the cursor may be the start of another, as a watch's interval may, right where its statement would begin
    let (start, word) = word_at(query, cursor);
    if (start..start + word.len()).contains(&from) && may_go_on::<S>(query, of, cursor) {
        return None;
    }
    if part_of_a_key::<S>(of, blamed) {
        return None;
    }
    // the part to underline is on one line, since a line's end has no cell to draw it in
    let line = blamed.trim().split(char::is_control).next().unwrap_or_default().trim_end();
    let mistake = QueryError { span: Some((from, from + line.len())), ..QueryError::parse(&error) };
    // and one that cannot be underlined is Enter's to say too, such as one at the end, where only what comes next is missing
    mistake.highlight_span(query)?;
    Some(mistake)
}
