//! The list of the saved queries, drawn under the query box
//!
//! What is typed is matched against each one's name and text as the history's search matches a query. One that no longer parses
//! against the schema is listed as broken, with why, and is never handed out to be run.

use ratatui::{
    Frame,
    layout::Rect,
    style::Style,
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use shoal::shared::queries::parser;
use shoal::traits::QuerySupport;
use unicode_width::UnicodeWidthStr;
use uuid::Uuid;

use super::grid::{cut, pad};
use super::history_search::{NARROWEST, ROWS, fitted};
use super::{QueryError, Statement, TypedText};
use crate::history::ranked;
use crate::keymap::Action;
use crate::saved::{Read, SavedQuery};
use crate::theme::{Role, Theme};

/// The rows the list takes beside those of its queries: its borders, what is typed, and what is said of the one under the cursor
const AROUND: usize = 4;

/// The widest the names' column is drawn
const NAME_CAP: usize = 32;

/// The keys the list names, as the user has them bound
#[derive(Debug, Clone, Default)]
pub struct SavedKeys {
    /// Runs the query under the cursor
    pub run: Option<String>,
    /// Puts it in the query box
    pub edit: Option<String>,
    /// Deletes it
    pub delete: Option<String>,
}

/// A saved query, as it is listed
#[derive(Debug, Clone)]
struct Entry {
    /// The query
    saved: SavedQuery,
    /// Why it cannot be run, if it no longer parses
    broken: Option<String>,
    /// Its name and its text, as they are matched and drawn
    text: String,
}

/// The saved queries, open over whatever is under the query box
#[derive(Debug, Clone)]
pub struct SavedList {
    /// What the files were asked for under last, which tells their answer from one no longer waited for
    sent: Uuid,
    /// Whether they have yet to answer for the first time
    reading: bool,
    /// What is typed
    typed: TypedText,
    /// Every saved query
    all: Vec<Entry>,
    /// The places of those that match what is typed, best first
    found: Vec<usize>,
    /// The place in `found` of the one under the cursor
    cursor: usize,
    /// The place in `found` of the first that is drawn
    top: usize,
    /// Why a file could not be read or changed, for each that could not
    problems: Vec<String>,
    /// The query that is deleted if it is asked for again
    deleting: Option<SavedQuery>,
}

impl SavedList {
    /// Open a list whose files are still being read
    ///
    /// # Arguments
    ///
    /// * `sent` - What they were asked for under
    #[must_use]
    pub fn new(sent: Uuid) -> Self {
        SavedList {
            sent,
            reading: true,
            typed: TypedText::default(),
            all: Vec::new(),
            found: Vec::new(),
            cursor: 0,
            top: 0,
            problems: Vec::new(),
            deleting: None,
        }
    }

    /// Take what was read of the files, judging each query by the schema
    ///
    /// # Arguments
    ///
    /// * `sent` - What they were asked for under
    /// * `read` - What was read
    pub fn settle<S: QuerySupport>(&mut self, sent: Uuid, read: Read) {
        if self.sent != sent {
            return;
        }
        self.reading = false;
        // the names are lined up, which the queries then are too
        let widest = read.queries.iter().map(|saved| saved.name.width()).max().unwrap_or(0).min(NAME_CAP);
        let entry = |saved: SavedQuery| Entry {
            broken: Statement::<S>::parse(&saved.query).err().map(|error| QueryError::parse(&error).message),
            text: format!("{}  {}", pad(cut(&saved.name, false, widest), widest, false), saved.query),
            saved,
        };
        self.all = read.queries.into_iter().map(entry).collect();
        self.problems = read.problems;
        self.deleting = None;
        // the cursor stays about where it was, for a list that has lost one
        let cursor = self.cursor;
        self.search();
        self.cursor = cursor.min(self.found.len().saturating_sub(1));
    }

    /// The query under the cursor and why it cannot be run, if anything matches what is typed
    #[must_use]
    pub fn found(&self) -> Option<(&SavedQuery, Option<&str>)> {
        self.entry().map(|entry| (&entry.saved, entry.broken.as_deref()))
    }

    /// The entry under the cursor
    fn entry(&self) -> Option<&Entry> {
        self.found.get(self.cursor).map(|at| &self.all[*at])
    }

    /// Ask to delete the query under the cursor, handing it back once it was asked for twice
    ///
    /// # Arguments
    ///
    /// * `sent` - What the files are asked for under if it is deleted
    pub fn delete(&mut self, sent: Uuid) -> Option<SavedQuery> {
        let under = self.found()?.0.clone();
        if self.deleting.as_ref() == Some(&under) {
            self.sent = sent;
            return self.deleting.take();
        }
        self.deleting = Some(under);
        None
    }

    /// Move the cursor, held to the queries found
    ///
    /// # Arguments
    ///
    /// * `down` - The queries to move down by, or up if negative
    pub fn step(&mut self, down: isize) {
        self.deleting = None;
        self.cursor = self.cursor.saturating_add_signed(down).min(self.found.len().saturating_sub(1));
    }

    /// Type a character, and search again
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        self.typed.type_char(c);
        self.search();
    }

    /// Do what an action does to what is typed, returning whether it is an action of text
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
        let edited = self.typed.edit(action);
        // moving the cursor in it finds nothing else
        if edited == Some(true) {
            self.search();
        }
        edited.is_some()
    }

    /// Find the queries that match what is typed, the best of them under the cursor
    fn search(&mut self) {
        let found = ranked(self.typed.text(), self.all.iter().enumerate(), |(_, entry)| &entry.text);
        self.found = found.into_iter().map(|(at, _)| at).collect();
        self.cursor = 0;
        self.top = 0;
        self.deleting = None;
    }

    /// Draw the list under the query box, over whatever is there
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw on
    /// * `query` - Where the query box is
    /// * `keys` - The keys to name
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, query: Rect, keys: &SavedKeys, theme: &Theme) {
        // as tall as what it found, as far as the screen goes
        let under = Rect { y: query.bottom(), height: frame.area().bottom().saturating_sub(query.bottom()), ..query };
        let rows = self.found.len().clamp(1, ROWS).min(usize::from(under.height).saturating_sub(AROUND));
        let area = Rect { height: under.height.min(u16::try_from(rows + AROUND).unwrap_or(u16::MAX)), ..under };
        // the window follows the cursor
        self.top = self.top.clamp((self.cursor + 1).saturating_sub(rows.max(1)), self.cursor);
        // the title says which file gave none and why, over those the other gave
        let failed: String = self.problems.iter().map(|why| format!(", {why}")).collect();
        let title = match self.reading {
            true => " Saved queries ".to_owned(),
            false => format!(" Saved queries ({} found{failed}) ", self.found.len()),
        };
        let border = if self.problems.is_empty() { Role::Focus } else { Role::Error };
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(theme.fg(border))
            .title(cut(&title, false, usize::from(area.width).saturating_sub(2)));
        let inner = block.inner(area);
        let width = usize::from(inner.width);
        let mut lines = vec![Line::from(vec![
            Span::styled("search: ", theme.fg(Role::Muted)),
            Span::raw(self.typed.text().to_owned()),
        ])];
        let shown = self.found.iter().enumerate().skip(self.top).take(rows);
        lines.extend(shown.map(|(at, place)| self.row(&self.all[*place], at == self.cursor, width, theme)));
        // with none to show, the row there is says so
        if self.found.is_empty() {
            let none = match (self.reading, self.all.is_empty()) {
                (true, _) => "reading them...",
                (false, true) => "no query was saved yet",
                (false, false) => "no saved query matches this",
            };
            lines.push(Line::styled(none, theme.fg(Role::Muted)));
        }
        let (foot, role) = self.foot(keys);
        lines.push(Line::styled(cut(&foot, false, width), theme.fg(role)));
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
        // the cursor is where the next character goes, or at the edge once that is past it
        let before = "search: ".len() + self.typed.text()[..self.typed.cursor()].width();
        let column = u16::try_from(before).unwrap_or(u16::MAX).min(inner.width.saturating_sub(1));
        if inner.height > 0 {
            frame.set_cursor_position((inner.x + column, inner.y));
        }
    }

    /// Say what can be done with the query under the cursor, or why it cannot be run, and what it is said as
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys to name
    fn foot(&self, keys: &SavedKeys) -> (String, Role) {
        let Some(entry) = self.entry() else { return (String::new(), Role::Muted) };
        // an action with no key bound to it is not offered
        let offer = |key: &Option<String>, does: &str| key.as_ref().map(|key| format!("{key} {does}"));
        if self.deleting.as_ref() == Some(&entry.saved) {
            let again = offer(&keys.delete, "again deletes it").unwrap_or_default();
            let whose = entry.saved.whose.name();
            return (format!("delete `{}` ({whose})? {again}", entry.saved.name), Role::Warning);
        }
        if let Some(why) = &entry.broken {
            return (format!("broken, and will not run: {why}"), Role::Error);
        }
        // a write takes a second key to be sent
        let runs = if parser::is_write(&entry.saved.query) { "previews it" } else { "runs it" };
        let offers = [offer(&keys.run, runs), offer(&keys.edit, "puts it in the query box"), offer(&keys.delete, "deletes it")];
        (offers.into_iter().flatten().collect::<Vec<_>>().join(", "), Role::Muted)
    }

    /// Draw one query as a line: its name and its text with what matched in bold, whose it is and whether it is broken
    ///
    /// # Arguments
    ///
    /// * `entry` - The query
    /// * `chosen` - Whether the cursor is on it
    /// * `width` - The columns there are
    /// * `theme` - What it is drawn in
    fn row(&self, entry: &Entry, chosen: bool, width: usize, theme: &Theme) -> Line<'static> {
        let broken = if entry.broken.is_some() { "broken" } else { "" };
        let said = format!("  {broken:<6}  {:<7}", entry.saved.whose.name());
        // that it is broken is said even where there is no room to say whose it is
        let said = match (width >= NARROWEST + said.width(), entry.broken.is_some()) {
            (true, _) => said,
            (false, true) => cut(" broken", false, width),
            (false, false) => String::new(),
        };
        let base = if chosen { theme.on(Role::Text, Role::Chosen) } else { Style::default() };
        let mut spans = fitted(self.typed.text(), &entry.text, width - said.width(), base, theme);
        let colour = match (entry.broken.is_some(), chosen) {
            (true, _) => base.fg(theme.colour(Role::Error)),
            (false, true) => base,
            (false, false) => base.fg(theme.colour(Role::Muted)),
        };
        spans.push(Span::styled(said, colour));
        Line::from(spans)
    }
}
