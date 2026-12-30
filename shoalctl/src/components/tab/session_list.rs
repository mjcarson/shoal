//! The list of the sessions kept, drawn under the query box
//!
//! What is typed is matched against each one's name and what it is for, as the history's search matches a query. A session is resumed
//! from here, deleted once that was asked twice, or said what it is for.

use ratatui::{
    Frame,
    layout::Rect,
    style::Style,
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use unicode_width::UnicodeWidthStr;
use uuid::Uuid;

use super::TypedText;
use super::grid::cut;
use super::history_search::{NARROWEST, ROWS, ago, fitted};
use crate::history::{now, ranked};
use crate::keymap::Action;
use crate::resume::{Listed, Read};
use crate::theme::{Role, Theme};

/// The rows the list takes beside those of its sessions: its borders, what is typed, and what is said of the one under the cursor
const AROUND: usize = 5;

/// What a search is typed after
const SEARCH: &str = "search: ";

/// What a description is typed after
const DESCRIBE: &str = "what it is for: ";

/// The keys the list names, as the user has them bound
#[derive(Debug, Clone, Default)]
pub struct SessionKeys {
    /// Resumes the session under the cursor
    pub resume: Option<String>,
    /// Asks what it is for
    pub describe: Option<String>,
    /// Deletes it
    pub delete: Option<String>,
    /// Closes the list
    pub close: Option<String>,
    /// Keeps the description typed
    pub keep: Option<String>,
    /// Leaves the one there was
    pub leave: Option<String>,
}

/// A session, as it is listed
#[derive(Debug, Clone)]
struct Entry {
    /// The session, and whether it is open
    listed: Listed,
    /// Its name and what it is for, as they are matched and drawn
    text: String,
}

/// The sessions kept, open over whatever is under the query box
#[derive(Debug, Clone)]
pub struct SessionList {
    /// The session this UI is
    current: Uuid,
    /// What the files were asked for under last, which tells their answer from one no longer waited for
    sent: Uuid,
    /// Whether they have yet to answer for the first time
    reading: bool,
    /// What is typed
    typed: TypedText,
    /// Every session
    all: Vec<Entry>,
    /// The places of those that match what is typed, best first
    found: Vec<usize>,
    /// The place in `found` of the one under the cursor
    cursor: usize,
    /// The place in `found` of the first that is drawn
    top: usize,
    /// Why a file could not be read or changed, for each that could not
    problems: Vec<String>,
    /// The session that is deleted if it is asked for again
    deleting: Option<Uuid>,
    /// What the session under the cursor is for, while that is being typed
    describing: Option<TypedText>,
}

impl SessionList {
    /// Open a list whose files are still being read
    ///
    /// # Arguments
    ///
    /// * `current` - The session this UI is
    /// * `sent` - What they were asked for under
    #[must_use]
    pub fn new(current: Uuid, sent: Uuid) -> Self {
        SessionList {
            current,
            sent,
            reading: true,
            typed: TypedText::default(),
            all: Vec::new(),
            found: Vec::new(),
            cursor: 0,
            top: 0,
            problems: Vec::new(),
            deleting: None,
            describing: None,
        }
    }

    /// Take what was read of the files
    ///
    /// # Arguments
    ///
    /// * `sent` - What they were asked for under
    /// * `read` - What was read
    pub fn settle(&mut self, sent: Uuid, read: Read) {
        if self.sent != sent {
            return;
        }
        self.reading = false;
        let entry = |listed: Listed| Entry { text: format!("{}  · {}", listed.session.name(), listed.session.told()), listed };
        self.all = read.sessions.into_iter().map(entry).collect();
        self.problems = read.problems;
        self.deleting = None;
        // the cursor stays about where it was, for a list that has lost one
        let cursor = self.cursor;
        self.search();
        self.cursor = cursor.min(self.found.len().saturating_sub(1));
    }

    /// Say why something asked of a session was not done, the list as it is
    ///
    /// # Arguments
    ///
    /// * `why` - Why
    pub fn refuse(&mut self, why: String) {
        self.deleting = None;
        self.problems = vec![why];
    }

    /// The session under the cursor, if anything matches what is typed
    #[must_use]
    pub fn found(&self) -> Option<&Listed> {
        self.found.get(self.cursor).map(|at| &self.all[*at].listed)
    }

    /// Whether what a session is for is being typed
    #[must_use]
    pub fn describing(&self) -> bool {
        self.describing.is_some()
    }

    /// Ask to delete the session under the cursor, handing it back once it was asked for twice
    ///
    /// # Arguments
    ///
    /// * `sent` - What the files are asked for under if it is deleted
    pub fn delete(&mut self, sent: Uuid) -> Option<Uuid> {
        let under = self.found()?.session.id;
        if under == self.current {
            self.refuse("this session is the one that is open, and is not deleted".to_owned());
            return None;
        }
        if self.deleting == Some(under) {
            self.sent = sent;
            return self.deleting.take();
        }
        self.deleting = Some(under);
        None
    }

    /// Have what the session under the cursor is for typed, beginning with what the user said before
    pub fn describe(&mut self) {
        self.deleting = None;
        self.describing = self.found().map(|listed| TypedText::new(listed.session.description.clone().unwrap_or_default()));
    }

    /// Leave what the session is for as it was
    pub fn leave_description(&mut self) {
        self.describing = None;
    }

    /// Take what was typed of what the session under the cursor is for, which is none where nothing was
    ///
    /// # Arguments
    ///
    /// * `sent` - What the files are asked for under once it is written
    pub fn enter_description(&mut self, sent: Uuid) -> Option<(Uuid, Option<String>)> {
        let typed = self.describing.take()?;
        let under = self.found()?.session.id;
        self.sent = sent;
        let description = typed.text().trim().to_owned();
        Some((under, (!description.is_empty()).then_some(description)))
    }

    /// Move the cursor, held to the sessions found
    ///
    /// # Arguments
    ///
    /// * `down` - The sessions to move down by, or up if negative
    pub fn step(&mut self, down: isize) {
        self.deleting = None;
        self.cursor = self.cursor.saturating_add_signed(down).min(self.found.len().saturating_sub(1));
    }

    /// Type a character of a description, or of the search, and search again
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        if let Some(describing) = &mut self.describing {
            describing.type_char(c);
            return;
        }
        self.typed.type_char(c);
        self.search();
    }

    /// Do what an action does to what is typed, returning whether it is an action of text
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
        if let Some(describing) = &mut self.describing {
            return describing.edit(action).is_some();
        }
        let edited = self.typed.edit(action);
        // moving the cursor in it finds nothing else
        if edited == Some(true) {
            self.search();
        }
        edited.is_some()
    }

    /// Find the sessions that match what is typed, the best of them under the cursor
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
    pub fn draw(&mut self, frame: &mut Frame, query: Rect, keys: &SessionKeys, theme: &Theme) {
        // as tall as what it found, as far as the screen goes
        let under = Rect { y: query.bottom(), height: frame.area().bottom().saturating_sub(query.bottom()), ..query };
        let rows = self.found.len().clamp(1, ROWS).min(usize::from(under.height).saturating_sub(AROUND));
        let area = Rect { height: under.height.min(u16::try_from(rows + AROUND).unwrap_or(u16::MAX)), ..under };
        // the window follows the cursor
        self.top = self.top.clamp((self.cursor + 1).saturating_sub(rows.max(1)), self.cursor);
        // the title says what could not be done, and why
        let failed: String = self.problems.iter().map(|why| format!(", {why}")).collect();
        let title = match self.reading {
            true => " Sessions ".to_owned(),
            false => format!(" Sessions ({} found{failed}) ", self.found.len()),
        };
        let border = if self.problems.is_empty() { Role::Focus } else { Role::Error };
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(theme.fg(border))
            .title(cut(&title, false, usize::from(area.width).saturating_sub(2)));
        let inner = block.inner(area);
        let width = usize::from(inner.width);
        let now = now();
        let grey = theme.fg(Role::Muted);
        // a description is typed where the search was
        let (label, typed) = match &self.describing {
            Some(describing) => (DESCRIBE, describing),
            None => (SEARCH, &self.typed),
        };
        let mut lines = vec![Line::from(vec![Span::styled(label, grey), Span::raw(typed.text().to_owned())])];
        let shown = self.found.iter().enumerate().skip(self.top).take(rows);
        lines.extend(shown.map(|(at, place)| self.row(&self.all[*place], at == self.cursor, now, width, theme)));
        // with none to show, the row there is says so
        if self.found.is_empty() {
            let none = match (self.reading, self.all.is_empty()) {
                (true, _) => "reading them...",
                (false, true) => "no session was kept yet",
                (false, false) => "no session matches this",
            };
            lines.push(Line::styled(none, grey));
        }
        // what it is, then what can be done with it
        let told = self.found().map(|listed| {
            let session = &listed.session;
            format!("{}, created {}, id {}", session.told(), ago(session.created, now), session.short())
        });
        lines.push(Line::styled(cut(&told.unwrap_or_default(), false, width), grey));
        let (foot, role) = self.foot(keys);
        lines.push(Line::styled(cut(&foot, false, width), theme.fg(role)));
        // the cursor is where the next character goes, or at the edge once that is past it
        let before = label.len() + typed.text()[..typed.cursor()].width();
        let column = u16::try_from(before).unwrap_or(u16::MAX).min(inner.width.saturating_sub(1));
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
        if inner.height > 0 {
            frame.set_cursor_position((inner.x + column, inner.y));
        }
    }

    /// Say what can be done with the session under the cursor, and what it is said as
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys to name
    fn foot(&self, keys: &SessionKeys) -> (String, Role) {
        // an action with no key bound to it is not offered
        let offer = |key: &Option<String>, does: &str| key.as_ref().map(|key| format!("{key} {does}"));
        let all = |offers: &[Option<String>]| offers.iter().flatten().cloned().collect::<Vec<_>>().join(", ");
        let closes = offer(&keys.close, "goes on without one");
        let Some(listed) = self.found() else { return (all(&[closes]), Role::Muted) };
        if self.describing() {
            let keeps = offer(&keys.keep, "keeps it, or what its tabs tell if it is empty");
            return (all(&[keeps, offer(&keys.leave, "leaves it")]), Role::Muted);
        }
        let id = listed.session.id;
        if self.deleting == Some(id) {
            let again = offer(&keys.delete, "again deletes it").unwrap_or_default();
            return (format!("delete `{}`? {again}", listed.session.short()), Role::Warning);
        }
        let describes = offer(&keys.describe, "says what it is for");
        // this one is resumed already, and one open elsewhere is another's to change
        if id == self.current {
            return (all(&[describes, closes]), Role::Muted);
        }
        if listed.open {
            return (all(&[offer(&keys.resume, "opens a copy, since it is open elsewhere"), closes]), Role::Muted);
        }
        let offers = [offer(&keys.resume, "resumes it, running nothing"), describes, offer(&keys.delete, "deletes it"), closes];
        (all(&offers), Role::Muted)
    }

    /// Draw one session as a line: its name and what it is for with what matched in bold, and when it changed last
    ///
    /// # Arguments
    ///
    /// * `entry` - The session
    /// * `chosen` - Whether the cursor is on it
    /// * `now` - The time now, in milliseconds since 1970
    /// * `width` - The columns there are
    /// * `theme` - What it is drawn in
    fn row(&self, entry: &Entry, chosen: bool, now: u64, width: usize, theme: &Theme) -> Line<'static> {
        let session = &entry.listed.session;
        let which = match (session.id == self.current, entry.listed.open) {
            (true, _) => "this one",
            (false, true) => "open",
            (false, false) => "",
        };
        let said = format!("  {which:<8}  {:>8}", ago(session.updated, now));
        let said = if width >= NARROWEST + said.width() { said } else { String::new() };
        let base = if chosen { theme.on(Role::Text, Role::Chosen) } else { Style::default() };
        let mut spans = fitted(self.typed.text(), &entry.text, width - said.width(), base, theme);
        spans.push(Span::styled(said, if chosen { base } else { base.fg(theme.colour(Role::Muted)) }));
        Line::from(spans)
    }
}
