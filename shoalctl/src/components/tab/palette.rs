//! The palette: every action, table, bucket and saved query, found by what is typed
//!
//! What is typed is matched as the completion menu matches a name. An action is listed with its keys, and is done as its key would
//! do it, which [`Reach`] says how to come to. One with nothing here to be done to is listed after everything else with where it
//! works, and is never handed out, nor is a saved query that no longer parses.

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
use crate::components::sidebar::Opened;
use crate::history::ranked;
use crate::keymap::{Action, Context};
use crate::saved::{Read, SavedQuery};
use crate::theme::{Role, Theme};

/// The rows the palette takes beside those of its entries: its borders, what is typed, and what is said of the one under the cursor
const AROUND: usize = 4;

/// What is drawn between two keys of one action
const BETWEEN: &str = " / ";

/// The widest more than one of an action's keys are drawn
const KEYS_CAP: usize = 24;

/// What is typed after
const PROMPT: &str = "find: ";

/// The keys the palette names, as the user has them bound
#[derive(Debug, Clone, Default)]
pub struct PaletteKeys {
    /// Runs or opens what is under the cursor
    pub choose: Option<String>,
}

/// Where the keys have to go for an action's own key to do it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    /// Nowhere: they are there
    Here,
    /// Out of the query box, the sidebar or insert mode
    Outside,
    /// Into the query box
    QueryBox,
}

/// An action, as the palette is given it
#[derive(Debug, Clone)]
pub struct PaletteAction {
    /// The action
    pub action: Action,
    /// How to come to where it is done, or none where there is nothing here to do it to
    pub reach: Option<Reach>,
    /// The context its keys are of, unless they do it where the palette was opened
    pub elsewhere: Option<Context>,
    /// Every context it is of
    pub homes: Vec<Context>,
    /// Its keys as they are written, none if it has none
    pub keys: Vec<String>,
}

/// What the palette hands out to be done
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// Do an action, once the keys are where it is done
    Action(Action, Reach),
    /// Open a statement
    Open(Opened),
}

/// An action's keys with what is drawn between them, as many whole ones as there is room for and the first in any case
///
/// # Arguments
///
/// * `keys` - The keys, as they are written
fn fitting(keys: &[String]) -> String {
    let mut fitting = keys.first().cloned().unwrap_or_default();
    for key in keys.iter().skip(1) {
        // one that is left out leaves out those after it, so what is drawn is the start of what is bound
        if fitting.width() + BETWEEN.len() + key.width() > KEYS_CAP {
            break;
        }
        fitting.push_str(BETWEEN);
        fitting.push_str(key);
    }
    fitting
}

/// What an entry is
#[derive(Debug, Clone)]
enum Kind {
    /// An action
    Action(PaletteAction),
    /// A table or a bucket
    Schema {
        /// The statement that opens it
        opened: Opened,
        /// Whether it is a bucket
        bucket: bool,
    },
    /// A saved query, and why it cannot be run if it no longer parses
    Saved(SavedQuery, Option<String>),
}

/// Something the palette lists
#[derive(Debug, Clone)]
struct Entry {
    /// What it is called, which is what is matched
    text: String,
    /// What it is
    kind: Kind,
}

impl Entry {
    /// Whether this is an action with nothing here to be done to
    fn idle(&self) -> bool {
        matches!(&self.kind, Kind::Action(action) if action.reach.is_none())
    }

    /// What is said at the right of this entry: an action's keys, and where they are pressed if they do not do it here, or what it is
    fn said(&self) -> String {
        match &self.kind {
            Kind::Action(PaletteAction { keys, elsewhere, .. }) => {
                let keys = fitting(keys);
                match elsewhere {
                    Some(context) => format!("{keys} ({})", context.name()),
                    None => keys,
                }
            }
            Kind::Schema { bucket: false, .. } => "table".to_owned(),
            Kind::Schema { bucket: true, .. } => "bucket".to_owned(),
            Kind::Saved(_, None) => "saved query".to_owned(),
            Kind::Saved(_, Some(_)) => "broken saved query".to_owned(),
        }
    }
}

/// Every action, table, bucket and saved query, open over whatever is under the query box
#[derive(Debug, Clone)]
pub struct Palette {
    /// What the saved queries were asked for under, which tells their answer from one no longer waited for
    sent: Uuid,
    /// Whether they are still being read
    reading: bool,
    /// What is typed
    typed: TypedText,
    /// Everything there is, which is only added to
    all: Vec<Entry>,
    /// The places of what matches what is typed, best first and the idle actions last
    found: Vec<usize>,
    /// The place in `found` of the one under the cursor
    cursor: usize,
    /// The place in `found` of the first that is drawn
    top: usize,
    /// Why a file of saved queries could not be read, for each that could not
    problems: Vec<String>,
}

impl Palette {
    /// Open the palette, the saved queries still being read
    ///
    /// # Arguments
    ///
    /// * `sent` - What they were asked for under
    /// * `actions` - The actions
    /// * `schema` - The statement that opens each table and bucket, and whether it is a bucket's
    pub fn new(sent: Uuid, actions: Vec<PaletteAction>, schema: impl Iterator<Item = (Opened, bool)>) -> Self {
        let actions = actions
            .into_iter()
            .map(|action| Entry { text: action.action.description().to_owned(), kind: Kind::Action(action) });
        let schema = schema.map(|(opened, bucket)| Entry { text: opened.label.clone(), kind: Kind::Schema { opened, bucket } });
        let mut palette = Palette {
            sent,
            reading: true,
            typed: TypedText::default(),
            all: actions.chain(schema).collect(),
            found: Vec::new(),
            cursor: 0,
            top: 0,
            problems: Vec::new(),
        };
        palette.search();
        palette
    }

    /// Take the saved queries that were read, judging each by the schema, the cursor staying on what it is on
    ///
    /// # Arguments
    ///
    /// * `sent` - What they were asked for under
    /// * `read` - What was read
    pub fn settle<S: QuerySupport>(&mut self, sent: Uuid, read: Read) {
        if self.sent != sent || !self.reading {
            return;
        }
        self.reading = false;
        self.problems = read.problems;
        self.all.extend(read.queries.into_iter().map(|saved| {
            let broken = Statement::<S>::parse(&saved.query).err().map(|error| QueryError::parse(&error).message);
            Entry { text: saved.name.clone(), kind: Kind::Saved(saved, broken) }
        }));
        // whatever is about to be chosen is not changed by a file that was slow to read
        let under = self.found.get(self.cursor).copied();
        self.search();
        self.cursor = self.found.iter().position(|at| Some(*at) == under).unwrap_or(0);
    }

    /// What the entry under the cursor asks to be done, if it is one that can be
    #[must_use]
    pub fn found(&self) -> Option<Found> {
        match &self.entry()?.kind {
            Kind::Action(action) => action.reach.map(|reach| Found::Action(action.action, reach)),
            Kind::Schema { opened, .. } => Some(Found::Open(opened.clone())),
            Kind::Saved(_, Some(_)) => None,
            Kind::Saved(saved, None) => Some(Found::Open(Opened {
                label: saved.name.clone(),
                given: true,
                query: saved.query.clone(),
                cursor: saved.query.len(),
                runs: true,
            })),
        }
    }

    /// The entry under the cursor
    fn entry(&self) -> Option<&Entry> {
        self.found.get(self.cursor).map(|at| &self.all[*at])
    }

    /// Everything that was found, in order: what it is called, what is said beside it, and whether it is an action with nothing here
    /// to be done to
    #[must_use]
    pub fn listed(&self) -> Vec<(String, String, bool)> {
        let found = self.found.iter().map(|at| &self.all[*at]);
        found.map(|entry| (entry.text.clone(), entry.said(), entry.idle())).collect()
    }

    /// Move the cursor, held to what was found
    ///
    /// # Arguments
    ///
    /// * `down` - The entries to move down by, or up if negative
    pub fn step(&mut self, down: isize) {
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

    /// Find what matches what is typed, the best of it under the cursor
    fn search(&mut self) {
        let found = ranked(self.typed.text(), self.all.iter().enumerate(), |(_, entry)| &entry.text);
        self.found = found.into_iter().map(|(at, _)| at).collect();
        // a stable sort, so the best is still first of those that can be chosen
        self.found.sort_by_key(|at| self.all[*at].idle());
        self.cursor = 0;
        self.top = 0;
    }

    /// Draw the palette under the query box, over whatever is there
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw on
    /// * `query` - Where the query box is
    /// * `keys` - The keys to name
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, query: Rect, keys: &PaletteKeys, theme: &Theme) {
        // as tall as what it found, as far as the screen goes
        let under = Rect { y: query.bottom(), height: frame.area().bottom().saturating_sub(query.bottom()), ..query };
        let rows = self.found.len().clamp(1, ROWS).min(usize::from(under.height).saturating_sub(AROUND));
        let area = Rect { height: under.height.min(u16::try_from(rows + AROUND).unwrap_or(u16::MAX)), ..under };
        // the window follows the cursor
        self.top = self.top.clamp((self.cursor + 1).saturating_sub(rows.max(1)), self.cursor);
        // the title says which saved queries are not among what was found, and why
        let failed: String = self.problems.iter().map(|why| format!(", {why}")).collect();
        let title = format!(" Actions, tables and saved queries ({} found{failed}) ", self.found.len());
        let border = if self.problems.is_empty() { Role::Focus } else { Role::Error };
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(theme.fg(border))
            .title(cut(&title, false, usize::from(area.width).saturating_sub(2)));
        let inner = block.inner(area);
        let width = usize::from(inner.width);
        let dim = theme.fg(Role::Muted);
        let mut lines = vec![Line::from(vec![Span::styled(PROMPT, dim), Span::raw(self.typed.text().to_owned())])];
        // what is said of each starts in one column, as wide as the widest that is drawn
        let shown: Vec<_> = self.found.iter().enumerate().skip(self.top).take(rows).collect();
        let widest = shown.iter().map(|(_, at)| self.all[**at].said().width()).max().unwrap_or(0);
        lines.extend(shown.into_iter().map(|(at, place)| self.row(&self.all[*place], at == self.cursor, width, widest, theme)));
        // with none to show, the row there is says so
        if self.found.is_empty() {
            let none = if self.reading { "nothing yet, the saved queries are being read..." } else { "nothing matches this" };
            lines.push(Line::styled(none, dim));
        }
        let (foot, role) = self.foot(keys);
        lines.push(Line::styled(cut(&foot, false, width), theme.fg(role)));
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
        // the cursor is where the next character goes, or at the edge once that is past it
        let before = PROMPT.len() + self.typed.text()[..self.typed.cursor()].width();
        let column = u16::try_from(before).unwrap_or(u16::MAX).min(inner.width.saturating_sub(1));
        if inner.height > 0 {
            frame.set_cursor_position((inner.x + column, inner.y));
        }
    }

    /// Say what choosing the entry under the cursor does, or why it does nothing, and what it is said as
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys to name
    fn foot(&self, keys: &PaletteKeys) -> (String, Role) {
        let Some(entry) = self.entry() else { return (String::new(), Role::Muted) };
        // with no key bound to choose by, what it is is said alone
        let offer = |does: &str| keys.choose.as_ref().map(|key| format!("{key} {does}")).unwrap_or_default();
        let said = match &entry.kind {
            Kind::Action(PaletteAction { action, reach, homes, .. }) => {
                let does = match reach {
                    Some(Reach::Here) => offer("does it"),
                    Some(Reach::Outside) => offer("does it, going to what is shown"),
                    Some(Reach::QueryBox) => offer("does it, going to the query box"),
                    None => {
                        let homes: Vec<_> = homes.iter().map(|context| context.name()).collect();
                        return (format!("not from here: `{}` is of {}", action.name(), homes.join(", ")), Role::Warning);
                    }
                };
                // the name is what a config binds it by
                format!("{does} (`{}`)", action.name())
            }
            Kind::Schema { opened, .. } => format!("{} {}", offer("runs"), opened.query),
            Kind::Saved(_, Some(why)) => return (format!("broken, and will not run: {why}"), Role::Error),
            // a write takes a second key to be sent
            Kind::Saved(saved, None) => {
                let does = if parser::is_write(&saved.query) { "previews" } else { "runs" };
                format!("{} {}", offer(does), saved.query)
            }
        };
        (said.trim_start().to_owned(), Role::Muted)
    }

    /// Draw one entry as a line: what it is called with what matched in bold, and what is said of it
    ///
    /// # Arguments
    ///
    /// * `entry` - The entry
    /// * `chosen` - Whether the cursor is on it
    /// * `width` - The columns there are
    /// * `widest` - The columns what is said is drawn in
    /// * `theme` - What it is drawn in
    fn row(&self, entry: &Entry, chosen: bool, width: usize, widest: usize, theme: &Theme) -> Line<'static> {
        let said = format!("  {}", pad(entry.said(), widest, false));
        // what it is called goes first where there is no room for both
        let said = if width >= NARROWEST + said.width() { said } else { String::new() };
        let base = match (chosen, entry.idle()) {
            (true, _) => theme.on(Role::Text, Role::Chosen),
            (false, true) => theme.fg(Role::Muted),
            (false, false) => Style::default(),
        };
        let mut spans = fitted(self.typed.text(), &entry.text, width - said.width(), base, theme);
        let colour = match (&entry.kind, chosen) {
            (Kind::Saved(_, Some(_)), _) => base.fg(theme.colour(Role::Error)),
            (_, true) => base,
            (_, false) => base.fg(theme.colour(Role::Muted)),
        };
        spans.push(Span::styled(said, colour));
        Line::from(spans)
    }
}
