//! The list of every key, by the context it is pressed in
//!
//! It is drawn from the keymap, the contexts that were active when it was opened first. A key that does nothing there, being another
//! context's or one a context further in takes, is drawn as muted. What is typed is matched against what an action does, its name, its keys
//! and its context, and what is found is listed best first with the context beside it.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use unicode_width::UnicodeWidthStr;

use super::TypedText;
use super::grid::cut;
use super::history_search::fitted;
use crate::history::ranked;
use crate::keymap::{Action, Bound, Context};
use crate::theme::{Role, Theme};

/// The rows the list takes beside those of its keys: its borders, what is typed, and what is said under them
const AROUND: usize = 4;

/// What is drawn between two keys of one action
const BETWEEN: &str = " / ";

/// The most columns an action's keys are drawn in
const KEYS_CAP: usize = 24;

/// What is typed after
const SEARCH: &str = "search: ";

/// An action with its keys in one context
#[derive(Debug, Clone)]
struct Entry {
    /// Where the keys are pressed
    context: Context,
    /// What they do
    action: Action,
    /// The keys as written, and whether each does it where the list was opened
    keys: Vec<(String, bool)>,
    /// What is searched
    text: String,
}

/// A line of the list
#[derive(Debug, Clone, Copy)]
enum Row {
    /// A context's name over its keys, and whether it was active
    Heading(Context, bool),
    /// The place of an entry
    Entry(usize),
}

/// Every key, open over everything else
#[derive(Debug, Clone)]
pub struct KeyList {
    /// What is typed
    typed: TypedText,
    /// Every action of every context, the active ones' first
    all: Vec<Entry>,
    /// The contexts that were active when it was opened
    active: Vec<Context>,
    /// The lines there are for what is typed
    rows: Vec<Row>,
    /// The first line that is drawn
    top: usize,
    /// How many lines were drawn last, which is a screen of them
    screen: usize,
}

impl KeyList {
    /// List every key
    ///
    /// # Arguments
    ///
    /// * `bound` - The keys of each context, in the order they are listed
    #[must_use]
    pub fn new(bound: Vec<Bound>) -> Self {
        let active = bound.iter().filter(|bound| bound.active).map(|bound| bound.context).collect();
        let entries = bound.into_iter().flat_map(|Bound { context, actions, .. }| {
            actions.into_iter().map(move |(action, keys)| {
                let written: Vec<&str> = keys.iter().map(|(key, _)| key.as_str()).collect();
                let text = format!("{} {} {} {}", action.description(), written.join(" "), action.name(), context.name());
                Entry { context, action, keys, text }
            })
        });
        let mut list = KeyList { typed: TypedText::default(), all: entries.collect(), active, rows: Vec::new(), top: 0, screen: 1 };
        list.search();
        list
    }

    /// Every action that is listed, in order: its context, itself, and its keys with whether each does it where the list was opened
    #[must_use]
    pub fn listed(&self) -> Vec<(Context, Action, Vec<(String, bool)>)> {
        let entries = self.rows.iter().filter_map(|row| match row {
            Row::Entry(at) => Some(&self.all[*at]),
            Row::Heading(..) => None,
        });
        entries.map(|entry| (entry.context, entry.action, entry.keys.clone())).collect()
    }

    /// Lay out the lines for what is typed: every context under its heading, or what matches, best first
    fn search(&mut self) {
        self.top = 0;
        self.rows.clear();
        if self.typed.text().trim().is_empty() {
            for (at, entry) in self.all.iter().enumerate() {
                // the first of a context is under its heading
                if at == 0 || self.all[at - 1].context != entry.context {
                    self.rows.push(Row::Heading(entry.context, self.active.contains(&entry.context)));
                }
                self.rows.push(Row::Entry(at));
            }
            return;
        }
        let found = ranked(self.typed.text(), self.all.iter().enumerate(), |(_, entry)| &entry.text);
        self.rows = found.into_iter().map(|(at, _)| Row::Entry(at)).collect();
    }

    /// Scroll the list, held to its ends
    ///
    /// # Arguments
    ///
    /// * `down` - The lines to scroll down by, or up if negative
    pub fn scroll(&mut self, down: isize) {
        self.top = self.top.saturating_add_signed(down).min(self.rows.len().saturating_sub(self.screen));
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

    /// Do what an action does to the list or to what is typed, if it is one of either
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn act(&mut self, action: Action) {
        let screen = isize::try_from(self.screen).unwrap_or(isize::MAX);
        match action {
            Action::MoveDown => self.scroll(1),
            Action::MoveUp => self.scroll(-1),
            Action::PageDown => self.scroll(screen),
            Action::PageUp => self.scroll(-screen),
            // moving the cursor in what is typed finds nothing else
            _ if self.typed.edit(action) == Some(true) => self.search(),
            _ => {}
        }
    }

    /// Draw the list over whatever is there
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw on
    /// * `area` - Where to draw it
    /// * `close` - The key that closes it, if one does
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, area: Rect, close: Option<&str>, theme: &Theme) {
        // a screen that grew leaves no blank lines under the last
        self.screen = usize::from(area.height).saturating_sub(AROUND).max(1);
        self.scroll(0);
        let found = self.rows.iter().filter(|row| matches!(row, Row::Entry(_))).count();
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(theme.fg(Role::Focus))
            .title(format!(" Keys ({found} found) "));
        let inner = block.inner(area);
        let width = usize::from(inner.width);
        let muted = theme.fg(Role::Muted);
        let mut lines = vec![Line::from(vec![Span::styled(SEARCH, muted), Span::raw(self.typed.text().to_owned())])];
        // every description starts in one column, wherever the list is scrolled to
        let widest = self.all.iter().map(|entry| entry.width()).max().unwrap_or(0).min(KEYS_CAP).min(width / 2);
        let searched = !self.typed.text().trim().is_empty();
        let shown = self.rows.iter().skip(self.top).take(self.screen);
        lines.extend(shown.map(|row| match row {
            Row::Heading(context, active) => heading(*context, *active, theme),
            Row::Entry(at) => self.entry(&self.all[*at], widest, width, searched, theme),
        }));
        // with none to show, the row there is says so
        if self.rows.is_empty() {
            lines.push(Line::styled("nothing matches this", muted));
        }
        // what is under them stays at the foot, however few there are
        lines.resize(self.screen + 1, Line::default());
        let last = (self.top + self.screen).min(self.rows.len());
        let place = format!("lines {} to {last} of {}", (self.top + 1).min(last), self.rows.len());
        let closes = close.map(|key| format!(", {key} closes")).unwrap_or_default();
        lines.push(Line::styled(cut(&format!("{place}{closes}; a muted key does nothing from here"), false, width), muted));
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
        // the cursor is where the next character goes, or at the edge once that is past it
        let before = SEARCH.len() + self.typed.text()[..self.typed.cursor()].width();
        let column = u16::try_from(before).unwrap_or(u16::MAX).min(inner.width.saturating_sub(1));
        if inner.height > 0 {
            frame.set_cursor_position((inner.x + column, inner.y));
        }
    }

    /// Draw an action as a line: its keys, what it does, and the context once what is listed is not under its heading
    ///
    /// # Arguments
    ///
    /// * `entry` - The action
    /// * `widest` - The columns its keys are drawn in
    /// * `width` - The columns there are
    /// * `searched` - Whether this was searched for
    /// * `theme` - What it is drawn in
    fn entry(&self, entry: &Entry, widest: usize, width: usize, searched: bool, theme: &Theme) -> Line<'static> {
        let muted = theme.fg(Role::Muted);
        let mut spans = Vec::new();
        let mut used = 0;
        for (at, (key, works)) in entry.keys.iter().enumerate() {
            let between = if at == 0 { "" } else { BETWEEN };
            // one there is no room for is said to be left out, but the first is drawn as far as it goes
            if at > 0 && used + between.width() + key.width() > widest {
                if used < widest {
                    spans.push(Span::styled("…", muted));
                    used += 1;
                }
                break;
            }
            let key = cut(key, false, widest);
            used += between.width() + key.width();
            spans.push(Span::styled(between, muted));
            spans.push(Span::styled(key, if *works { theme.fg(Role::Keys).add_modifier(Modifier::BOLD) } else { muted }));
        }
        spans.push(Span::raw(" ".repeat(widest.saturating_sub(used) + 2)));
        // an action none of whose keys work from here is as muted as they are
        let base = if entry.keys.iter().any(|(_, works)| *works) { Style::default() } else { muted };
        let context = if searched { format!("  {}", entry.context.name()) } else { String::new() };
        let room = width.saturating_sub(widest + 2 + context.width());
        spans.extend(fitted(self.typed.text(), entry.action.description(), room, base, theme));
        spans.push(Span::styled(context, muted));
        Line::from(spans)
    }
}

impl Entry {
    /// The columns every key of this takes
    fn width(&self) -> usize {
        let keys: usize = self.keys.iter().map(|(key, _)| key.width()).sum();
        keys + BETWEEN.width() * self.keys.len().saturating_sub(1)
    }
}

/// Draw a context's name, as a config calls it, over its keys
///
/// # Arguments
///
/// * `context` - The context
/// * `active` - Whether it was active when the list was opened
/// * `theme` - What it is drawn in
fn heading(context: Context, active: bool, theme: &Theme) -> Line<'static> {
    let mut spans = vec![Span::styled(context.name(), theme.fg(Role::Header).add_modifier(Modifier::BOLD))];
    if active {
        spans.push(Span::styled("  here", theme.fg(Role::Muted)));
    }
    Line::from(spans)
}
