//! The search of the queries run, drawn under the query box
//!
//! What is typed is matched as the completion menu matches a name: its characters in order and not together, a lowercase
//! one in either case. The query found is put in the box to be read and run from there, and is never run by the search.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use std::collections::HashSet;
use std::time::Duration;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::grid::{cut, pad};
use super::progress::grouped;
use super::{TypedText, time_taken};
use crate::history::{self, History, How, Ran};
use crate::keymap::Action;
use crate::theme::{Role, Theme};

/// The most queries a list over the query box shows at once
pub(super) const ROWS: usize = 10;

/// The rows the search takes beside those of its queries: its borders, what is typed, and what became of the query under
/// the cursor
const AROUND: usize = 4;

/// The narrowest a query is drawn before what is said of it is left to the last line
pub(super) const NARROWEST: usize = 30;

/// A search of the queries run, open over the query box
#[derive(Debug, Clone)]
pub struct HistorySearch {
    /// What is typed
    typed: TypedText,
    /// The queries it matches, best first
    found: Vec<Ran>,
    /// The place of the one under the cursor
    cursor: usize,
    /// The place of the first that is drawn
    top: usize,
}

impl HistorySearch {
    /// Open a search with nothing typed, which finds every query, newest first
    ///
    /// # Arguments
    ///
    /// * `history` - The queries run
    #[must_use]
    pub fn new(history: &History) -> Self {
        HistorySearch { typed: TypedText::default(), found: history.search(""), cursor: 0, top: 0 }
    }

    /// The query under the cursor, if what is typed matches any
    #[must_use]
    pub fn found(&self) -> Option<&Ran> {
        self.found.get(self.cursor)
    }

    /// Move the cursor, held to the queries found
    ///
    /// # Arguments
    ///
    /// * `down` - The queries to move down by, or up if negative
    pub fn step(&mut self, down: isize) {
        self.cursor = self.cursor.saturating_add_signed(down).min(self.found.len().saturating_sub(1));
    }

    /// Type a character, and search again
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    /// * `history` - The queries run
    pub fn type_char(&mut self, c: char, history: &History) {
        self.typed.type_char(c);
        self.search(history);
    }

    /// Do what an action does to what is typed, returning whether it is an action of text
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    /// * `history` - The queries run
    pub fn edit(&mut self, action: Action, history: &History) -> bool {
        let edited = self.typed.edit(action);
        // moving the cursor in it finds nothing else
        if edited == Some(true) {
            self.search(history);
        }
        edited.is_some()
    }

    /// Find the queries that match what is typed, the best of them under the cursor
    ///
    /// # Arguments
    ///
    /// * `history` - The queries run
    fn search(&mut self, history: &History) {
        self.found = history.search(self.typed.text());
        self.cursor = 0;
        self.top = 0;
    }

    /// Draw the search under the query box, over whatever is there
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw on
    /// * `query` - Where the query box is
    /// * `history` - The queries run, which says where they are kept
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, query: Rect, history: &History, theme: &Theme) {
        // as tall as what it found, as far as the screen goes
        let under = Rect { y: query.bottom(), height: frame.area().bottom().saturating_sub(query.bottom()), ..query };
        let rows = self.found.len().clamp(1, ROWS).min(usize::from(under.height).saturating_sub(AROUND));
        let area = Rect { height: under.height.min(u16::try_from(rows + AROUND).unwrap_or(u16::MAX)), ..under };
        // the window follows the cursor
        self.top = self.top.clamp((self.cursor + 1).saturating_sub(rows.max(1)), self.cursor);
        // the title says how many there are, and why they will not be here the next time if they will not
        let kept = history.place().map_or_else(|why| format!(", kept only until shoalctl exits: {why}"), |_| String::new());
        let title = format!(" History ({} found{kept}) ", grouped(self.found.len() as u64));
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(theme.fg(Role::Focus))
            .title(cut(&title, false, usize::from(area.width).saturating_sub(2)));
        let inner = block.inner(area);
        let width = usize::from(inner.width);
        let now = history::now();
        let mut lines = vec![Line::from(vec![
            Span::styled("search: ", theme.fg(Role::Muted)),
            Span::raw(self.typed.text().to_owned()),
        ])];
        let shown = self.found.iter().enumerate().skip(self.top).take(rows);
        lines.extend(shown.map(|(at, ran)| self.row(ran, at == self.cursor, now, width, theme)));
        // with none to show, the row there is says so
        if self.found.is_empty() {
            let none = if history.ran().is_empty() { "no query was run yet" } else { "no query run matches this" };
            lines.push(Line::styled(none, theme.fg(Role::Muted)));
        }
        let foot = self.found().map(|ran| told(ran, now)).unwrap_or_default();
        lines.push(Line::styled(cut(&foot, false, width), theme.fg(Role::Muted)));
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
        // the cursor is where the next character goes, or at the edge once that is past it
        let before = "search: ".len() + self.typed.text()[..self.typed.cursor()].width();
        let column = u16::try_from(before).unwrap_or(u16::MAX).min(inner.width.saturating_sub(1));
        if inner.height > 0 {
            frame.set_cursor_position((inner.x + column, inner.y));
        }
    }

    /// Draw one query as a line: its text with what matched in bold, how long ago it ran and what came of it
    ///
    /// # Arguments
    ///
    /// * `ran` - The query
    /// * `chosen` - Whether the cursor is on it
    /// * `now` - The time now, in milliseconds since 1970
    /// * `width` - The columns there are
    /// * `theme` - What it is drawn in
    fn row(&self, ran: &Ran, chosen: bool, now: u64, width: usize, theme: &Theme) -> Line<'static> {
        // what is said of each query is lined up on the right, where there is room for both
        let said = format!("  {:>8}  {}", ago(ran.at, now), pad(cut(&outcome(ran), false, 14), 14, false));
        let said = if width >= NARROWEST + said.width() { said } else { String::new() };
        let room = width - said.width();
        let base = match chosen {
            true => theme.on(Role::Text, Role::Chosen),
            false => Style::default(),
        };
        let mut spans = fitted(self.typed.text(), &ran.query, room, base, theme);
        spans.push(Span::styled(said, if chosen { base } else { base.fg(theme.colour(Role::Muted)) }));
        Line::from(spans)
    }
}

/// Draw a text to a width, what matched what was typed in bold and brought into view
///
/// # Arguments
///
/// * `typed` - What was typed
/// * `text` - The text
/// * `room` - The width, which is filled
/// * `base` - The style of what did not match
/// * `theme` - What it is drawn in
pub(super) fn fitted(typed: &str, text: &str, room: usize, base: Style, theme: &Theme) -> Vec<Span<'static>> {
    let matched = match typed.trim().is_empty() {
        true => HashSet::new(),
        false => history::matched(typed, text),
    };
    let bold = base.fg(theme.colour(Role::Match)).add_modifier(Modifier::BOLD);
    // a match past the edge is brought into view, the start of its text left out
    let last = matched.iter().max().map_or(0, |place| *place as usize);
    let first = matched.iter().min().map_or(0, |place| *place as usize);
    let from = if last < room { 0 } else { first };
    let mut spans = Vec::new();
    let mut used = 0;
    if from > 0 {
        spans.push(Span::styled("…", base));
        used = 1;
    }
    let mut characters = text.chars().enumerate().skip(from).peekable();
    while let Some((place, c)) = characters.next() {
        // a character with no width of its own is one the terminal would act on
        let c = if c.is_control() { ' ' } else { c };
        let wide = c.width().unwrap_or(0);
        // the last column is an ellipsis' where there is more than fits
        if used + wide > room || (used + wide == room && characters.peek().is_some()) {
            spans.push(Span::styled("…", base));
            used += 1;
            break;
        }
        let hit = u32::try_from(place).is_ok_and(|place| matched.contains(&place));
        spans.push(Span::styled(c.to_string(), if hit { bold } else { base }));
        used += wide;
    }
    spans.push(Span::styled(" ".repeat(room.saturating_sub(used)), base));
    spans
}

/// How long ago something was, in the largest unit it fills
///
/// # Arguments
///
/// * `at` - When it was, in milliseconds since 1970
/// * `now` - The time now
pub(super) fn ago(at: u64, now: u64) -> String {
    // a clock that was set back since says it was just now
    let seconds = now.saturating_sub(at) / 1_000;
    match seconds {
        0..60 => "just now".to_owned(),
        60..3_600 => format!("{}m ago", seconds / 60),
        3_600..86_400 => format!("{}h ago", seconds / 3_600),
        _ => format!("{}d ago", seconds / 86_400),
    }
}

/// What came of a query, in a word or its rows
///
/// # Arguments
///
/// * `ran` - The query
fn outcome(ran: &Ran) -> String {
    match ran.ended.as_ref().map(|ended| (&ended.how, ended.rows)) {
        Some((How::Done, Some(1))) => "1 row".to_owned(),
        Some((How::Done, Some(rows))) => format!("{} rows", grouped(rows)),
        Some((How::Done, None)) => "done".to_owned(),
        Some((How::Failed(_), _)) => "failed".to_owned(),
        // one left after some of its rows, as a scan that is not read to its end is, had at least those
        Some((How::Stopped, Some(rows))) if rows > 0 => format!("{}+ rows", grouped(rows)),
        Some((How::Stopped, _)) => "stopped".to_owned(),
        // one with no end is running still, or its session was killed as it was
        Some((How::Unknown, _)) | None => "not known".to_owned(),
    }
}

/// When a query ran and all that is known of how it ended
///
/// # Arguments
///
/// * `ran` - The query
/// * `now` - The time now, in milliseconds since 1970
fn told(ran: &Ran, now: u64) -> String {
    let ago = ago(ran.at, now);
    let Some(ended) = &ran.ended else {
        return format!("ran {ago}, and is running or never said how it ended");
    };
    let took = time_taken(Duration::from_millis(ended.ms));
    let rows = match ended.rows {
        Some(1) => ", 1 row".to_owned(),
        Some(rows) => format!(", {} rows", grouped(rows)),
        None => String::new(),
    };
    match &ended.how {
        How::Done => format!("ran {ago}, done in {took}{rows}"),
        How::Failed(why) => format!("ran {ago}, failed after {took}{rows}: {why}"),
        How::Stopped => format!("ran {ago}, stopped after {took}{rows}"),
        How::Unknown => format!("ran {ago}, no longer waited for after {took}: it may have been applied"),
    }
}
