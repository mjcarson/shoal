//! Notices of work that ended in a tab that is not shown, drawn over a corner of the panes until they fade
//!
//! A [`Tab`](crate::components::Tab) queues a [`Finished`] for whatever ends in it, and [`App`](crate::app::App) raises the ones of
//! tabs no pane shows. A notice fades by itself. The mark its tab is given in the tab bar stays until that tab is shown.
//!
//! What is wrong with the file of the user's own theme is a notice too, and that one stays until the file is right or it is put away.

use ratatui::{
    Frame,
    layout::{Position, Rect},
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use std::time::{Duration, Instant};
use unicode_width::UnicodeWidthStr;
use uuid::Uuid;

use crate::components::cut;
use crate::theme::{Role, Theme};

/// How long a notice is up, unless its tab is shown first
pub const LINGER: Duration = Duration::from_secs(8);

/// How many notices are drawn at once, the newest of them
const DRAWN: usize = 3;

/// The lines a notice is drawn in, its border among them
const HEIGHT: u16 = 4;

/// The columns a notice is drawn in at most, its border among them
const WIDTH: u16 = 56;

/// The narrowest and the lowest area that any notice is drawn over
const SMALLEST_AREA: (u16, u16) = (30, 8);

/// How work stands that a tab has something to say of
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// It ran to its end
    Done,
    /// It stopped before its end, and goes on once its reader asks for more
    Paused,
    /// It failed, or some of it did
    Failed,
}

impl Outcome {
    /// The character that stands for it
    #[must_use]
    pub fn mark(self) -> char {
        match self {
            Outcome::Done => '✓',
            Outcome::Paused => '…',
            Outcome::Failed => '✗',
        }
    }

    /// What it is drawn as
    #[must_use]
    pub fn role(self) -> Role {
        match self {
            Outcome::Done => Role::Success,
            Outcome::Paused => Role::Warning,
            Outcome::Failed => Role::Error,
        }
    }
}

/// Work that ended, or stopped to wait for its reader
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finished {
    /// How it stands
    pub outcome: Outcome,
    /// What it was, in one line
    pub what: String,
    /// What came of it, in one line
    pub how: String,
}

impl Finished {
    /// Say that work ended, or stopped to wait for its reader
    ///
    /// # Arguments
    ///
    /// * `outcome` - How it stands
    /// * `what` - What it was
    /// * `how` - What came of it
    #[must_use]
    pub fn new(outcome: Outcome, what: &str, how: &str) -> Self {
        // a query may be of several lines, and so may an error
        let line = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
        Finished { outcome, what: line(what), how: line(how) }
    }
}

/// What a notice is of, which opening it goes to
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Of {
    /// A tab, by its id
    Tab(Uuid),
    /// The user's own theme, whose file has mistakes
    Theme,
}

impl From<Uuid> for Of {
    /// A tab's notice
    ///
    /// # Arguments
    ///
    /// * `tab` - The tab
    fn from(tab: Uuid) -> Self {
        Of::Tab(tab)
    }
}

/// A notice that is up
#[derive(Debug, Clone)]
pub struct Notice {
    /// What it is of
    pub of: Of,
    /// What that is called
    pub name: String,
    /// What ended there, or what is wrong
    pub finished: Finished,
    /// When it was raised
    since: Instant,
}

/// The notices that are up, the newest last, and one at most of anything
#[derive(Debug)]
pub struct Notices {
    /// The notices
    all: Vec<Notice>,
    /// Where each was drawn last, with what it is of
    drawn: Vec<(Rect, Of)>,
    /// How long each is up
    pub linger: Duration,
}

impl Default for Notices {
    /// No notices, each to be up for [`LINGER`]
    fn default() -> Self {
        Notices { all: Vec::new(), drawn: Vec::new(), linger: LINGER }
    }
}

impl Notices {
    /// Raise a notice, in place of any that is up of the same
    ///
    /// # Arguments
    ///
    /// * `of` - What it is of
    /// * `name` - What that is called
    /// * `finished` - What ended there
    /// * `now` - The time it is
    pub fn raise(&mut self, of: impl Into<Of>, name: String, finished: Finished, now: Instant) {
        let of = of.into();
        self.drop_of(of);
        self.all.push(Notice { of, name, finished, since: now });
    }

    /// Put away the notice of a tab or of the theme, if one is up
    ///
    /// # Arguments
    ///
    /// * `of` - Which
    pub fn drop_of(&mut self, of: impl Into<Of>) {
        let of = of.into();
        self.all.retain(|notice| notice.of != of);
    }

    /// Put away every notice that has been up for as long as one is, but for the theme's, which is there until its file is right
    ///
    /// # Arguments
    ///
    /// * `now` - The time it is
    pub fn expire(&mut self, now: Instant) {
        let linger = self.linger;
        self.all.retain(|notice| notice.of == Of::Theme || now.saturating_duration_since(notice.since) < linger);
    }

    /// The notices that are up, the newest last
    #[must_use]
    pub fn up(&self) -> &[Notice] {
        &self.all
    }

    /// Whether none is up
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.all.is_empty()
    }

    /// Whether any is up that fades, and so is to be drawn again with nothing else to draw
    #[must_use]
    pub fn fading(&self) -> bool {
        self.all.iter().any(|notice| notice.of != Of::Theme)
    }

    /// What the newest notice is of, if one is up
    #[must_use]
    pub fn newest(&self) -> Option<Of> {
        self.all.last().map(|notice| notice.of)
    }

    /// What the notice is of that is drawn at a place on the screen, if one is
    ///
    /// # Arguments
    ///
    /// * `at` - The place
    #[must_use]
    pub fn at(&self, at: Position) -> Option<Of> {
        self.drawn.iter().find(|(area, _)| area.contains(at)).map(|(_, of)| *of)
    }

    /// Draw the newest notices in the bottom right corner of an area, the newest lowest
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw on
    /// * `area` - The area whose corner they are drawn in
    /// * `key` - The key that opens the newest, as its keymap writes it
    /// * `now` - The time it is
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, area: Rect, key: Option<&str>, now: Instant, theme: &Theme) {
        self.drawn.clear();
        // over a small area a notice would hide most of what is there, and its tab is marked all the same
        if area.width < SMALLEST_AREA.0 || area.height < SMALLEST_AREA.1 {
            return;
        }
        // half of the area is left as it is at least
        let room = usize::from(area.height / 2 / HEIGHT).clamp(1, DRAWN);
        let width = WIDTH.min(area.width.saturating_sub(2));
        let inside = usize::from(width.saturating_sub(2));
        for (up, notice) in self.all.iter().rev().take(room).enumerate() {
            let lifted = HEIGHT * (u16::try_from(up).unwrap_or(u16::MAX).saturating_add(1));
            let place = Rect::new(area.right() - width - 1, area.bottom().saturating_sub(lifted), width, HEIGHT);
            // the last quarter of its time is drawn dimmed, so that it is seen to go
            let age = now.saturating_duration_since(notice.since);
            let faded = if notice.of != Of::Theme && age * 4 >= self.linger * 3 { Modifier::DIM } else { Modifier::empty() };
            let colour = theme.colour(notice.finished.outcome.role());
            let base = Style::default().add_modifier(faded);
            let mut block = Block::default()
                .borders(Borders::ALL)
                .border_style(base.fg(colour))
                .title(cut(&format!(" {} ", notice.name), false, inside));
            // only the newest is what the key opens
            if let Some(key) = key.filter(|_| up == 0) {
                let hint = format!(" {key} opens it ");
                if hint.width() <= inside {
                    block = block.title_bottom(Line::styled(hint, base.fg(theme.colour(Role::Muted))).right_aligned());
                }
            }
            let lines = vec![
                Line::from(vec![
                    Span::styled(format!("{} ", notice.finished.outcome.mark()), base.fg(colour)),
                    Span::styled(cut(&notice.finished.what, false, inside.saturating_sub(2)), base),
                ]),
                Line::styled(format!("  {}", cut(&notice.finished.how, false, inside.saturating_sub(2))), base.fg(colour)),
            ];
            frame.render_widget(Clear, place);
            frame.render_widget(Paragraph::new(lines).block(block), place);
            self.drawn.push((place, notice.of));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Some work that ran to its end
    fn done() -> Finished {
        Finished::new(Outcome::Done, "SCAN\n  Film", "3 rows")
    }

    /// A notice is up until its time is over and no longer, whatever was raised since
    #[test]
    fn a_notice_fades_on_its_own() {
        let (mut notices, start) = (Notices::default(), Instant::now());
        let (first, second) = (Uuid::new_v4(), Uuid::new_v4());
        notices.raise(first, "1".to_owned(), done(), start);
        notices.raise(second, "2".to_owned(), done(), start + LINGER / 2);
        notices.expire(start + LINGER - Duration::from_millis(1));
        assert_eq!(notices.up().len(), 2);
        notices.expire(start + LINGER);
        assert_eq!(notices.newest(), Some(second.into()));
        assert_eq!(notices.up().len(), 1);
        notices.expire(start + LINGER * 2);
        assert!(notices.is_empty());
    }

    /// The theme's notice stays for as long as it is not put away, and asks for no frame of its own
    #[test]
    fn the_themes_notice_does_not_fade() {
        let (mut notices, start) = (Notices::default(), Instant::now());
        notices.raise(Of::Theme, "Theme prod".to_owned(), done(), start);
        assert!(!notices.fading());
        notices.raise(Uuid::new_v4(), "1".to_owned(), done(), start);
        assert!(notices.fading());
        notices.expire(start + LINGER * 100);
        assert_eq!((notices.newest(), notices.up().len(), notices.fading()), (Some(Of::Theme), 1, false));
        notices.drop_of(Of::Theme);
        assert!(notices.is_empty());
    }

    /// A tab has one notice, the newest, and what is said in it is in one line
    #[test]
    fn a_tab_has_one_notice() {
        let (mut notices, start) = (Notices::default(), Instant::now());
        let (first, second) = (Uuid::new_v4(), Uuid::new_v4());
        notices.raise(first, "1".to_owned(), done(), start);
        notices.raise(second, "2".to_owned(), done(), start);
        notices.raise(first, "1".to_owned(), Finished::new(Outcome::Failed, "SCAN Film", "no\nnode"), start);
        assert_eq!(notices.up().len(), 2);
        assert_eq!(notices.newest(), Some(first.into()));
        assert_eq!(notices.up()[1].finished.how, "no node");
        assert_eq!(notices.up()[0].finished.what, "SCAN Film");
    }
}
