//! The menu of what can be done to a cell: a list of actions with their keys, open where it was asked for
//!
//! It is given the actions that fit its cell and does none of them: it hands out the one that is chosen, by a key or by a click.

use ratatui::{
    Frame,
    layout::{Position, Rect},
    style::Style,
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use unicode_width::UnicodeWidthStr;

use super::grid::{cut, pad};
use crate::keymap::Action;
use crate::theme::{Role, Theme};

/// What is left empty between what an action does and its key
const GAP: usize = 2;

/// An open menu
#[derive(Debug, Clone)]
pub struct Menu {
    /// What it is of, which is its title
    title: String,
    /// The actions, each with the key that does it without the menu, if one does
    items: Vec<(Action, Option<String>)>,
    /// The place of the one under the cursor
    cursor: usize,
    /// The place of the first that is drawn
    top: usize,
    /// Where on the screen it was asked for
    at: Position,
    /// Where its items were drawn last
    area: Rect,
}

impl Menu {
    /// Open a menu, its first item under the cursor
    ///
    /// # Arguments
    ///
    /// * `title` - What it is of
    /// * `items` - The actions, each with its key
    /// * `at` - Where on the screen it was asked for
    #[must_use]
    pub fn new(title: String, items: Vec<(Action, Option<String>)>, at: Position) -> Self {
        Menu { title, items, cursor: 0, top: 0, at, area: Rect::default() }
    }

    /// The actions it lists, in order
    pub fn actions(&self) -> impl Iterator<Item = Action> + '_ {
        self.items.iter().map(|(action, _)| *action)
    }

    /// The action under the cursor
    #[must_use]
    pub fn chosen(&self) -> Option<Action> {
        self.items.get(self.cursor).map(|(action, _)| *action)
    }

    /// The action drawn at a place on the screen, if one is
    ///
    /// # Arguments
    ///
    /// * `at` - The place
    #[must_use]
    pub fn action_at(&self, at: Position) -> Option<Action> {
        // only the lines of its items are its area, so a border chooses nothing
        let down = self.area.contains(at).then(|| usize::from(at.y - self.area.y))?;
        self.items.get(self.top + down).map(|(action, _)| *action)
    }

    /// Move the cursor, held to the items
    ///
    /// # Arguments
    ///
    /// * `down` - The items to move down by, or up if negative
    pub fn step(&mut self, down: isize) {
        self.cursor = self.cursor.saturating_add_signed(down).min(self.items.len().saturating_sub(1));
    }

    /// Draw the menu where it was asked for, moved no more than it must be to fit the screen
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw on
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, theme: &Theme) {
        let screen = frame.area();
        // every key ends in one column, past the widest of what the actions do
        let does = self.items.iter().map(|(action, _)| action.description().width()).max().unwrap_or(0);
        let keys = self.items.iter().filter_map(|(_, key)| key.as_ref()).map(|key| key.width()).max().unwrap_or(0);
        let wanted = (does + GAP + keys).max(self.title.width() + 2) + 2;
        let width = u16::try_from(wanted).unwrap_or(u16::MAX).min(screen.width);
        let height = u16::try_from(self.items.len() + 2).unwrap_or(u16::MAX).min(screen.height);
        let x = self.at.x.min(screen.right().saturating_sub(width));
        let y = self.at.y.min(screen.bottom().saturating_sub(height));
        let area = Rect::new(x, y, width, height);
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(theme.fg(Role::OverlayBorder))
            .title(cut(&format!(" {} ", self.title), false, usize::from(width).saturating_sub(2)));
        self.area = block.inner(area);
        // the window follows the cursor, on a screen too short for all of it
        let (rows, across) = (usize::from(self.area.height), usize::from(self.area.width));
        self.top = self.top.clamp((self.cursor + 1).saturating_sub(rows.max(1)), self.cursor);
        let chosen = theme.on(Role::Text, Role::Chosen);
        let line = |(at, (action, key)): (usize, &(Action, Option<String>))| {
            let key = pad(key.clone().unwrap_or_default(), keys, true);
            // what it does goes first where there is no room for both
            let room = across.saturating_sub(key.width() + GAP);
            let (base, faint) = match at == self.cursor {
                true => (chosen, chosen),
                false => (Style::default(), theme.fg(Role::Muted)),
            };
            let does = pad(cut(action.description(), false, room), room, false);
            Line::from(vec![Span::styled(does, base), Span::styled(" ".repeat(GAP) + &key, faint)])
        };
        let lines: Vec<Line> = self.items.iter().enumerate().skip(self.top).take(rows).map(line).collect();
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}
