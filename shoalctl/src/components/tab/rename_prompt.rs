//! The name a tab is given, asked for under the query box

use ratatui::{
    Frame,
    layout::Rect,
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use unicode_width::UnicodeWidthStr;
use uuid::Uuid;

use super::grid::cut;
use super::{TabName, TypedText};
use crate::keymap::Action;
use crate::theme::{Role, Theme};

/// What comes before the name typed
const ASKS: &str = "name: ";

/// A tab being given a name
#[derive(Debug, Clone)]
pub struct RenamePrompt {
    /// The tab
    tab: Uuid,
    /// The name typed so far
    name: TypedText,
    /// What the tab is called if none is typed
    default: String,
}

impl RenamePrompt {
    /// Ask for a tab's name, starting from the one the user gave it before
    ///
    /// # Arguments
    ///
    /// * `tab` - The tab
    /// * `name` - What it is called
    #[must_use]
    pub fn new(tab: Uuid, name: &TabName) -> Self {
        let given = name.given().unwrap_or_default().to_owned();
        RenamePrompt { tab, name: TypedText::new(given), default: name.default_name().to_owned() }
    }

    /// The tab, and the name typed for it
    #[must_use]
    pub fn typed(&self) -> (Uuid, &str) {
        (self.tab, self.name.text())
    }

    /// Type a character of the name
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        self.name.type_char(c);
    }

    /// Do what an action does to the name, returning whether it is an action of text
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
        self.name.edit(action).is_some()
    }

    /// Draw the prompt under the query box, over whatever is there
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw on
    /// * `query` - Where the query box is
    /// * `keep` - The key that keeps the name, as the user has it bound
    /// * `theme` - What it is drawn in
    pub fn draw(&self, frame: &mut Frame, query: Rect, keep: Option<&str>, theme: &Theme) {
        let under = frame.area().bottom().saturating_sub(query.bottom());
        let area = Rect { y: query.bottom(), height: under.min(4), ..query };
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(theme.fg(Role::Focus))
            .title(cut(" Name this tab ", false, usize::from(area.width).saturating_sub(2)));
        let inner = block.inner(area);
        let grey = theme.fg(Role::Muted);
        // what an empty name does is said by the name the tab goes back to
        let offers = format!("{} keeps it, and with no name it is called {}", keep.unwrap_or("keeping it"), self.default);
        let lines = vec![
            Line::from(vec![Span::styled(ASKS, grey), Span::raw(self.name.text().to_owned())]),
            Line::styled(cut(&offers, false, usize::from(inner.width)), grey),
        ];
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
        // the cursor is where the next character goes
        let before = ASKS.width() + self.name.text()[..self.name.cursor()].width();
        let column = u16::try_from(before).unwrap_or(u16::MAX).min(inner.width.saturating_sub(1));
        if inner.height > 0 {
            frame.set_cursor_position((inner.x + column, inner.y));
        }
    }
}
