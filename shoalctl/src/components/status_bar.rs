//! The status bar component for shoalctl
//!
//! This module provides a status bar at the bottom of the screen that
//! displays the current mode and other status information.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};

use unicode_width::UnicodeWidthStr;

use crate::app::Mode;
use crate::guard::Access;

/// What stands before each part of the bar after the mode
const GAP: &str = "  ";

/// The status bar component
///
/// Displays the current mode and other status information at the bottom
/// of the screen, in the writes accent where the session can write.
#[derive(Debug, Clone)]
pub struct StatusBar {
    /// Whether the session may write
    access: Access,
}

impl StatusBar {
    /// Create a new status bar component
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    ///
    /// # Returns
    ///
    /// A new StatusBar instance
    pub fn new(access: Access) -> Self {
        Self { access }
    }

    /// The mode, and that the session is read-only if it is
    ///
    /// # Arguments
    ///
    /// * `mode` - The current application mode
    fn opening(&self, mode: Mode) -> Vec<Span<'static>> {
        // determine the mode text and color
        let (mode_text, mode_color) = match mode {
            Mode::Normal => ("NORMAL", Color::Blue),
            Mode::Insert => ("INSERT", Color::Green),
        };
        // a session that can write is marked by its accent, over the mode's own colour
        let accent = self.access.accent();
        // build the mode indicator span with styling
        let mode_span = Span::styled(
            format!(" {} ", mode_text),
            Style::default()
                .fg(Color::Black)
                .bg(accent.unwrap_or(mode_color))
                .add_modifier(Modifier::BOLD),
        );
        let mut spans = vec![mode_span];
        if accent.is_none() {
            spans.push(Span::raw(" READ-ONLY"));
        }
        spans
    }

    /// The columns a selection's summary has beside the mode and the transfers
    ///
    /// # Arguments
    ///
    /// * `width` - The width of the status bar
    /// * `mode` - The current application mode
    /// * `set` - What will be said of how the session is set, if anything
    /// * `transfers` - What will be said of the transfers, if anything
    pub fn room(&self, width: u16, mode: Mode, set: Option<&str>, transfers: Option<&str>) -> usize {
        // each part is set apart from the one before it by the gap it is drawn after
        let said: usize = [set, transfers].into_iter().flatten().map(|said| GAP.width() + said.width()).sum();
        let opening: usize = self.opening(mode).iter().map(Span::width).sum();
        usize::from(width).saturating_sub(opening + GAP.width() + said)
    }

    /// Render the status bar to the frame
    ///
    /// Displays the current mode in the bottom left corner, and that the session is read-only if it is.
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the status bar in
    /// * `mode` - The current application mode
    /// * `set` - How the session's statements are read, where any of it was set
    /// * `summary` - What the selected rows of the active tab come to, if any are
    /// * `transfers` - What to say of the downloads, uploads, deletes and exports that are running, if any is
    pub fn render(
        &self,
        frame: &mut Frame,
        area: Rect,
        mode: Mode,
        set: Option<String>,
        summary: Option<String>,
        transfers: Option<String>,
    ) {
        // build the status line
        let mut spans = self.opening(mode);
        // how every statement is read is said beside the mode, since it holds in every tab
        if let Some(set) = set {
            spans.push(Span::styled(format!("{GAP}{set}"), Style::default().fg(Color::Magenta)));
        }
        // the summary goes before the transfers, since it was made to fit beside the transfers but for the rows it says it is of
        if let Some(summary) = summary {
            spans.push(Span::raw(format!("{GAP}{summary}")));
        }
        // the transfers go on in every tab, so they are said in every tab
        if let Some(transfers) = transfers {
            spans.push(Span::styled(format!("{GAP}{transfers}"), Style::default().fg(Color::Cyan)));
        }
        let status_line = Line::from(spans);
        // build the paragraph widget
        let status = Paragraph::new(status_line).block(
            Block::default()
                .borders(Borders::TOP)
                .border_style(Style::default().fg(self.access.accent().unwrap_or(Color::DarkGray))),
        );
        // render the status bar
        frame.render_widget(status, area);
    }
}
