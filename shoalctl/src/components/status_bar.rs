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

use crate::app::Mode;
use crate::guard::Access;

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

    /// Render the status bar to the frame
    ///
    /// Displays the current mode in the bottom left corner, and that the session is read-only if it is.
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the status bar in
    /// * `mode` - The current application mode
    /// * `transfers` - What to say of the downloads, uploads and deletes that are running, if any is
    pub fn render(&self, frame: &mut Frame, area: Rect, mode: Mode, transfers: Option<String>) {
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
        // build the status line
        let mut spans = vec![mode_span];
        if accent.is_none() {
            spans.push(Span::raw(" READ-ONLY"));
        }
        // the transfers go on in every tab, so they are said in every tab
        if let Some(transfers) = transfers {
            spans.push(Span::styled(format!("  {transfers}"), Style::default().fg(Color::Cyan)));
        }
        let status_line = Line::from(spans);
        // build the paragraph widget
        let status = Paragraph::new(status_line).block(
            Block::default()
                .borders(Borders::TOP)
                .border_style(Style::default().fg(accent.unwrap_or(Color::DarkGray))),
        );
        // render the status bar
        frame.render_widget(status, area);
    }
}
