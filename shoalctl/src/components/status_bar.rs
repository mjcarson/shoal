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

use shoal::shared::levels::LatencyLevel;

use crate::app::Mode;

/// The status bar component
///
/// Displays the current mode and other status information at the bottom
/// of the screen.
pub struct StatusBar;

impl StatusBar {
    /// Create a new status bar component
    ///
    /// # Returns
    ///
    /// A new StatusBar instance
    pub fn new() -> Self {
        Self
    }

    /// Render the status bar to the frame
    ///
    /// Displays the current mode in the bottom left corner.
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the status bar in
    /// * `mode` - The current application mode
    /// * `latency` - The active tab's latency level, if it names one
    ///   ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    pub fn render(&self, frame: &mut Frame, area: Rect, mode: Mode, latency: Option<LatencyLevel>) {
        // determine the mode text and color
        let (mode_text, mode_color) = match mode {
            Mode::Normal => ("NORMAL", Color::Blue),
            Mode::Insert => ("INSERT", Color::Green),
        };
        // build the mode indicator span with styling
        let mode_span = Span::styled(
            format!(" {} ", mode_text),
            Style::default()
                .fg(Color::Black)
                .bg(mode_color)
                .add_modifier(Modifier::BOLD),
        );
        // the level the tab's queries ask for, each kind's default when it names none
        let level_span = Span::styled(
            format!(" latency: {} ", latency.map_or("default", LatencyLevel::name)),
            Style::default().fg(match latency {
                Some(LatencyLevel::Critical) => Color::Red,
                Some(LatencyLevel::Bulk) => Color::DarkGray,
                _ => Color::Gray,
            }),
        );
        // build the status line
        let status_line = Line::from(vec![mode_span, level_span]);
        // build the paragraph widget
        let status = Paragraph::new(status_line).block(
            Block::default()
                .borders(Borders::TOP)
                .border_style(Style::default().fg(Color::DarkGray)),
        );
        // render the status bar
        frame.render_widget(status, area);
    }
}
