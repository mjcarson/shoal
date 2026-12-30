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

    /// The mode, that the session is read-only if it is, and the active tab's latency level
    ///
    /// # Arguments
    ///
    /// * `mode` - The current application mode
    /// * `latency` - The active tab's latency level, if it names one
    ///   ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    fn opening(&self, mode: Mode, latency: Option<LatencyLevel>) -> Vec<Span<'static>> {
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
        // the level the tab's queries ask for, each kind's default when it names none
        let level_span = Span::styled(
            format!(" latency: {} ", latency.map_or("default", LatencyLevel::name)),
            Style::default().fg(match latency {
                Some(LatencyLevel::Critical) => Color::Red,
                Some(LatencyLevel::Bulk) => Color::DarkGray,
                _ => Color::Gray,
            }),
        );
        let mut spans = vec![mode_span];
        if accent.is_none() {
            spans.push(Span::raw(" READ-ONLY"));
        }
        spans.push(level_span);
        spans
    }

    /// The columns a selection's summary has beside the mode and the transfers
    ///
    /// # Arguments
    ///
    /// * `width` - The width of the status bar
    /// * `mode` - The current application mode
    /// * `latency` - The active tab's latency level, if it names one
    /// * `transfers` - What will be said of the transfers, if anything
    pub fn room(&self, width: u16, mode: Mode, latency: Option<LatencyLevel>, transfers: Option<&str>) -> usize {
        // each part is set apart from the one before it by the gap it is drawn after
        let said = transfers.map_or(0, |transfers| GAP.width() + transfers.width());
        let opening: usize = self.opening(mode, latency).iter().map(Span::width).sum();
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
    /// * `latency` - The active tab's latency level, if it names one
    ///   ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    /// * `summary` - What the selected rows of the active tab come to, if any are
    /// * `transfers` - What to say of the downloads, uploads and deletes that are running, if any is
    pub fn render(
        &self,
        frame: &mut Frame,
        area: Rect,
        mode: Mode,
        latency: Option<LatencyLevel>,
        summary: Option<String>,
        transfers: Option<String>,
    ) {
        // build the status line
        let mut spans = self.opening(mode, latency);
        // the summary goes first, since it was made to fit beside the transfers but for the rows it says it is of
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
