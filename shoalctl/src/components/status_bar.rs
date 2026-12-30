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
use std::time::Instant;
use unicode_width::UnicodeWidthStr;

use crate::app::Mode;
use crate::guard::Access;
use crate::link::{Link, Tone};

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
    /// * `set` - What will be said of how the session is set, if anything
    /// * `transfers` - What will be said of the transfers, if anything
    pub fn room(
        &self,
        width: u16,
        mode: Mode,
        latency: Option<LatencyLevel>,
        set: Option<&str>,
        transfers: Option<&str>,
    ) -> usize {
        // each part is set apart from the one before it by the gap it is drawn after
        let said: usize = [set, transfers].into_iter().flatten().map(|said| GAP.width() + said.width()).sum();
        let opening: usize = self.opening(mode, latency).iter().map(Span::width).sum();
        usize::from(width).saturating_sub(opening + GAP.width() + said)
    }

    /// The columns kept from a selection's summary for the connection, which are none while it is well
    ///
    /// # Arguments
    ///
    /// * `link` - What the session is connected to
    #[must_use]
    pub fn kept_for(link: &Link) -> usize {
        let (said, tone) = link.said(Instant::now());
        match (tone, said.last()) {
            // that the node is gone matters more than what the rows it sent come to
            (Tone::Lost | Tone::Back, Some(least)) => GAP.width() + least.width(),
            _ => 0,
        }
    }

    /// What to say of the connection in the columns that are left, set against their right end
    ///
    /// # Arguments
    ///
    /// * `link` - What the session is connected to
    /// * `left` - The columns
    fn connection(link: &Link, left: usize) -> Option<Span<'static>> {
        let (said, tone) = link.said(Instant::now());
        // the longest there is room for, with the gap before it
        let fits = said.into_iter().find(|said| GAP.width() + said.width() <= left)?;
        let style = match tone {
            Tone::Plain => Style::default().fg(Color::DarkGray),
            Tone::Lost => Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
            Tone::Back => Style::default().fg(Color::Green),
        };
        let before = left - fits.width();
        Some(Span::styled(format!("{}{fits}", " ".repeat(before)), style))
    }

    /// Render the status bar to the frame
    ///
    /// Displays the current mode in the bottom left corner, that the session is read-only if it is, and what it is connected
    /// to in the bottom right one.
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the status bar in
    /// * `mode` - The current application mode
    /// * `latency` - The active tab's latency level, if it names one
    ///   ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    /// * `set` - How the session's statements are read, where any of it was set
    /// * `summary` - What the selected rows of the active tab come to, if any are
    /// * `transfers` - What to say of the downloads, uploads, deletes and exports that are running, if any is
    /// * `link` - What the session is connected to
    #[allow(clippy::too_many_arguments)]
    pub fn render(
        &self,
        frame: &mut Frame,
        area: Rect,
        mode: Mode,
        latency: Option<LatencyLevel>,
        set: Option<String>,
        summary: Option<String>,
        transfers: Option<String>,
        link: &Link,
    ) {
        // build the status line
        let mut spans = self.opening(mode, latency);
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
        // the connection holds in every tab too, and has what room the rest leave
        let taken: usize = spans.iter().map(Span::width).sum();
        spans.extend(Self::connection(link, usize::from(area.width).saturating_sub(taken)));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::link::{Change, Wire};
    use ratatui::{Terminal, backend::TestBackend};
    use shoal::client::LinkFacts;

    /// The bar's line at a width
    ///
    /// # Arguments
    ///
    /// * `width` - The width
    /// * `summary` - What is selected comes to
    /// * `link` - What the session is connected to
    fn bar(width: u16, summary: Option<&str>, link: &Link) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, 2)).expect("a terminal in memory");
        let bar = StatusBar::new(Access::default());
        let summary = summary.map(str::to_owned);
        let draw = |frame: &mut Frame| bar.render(frame, frame.area(), Mode::Normal, None, None, summary, None, link);
        terminal.draw(draw).expect("it draws");
        (0..width).map(|x| terminal.backend().buffer()[(x, 1)].symbol()).collect()
    }

    /// The node, the principal and TLS are at the right end, the schema and then the wire left out as it narrows, and what
    /// else the bar says is never drawn over
    #[test]
    fn the_connection_is_named_at_the_right_end() {
        let facts = LinkFacts {
            addr: "10.0.0.1:12000".parse().expect("an address"),
            principal: Some("admin".to_owned()),
            encrypted: true,
        };
        let mut link = Link::new(Some(facts), 0x3fa9_c1d2_0000_0001);
        link.change(Change::Wire(Wire::Active(29)), Instant::now());
        let whole = "10.0.0.1:12000 as admin  TLS  wire 29  schema 3fa9c1d2";
        let line = bar(120, None, &link);
        assert!(line.starts_with(" NORMAL ") && line.ends_with(&format!("  {whole}")), "{line}");
        // to the column each fits in, and one less
        let opening = " NORMAL   ".len();
        let fits = |said: &str| u16::try_from(opening + said.len()).unwrap();
        let shorter = whole.strip_suffix("  schema 3fa9c1d2").unwrap();
        let shortest = shorter.strip_suffix("  wire 29").unwrap();
        assert!(bar(fits(whole), None, &link).ends_with(whole));
        assert!(bar(fits(whole) - 1, None, &link).ends_with(shorter));
        assert!(bar(fits(shorter) - 1, None, &link).ends_with(shortest));
        assert_eq!(bar(fits(shortest), None, &link), format!(" NORMAL   {shortest}"));
        assert_eq!(bar(12, None, &link), " NORMAL     ");
        // a selection's summary comes first while the node is there, and leaves room to say that it is not
        let summary = "3 rows · sum 6";
        assert_eq!(StatusBar::kept_for(&link), 0);
        assert_eq!(bar(30, Some(summary), &link).trim_end(), format!(" NORMAL   {summary}"));
        link.change(Change::Lost { since: Instant::now(), why: Some("connection refused".to_owned()) }, Instant::now());
        assert_eq!(StatusBar::kept_for(&link), "  lost 0s ago".len());
        assert!(bar(120, None, &link).ends_with("  10.0.0.1:12000 lost 0s ago, redialling: connection refused"));
        assert!(bar(40, Some(summary), &link).ends_with("  lost 0s ago"));
    }
}
