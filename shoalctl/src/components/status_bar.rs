//! The status bar component for shoalctl
//!
//! This module provides a status bar at the bottom of the screen that
//! displays the current mode and other status information.

use ratatui::{
    Frame,
    layout::Rect,
    style::Modifier,
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};

use shoal::shared::levels::LatencyLevel;
use std::time::Instant;
use unicode_width::UnicodeWidthStr;

use crate::app::Mode;
use crate::guard::Access;
use crate::link::{Link, Tone};
use crate::theme::{Role, Theme};

/// What stands before each part of the bar after the mode
const GAP: &str = "  ";

/// What stands between two hints
const DOT: &str = " · ";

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

    /// The mode, as its badge says it, and that the session is read-only if it is
    ///
    /// # Arguments
    ///
    /// * `mode` - The current application mode
    fn opening(&self, mode: Mode) -> [&'static str; 2] {
        let badge = match mode {
            Mode::Normal => " NORMAL ",
            Mode::Insert => " INSERT ",
        };
        [badge, if self.access.marked().is_none() { " READ-ONLY" } else { "" }]
    }

    /// What is behind the mode's name: what marks a session that can write, over the mode's own colour
    ///
    /// # Arguments
    ///
    /// * `mode` - The current application mode
    fn badge(&self, mode: Mode) -> Role {
        self.access.marked().unwrap_or(match mode {
            Mode::Normal => Role::NormalMode,
            Mode::Insert => Role::InsertMode,
        })
    }

    /// What the active tab's queries are asked at, each kind's default where it names no level
    /// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    ///
    /// # Arguments
    ///
    /// * `latency` - The active tab's latency level, if it names one
    fn level(latency: Option<LatencyLevel>) -> String {
        format!(" latency: {} ", latency.map_or("default", LatencyLevel::name))
    }

    /// What a latency level is drawn as: critical as what is refused if it is not granted, bulk as what is said beside
    ///
    /// # Arguments
    ///
    /// * `latency` - The active tab's latency level, if it names one
    fn level_role(latency: Option<LatencyLevel>) -> Role {
        match latency {
            Some(LatencyLevel::Critical) => Role::Error,
            Some(LatencyLevel::Bulk) => Role::Muted,
            _ => Role::Text,
        }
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
        let opening: usize = self.opening(mode).iter().map(|said| said.width()).sum::<usize>() + Self::level(latency).width();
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
    /// * `theme` - What it is drawn in
    fn connection(link: &Link, left: usize, theme: &Theme) -> Option<Span<'static>> {
        let (said, tone) = link.said(Instant::now());
        // the longest there is room for, with the gap before it
        let fits = said.into_iter().find(|said| GAP.width() + said.width() <= left)?;
        let style = match tone {
            Tone::Plain => theme.fg(Role::Muted),
            Tone::Lost => theme.fg(Role::Error).add_modifier(Modifier::BOLD),
            Tone::Back => theme.fg(Role::Success),
        };
        let before = left - fits.width();
        Some(Span::styled(format!("{}{fits}", " ".repeat(before)), style))
    }

    /// The rule over the bar, with as many whole hints set into it as there is room for
    ///
    /// The last of them, which lists every key, is kept for as long as any is.
    ///
    /// # Arguments
    ///
    /// * `hints` - The key of each and what it does
    /// * `width` - The columns there are
    /// * `theme` - What it is drawn in
    fn rule(&self, hints: &[(String, &'static str)], width: u16, theme: &Theme) -> Line<'static> {
        let Some((last, rest)) = hints.split_last() else { return Line::default() };
        let taken = |(key, does): &(String, &'static str)| key.width() + 1 + does.width();
        // the rule is seen at either end, with a blank beside it
        let mut room = usize::from(width).saturating_sub(4);
        let Some(left) = room.checked_sub(taken(last)) else { return Line::default() };
        room = left;
        let mut shown = Vec::new();
        for hint in rest {
            // one that is left out leaves out those after it, which matter less
            let Some(left) = room.checked_sub(taken(hint) + DOT.width()) else { break };
            room = left;
            shown.push(hint);
        }
        shown.push(last);
        let border = theme.fg(self.access.marked().unwrap_or(Role::Border));
        let muted = theme.fg(Role::Muted);
        let mut spans = vec![Span::styled("─ ", border)];
        for (at, (key, does)) in shown.into_iter().enumerate() {
            if at > 0 {
                spans.push(Span::styled(DOT, muted));
            }
            spans.push(Span::styled(key.clone(), theme.fg(Role::Keys)));
            spans.push(Span::styled(format!(" {does}"), muted));
        }
        spans.push(Span::raw(" "));
        Line::from(spans)
    }

    /// Render the status bar to the frame
    ///
    /// Displays the keys that matter where the cursor is in the rule over it, the current mode in the bottom left corner, that the session is read-only if it is, and what it is connected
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
    /// * `hints` - The keys that matter where the cursor is and what each does, the one that lists every key last
    /// * `theme` - What it is drawn in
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
        hints: &[(String, &'static str)],
        theme: &Theme,
    ) {
        // build the status line
        let [badge, read_only] = self.opening(mode);
        let mut spans = vec![Span::styled(badge, theme.on(Role::OnBadge, self.badge(mode)).add_modifier(Modifier::BOLD))];
        if !read_only.is_empty() {
            spans.push(Span::raw(read_only));
        }
        // the level the tab's queries ask for, each kind's default when it names none
        spans.push(Span::styled(Self::level(latency), theme.fg(Self::level_role(latency))));
        // how every statement is read is said beside the mode, since it holds in every tab
        if let Some(set) = set {
            spans.push(Span::styled(format!("{GAP}{set}"), theme.fg(Role::Setting)));
        }
        // the summary goes before the transfers, since it was made to fit beside the transfers but for the rows it says it is of
        if let Some(summary) = summary {
            spans.push(Span::raw(format!("{GAP}{summary}")));
        }
        // the transfers go on in every tab, so they are said in every tab
        if let Some(transfers) = transfers {
            spans.push(Span::styled(format!("{GAP}{transfers}"), theme.fg(Role::Transfer)));
        }
        // the connection holds in every tab too, and has what room the rest leave
        let taken: usize = spans.iter().map(Span::width).sum();
        spans.extend(Self::connection(link, usize::from(area.width).saturating_sub(taken), theme));
        let status_line = Line::from(spans);
        // build the paragraph widget
        let status = Paragraph::new(status_line).block(
            Block::default()
                .borders(Borders::TOP)
                .title(self.rule(hints, area.width, theme))
                .border_style(theme.fg(self.access.marked().unwrap_or(Role::Border))),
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
        let draw = |frame: &mut Frame| bar.render(frame, frame.area(), Mode::Normal, None, None, summary, None, link, &[], &Theme::default());
        terminal.draw(draw).expect("it draws");
        (0..width).map(|x| terminal.backend().buffer()[(x, 1)].symbol()).collect()
    }

    /// As many whole hints as fit are set into the rule, the most important first, and the one that lists every key goes last
    #[test]
    fn hints_that_do_not_fit_are_left_out_whole() {
        let hints = [("enter".to_owned(), "run"), ("esc".to_owned(), "leave"), ("f1".to_owned(), "keys")];
        let rule = |width: u16| {
            let mut terminal = Terminal::new(TestBackend::new(width, 2)).expect("a terminal in memory");
            let (bar, link) = (StatusBar::new(Access::default()), Link::new(None, 0));
            let draw = |frame: &mut Frame| bar.render(frame, frame.area(), Mode::Normal, None, None, None, None, &link, &hints, &Theme::default());
            terminal.draw(draw).expect("it draws");
            (0..width).map(|x| terminal.backend().buffer()[(x, 0)].symbol()).collect::<String>()
        };
        // to the column each fits in, and one less
        assert_eq!(rule(35), "─ enter run · esc leave · f1 keys ─");
        assert_eq!(rule(34), format!("─ enter run · f1 keys {}", "─".repeat(12)));
        assert_eq!(rule(23), "─ enter run · f1 keys ─");
        assert_eq!(rule(22), format!("─ f1 keys {}", "─".repeat(12)));
        assert_eq!(rule(11), "─ f1 keys ─");
        assert_eq!(rule(10), "─".repeat(10));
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
        // to the column each fits in, and one less, past the mode and the tab's latency level (F173)
        let opening_text = format!(" NORMAL {}  ", StatusBar::level(None));
        let opening = opening_text.len();
        let fits = |said: &str| u16::try_from(opening + said.len()).unwrap();
        let shorter = whole.strip_suffix("  schema 3fa9c1d2").unwrap();
        let shortest = shorter.strip_suffix("  wire 29").unwrap();
        assert!(bar(fits(whole), None, &link).ends_with(whole));
        assert!(bar(fits(whole) - 1, None, &link).ends_with(shorter));
        assert!(bar(fits(shorter) - 1, None, &link).ends_with(shortest));
        assert_eq!(bar(fits(shortest), None, &link), format!("{opening_text}{shortest}"));
        assert_eq!(bar(u16::try_from(opening + 2).unwrap(), None, &link), format!("{opening_text}  "));
        // a selection's summary comes first while the node is there, and leaves room to say that it is not
        let summary = "3 rows · sum 6";
        assert_eq!(StatusBar::kept_for(&link), 0);
        assert_eq!(bar(48, Some(summary), &link).trim_end(), format!("{opening_text}{summary}"));
        link.change(Change::Lost { since: Instant::now(), why: Some("connection refused".to_owned()) }, Instant::now());
        assert_eq!(StatusBar::kept_for(&link), "  lost 0s ago".len());
        assert!(bar(120, None, &link).ends_with("  10.0.0.1:12000 lost 0s ago, redialling: connection refused"));
        assert!(bar(58, Some(summary), &link).ends_with("  lost 0s ago"));
    }
}
