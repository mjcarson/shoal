//! What a log tab shows: the latest lines the UI logged, the newest last

use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use unicode_width::UnicodeWidthStr;

use crate::log::LogLines;

/// A window over the log, which follows its newest line until it is scrolled up
#[derive(Debug, Clone)]
pub struct LogView {
    /// The lines, which go on being added to
    lines: LogLines,
    /// The number of the line at the top, or none while the newest is followed
    top: Option<u64>,
}

impl LogView {
    /// A view that follows the newest line
    ///
    /// # Arguments
    ///
    /// * `lines` - The lines to show
    pub fn new(lines: LogLines) -> Self {
        Self { lines, top: None }
    }

    /// Scroll the view, following the newest line again once it is back at the end
    ///
    /// # Arguments
    ///
    /// * `down` - The lines to scroll down by, or up if negative
    /// * `height` - The lines the view has room for
    pub fn scroll(&mut self, down: i16, height: u16) {
        self.top = self.lines.scrolled(self.top, usize::from(height), i64::from(down));
    }

    /// How wide the widest line the view shows is
    ///
    /// # Arguments
    ///
    /// * `height` - The lines the view has room for
    pub fn width(&self, height: u16) -> u16 {
        let shown = self.lines.shown(self.top, usize::from(height));
        let widest = shown.lines.iter().map(|line| line.width()).max().unwrap_or(0);
        u16::try_from(widest).unwrap_or(u16::MAX)
    }

    /// Draw the lines the view has room for
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to draw in
    /// * `border` - The colour of its border
    /// * `scroll_x` - The columns the lines are scrolled right by
    pub fn draw(&self, frame: &mut Frame, area: Rect, border: Color, scroll_x: u16) {
        let shown = self.lines.shown(self.top, usize::from(area.height.saturating_sub(2)));
        // where the whole of it is, and how far the view is from the newest line
        let place = match self.lines.place() {
            Ok(path) => path.display().to_string(),
            Err(why) => format!("no file: {why}"),
        };
        let title = match shown.below {
            0 => format!("Log ({place})"),
            below => format!("Log ({place}, {below} newer below)"),
        };
        let lines: Vec<Line> = match shown.lines.is_empty() {
            true => vec![Line::from("Nothing has been logged yet")],
            false => shown.lines.into_iter().map(Self::line).collect(),
        };
        let log = Paragraph::new(lines)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(title)
                    .border_style(Style::default().fg(border)),
            )
            .style(Style::default().fg(Color::White))
            .scroll((0, scroll_x));
        frame.render_widget(log, area);
    }

    /// Colour a line by its event's level, the second word of it
    ///
    /// # Arguments
    ///
    /// * `line` - The line as it was logged
    fn line(line: String) -> Line<'static> {
        let color = match line.split_whitespace().nth(1) {
            Some("ERROR") => Some(Color::Red),
            Some("WARN") => Some(Color::Yellow),
            _ => None,
        };
        match color {
            Some(color) => Line::from(Span::styled(line, Style::default().fg(color))),
            None => Line::from(line),
        }
    }
}
