//! The tab content component for shoalctl
//!
//! This module provides the content area that displays information
//! based on the currently selected tab.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Style},
    text::Line,
    widgets::{Block, Borders, Paragraph, Wrap},
};
use shoal::shared::queries::parser::ParsedWrite;
use shoal::traits::QuerySupport;

use super::Tab;

/// The content area component
///
/// Displays content based on the currently selected tab.
#[derive(Debug, Clone)]
pub struct TabContent {
    /// The colour of the pane's border
    border: Color,
}

impl TabContent {
    /// Create a new tab content component
    ///
    /// # Returns
    ///
    /// A new TabContent instance
    pub fn new() -> Self {
        Self {
            border: Color::Cyan,
        }
    }

    /// Give the pane's border a colour of its own, as a session that can write does
    ///
    /// # Arguments
    ///
    /// * `border` - The colour
    #[must_use]
    pub fn bordered(mut self, border: Color) -> Self {
        self.border = border;
        self
    }

    /// Render the content area to the frame
    ///
    /// Displays the content of the currently selected tab.
    /// Shows a placeholder message if no tab is selected or content is empty.
    ///
    /// Rows are left where they are when a query fails, since the query being fixed is usually
    /// the one that produced them and comparing the two is the point. What they must not do is
    /// go on claiming to answer the query in the box, so the pane says they are stale instead.
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the content in
    /// * `selected` - The currently selected tab, or None if no tabs exist
    pub fn render<S: QuerySupport + Send + Sync>(
        &self,
        frame: &mut Frame,
        area: Rect,
        selected: Option<&mut Tab<S>>,
    ) {
        if let Some(tab) = selected {
            // a log tab shows neither rows nor text of its own
            if let Some(log) = &tab.log {
                log.draw(frame, area, self.border, tab.scroll_x);
                return;
            }
            // a previewed write is drawn over whatever is shown, which comes back once it is sent or forgotten
            if let Some(write) = &tab.preview {
                self.render_preview(frame, area, write);
                return;
            }
            // the title says whose the rows are, and what the tab is waiting for
            let (title, paging) = (tab.title(), tab.paging());
            // an answer's rows are drawn as a grid of cells
            if let Some(grid) = &mut tab.grid {
                grid.draw(frame, area, &title, paging, self.border);
                return;
            }
            self.render_text(frame, area, Some(tab));
            return;
        }
        self.render_text::<S>(frame, area, None);
    }

    /// Draw a write about to be sent, as the statement it parsed to
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the content in
    /// * `write` - The write
    fn render_preview(&self, frame: &mut Frame, area: Rect, write: &ParsedWrite) {
        // the keys go first, so a long statement never pushes them out of the pane
        let mut lines = vec![Line::from("--- preview: Enter submits, Esc forgets ---"), Line::default()];
        // say what becomes of a row an insert finds already there
        if let ParsedWrite::Insert(insert) = write {
            let table = &insert.table.name;
            let said = if insert.if_absent {
                format!("refused if a row of {table} already has this key")
            } else {
                format!("a row of {table} with the same key is replaced, unless IF NOT EXISTS ends the statement")
            };
            lines.extend([Line::from(said), Line::default()]);
        }
        // a string in the statement may hold lines of its own
        lines.extend(write.to_string().lines().map(|line| Line::from(line.to_owned())));
        let content = Paragraph::new(lines)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title("Preview")
                    .border_style(Style::default().fg(self.border)),
            )
            .style(Style::default().fg(Color::White))
            .wrap(Wrap { trim: false });
        // render the content widget
        frame.render_widget(content, area);
    }

    /// Draw a tab's text, or a placeholder where it has none
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the content in
    /// * `selected` - The currently selected tab, or None if no tabs exist
    fn render_text<S: QuerySupport + Send + Sync>(&self, frame: &mut Frame, area: Rect, selected: Option<&Tab<S>>) {
        // get the content and scroll offsets
        let (text, scroll_y, scroll_x) = match selected {
            Some(tab) if !tab.content.is_empty() => {
                (tab.content.as_str(), tab.scroll_y, tab.scroll_x)
            }
            Some(_) => ("Enter a query and press Enter to see results", 0, 0),
            None => ("No tab selected", 0, 0),
        };
        // say whose this is, and what the tab is waiting for; a tab showing nothing has nothing to be stale
        let title = match selected {
            Some(tab) if !tab.content.is_empty() => tab.title(),
            _ => "Results".to_owned(),
        };
        // only the lines the pane shows, inside its border: so a line past any count is reached, and no line
        // past those is laid out each frame (item 480)
        let shown = usize::from(area.height.saturating_sub(2));
        let window: Vec<Line> = text.lines().skip(scroll_y).take(shown).map(Line::from).collect();
        // build a paragraph with the tab's content
        let content = Paragraph::new(window)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(title)
                    .border_style(Style::default().fg(self.border)),
            )
            .style(Style::default().fg(Color::White))
            .scroll((0, scroll_x));
        // render the content widget
        frame.render_widget(content, area);
    }
}
