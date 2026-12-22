//! The tab content component for shoalctl
//!
//! This module provides the content area that displays information
//! based on the currently selected tab.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Style},
    text::Line,
    widgets::{Block, Borders, Paragraph},
};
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
        // an answer's rows are drawn as a grid of cells
        if let Some(tab) = selected {
            let (stale, paging) = (tab.error.is_some(), tab.paging());
            // the rows are an earlier query's while they are stale, or while a scan has yet to answer
            let title = match tab.waiting() {
                _ if stale => "Results (stale)".to_owned(),
                Some(waiting) => format!("Results ({waiting})"),
                None => "Results".to_owned(),
            };
            if let Some(grid) = &mut tab.grid {
                grid.draw(frame, area, &title, paging, self.border);
                return;
            }
            self.render_text(frame, area, Some(tab));
            return;
        }
        self.render_text::<S>(frame, area, None);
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
        // say so when these rows answer a query that is no longer the one in the box
        let stale = matches!(selected, Some(tab) if tab.error.is_some() && !tab.content.is_empty());
        let title = if stale { "Results (stale)" } else { "Results" };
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
