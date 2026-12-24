//! The help overlay component for shoalctl
//!
//! This module provides a floating window that lists the keys that could be pressed next, drawn from the
//! keymap while a binding of more than one key waits for the rest.

use ratatui::{
    Frame,
    layout::{Alignment, Rect},
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use unicode_width::UnicodeWidthStr;

use crate::keymap::Action;
use crate::theme::{Role, Theme};

/// What is drawn between two keys of one action
const BETWEEN: &str = " / ";

/// The help overlay component
///
/// Displays a floating window in the bottom right corner listing actions beside their keys.
pub struct HelpOverlay;

impl HelpOverlay {
    /// Create a new help overlay component
    ///
    /// # Returns
    ///
    /// A new HelpOverlay instance
    pub fn new() -> Self {
        Self
    }

    /// Render the help overlay to the frame
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The full terminal area (overlay positions itself)
    /// * `pressed` - The keys pressed so far, as written
    /// * `sections` - The actions to list with their keys, a blank line between two sections
    /// * `theme` - What it is drawn in
    pub fn render(&self, frame: &mut Frame, area: Rect, pressed: &str, sections: &[&[(Action, Vec<String>)]], theme: &Theme) {
        // every description starts in one column, past the widest keys
        let widest = sections
            .iter()
            .flat_map(|section| section.iter())
            .map(|(_, keys)| keys.join(BETWEEN).width())
            .max()
            .unwrap_or(0);
        let mut lines: Vec<Line> = Vec::new();
        for section in sections.iter().filter(|section| !section.is_empty()) {
            // set this section apart from the one above it
            if !lines.is_empty() {
                lines.push(Line::from(""));
            }
            for (action, keys) in section.iter() {
                let keys = keys.join(BETWEEN);
                let gap = " ".repeat(widest - keys.width() + 2);
                let style = theme.fg(Role::Keys).add_modifier(Modifier::BOLD);
                lines.push(Line::from(vec![
                    Span::styled(keys, style),
                    Span::raw(gap),
                    Span::raw(action.description()),
                ]));
            }
        }
        // as large as its lines and their border, but never past the terminal's edge
        let width = lines.iter().map(Line::width).max().unwrap_or(0) + 2;
        let width = u16::try_from(width).unwrap_or(u16::MAX).min(area.width);
        let height = u16::try_from(lines.len() + 2).unwrap_or(u16::MAX).min(area.height);
        // sit in the bottom right corner with some padding, where there is room for it
        let x = area.x + (area.width - width).saturating_sub(2);
        let y = area.y + (area.height - height).saturating_sub(2);
        let overlay_area = Rect::new(x, y, width, height);
        // Create the overlay block with medium dark gray background
        let block = Block::default()
            .title(format!(" {pressed} "))
            .title_alignment(Alignment::Center)
            .borders(Borders::ALL)
            .border_style(theme.fg(Role::OverlayBorder))
            .style(Style::default().bg(theme.colour(Role::Overlay)));
        let paragraph = Paragraph::new(lines)
            .block(block)
            .style(theme.on(Role::Text, Role::Overlay));
        // Clear the area first (important for overlays), then render the widget
        frame.render_widget(Clear, overlay_area);
        frame.render_widget(paragraph, overlay_area);
    }
}
