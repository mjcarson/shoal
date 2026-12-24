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

use super::{cut, pad};
use crate::keymap::Action;
use crate::theme::{Role, Theme};

/// What is drawn between two keys of one action
const BETWEEN: &str = " / ";

/// What is drawn between two columns
const APART: &str = " │ ";

/// The columns between an action's keys and what it does
const GAP: usize = 2;

/// The narrowest a column is made so that another has room
const NARROWEST: usize = 30;

/// An action with its keys as they are written
type Bound = (Action, Vec<String>);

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

    /// Render the help overlay to the frame, in as many columns as it takes for every action to have a line
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The full terminal area (overlay positions itself)
    /// * `pressed` - The keys pressed so far, as written
    /// * `next` - The actions that could follow, each with the keys left to press
    /// * `cancel` - What gives up on the keys pressed, set apart under the rest
    /// * `every` - The key that lists every key, named where some of these have no room
    /// * `theme` - What it is drawn in
    #[allow(clippy::too_many_arguments)]
    pub fn render(&self, frame: &mut Frame, area: Rect, pressed: &str, next: &[Bound], cancel: &[Bound], every: Option<&str>, theme: &Theme) {
        // the rows inside the border, but for a blank one and those under it
        let inside = usize::from(area.width.saturating_sub(2));
        let room = usize::from(area.height).saturating_sub(2 + 1 + cancel.len()).max(1);
        let most = ((inside + APART.width()) / (NARROWEST + APART.width())).max(1);
        let columns = next.len().div_ceil(room).clamp(1, most);
        // where they do not all fit, a row is kept to say how many are left out
        let shown = if next.len() > columns * room { columns * (room - 1) } else { next.len() };
        let rows = shown.div_ceil(columns).max(1);
        let columns: Vec<&[Bound]> = next[..shown].chunks(rows).collect();
        // each column is as wide as it asks, unless they would then not all fit
        let share = (inside + APART.width()) / columns.len().max(1);
        let share = share.saturating_sub(APART.width());
        let mut sizes: Vec<(usize, usize)> = columns.iter().map(|column| measured(column)).collect();
        // what gives up on them is under the first column, so its keys have room there
        let under = measured(cancel).0;
        if let Some((keys, width)) = sizes.first_mut() {
            *width += under.saturating_sub(*keys);
            *keys = under.max(*keys);
        }
        let whole: usize = sizes.iter().map(|(_, width)| width + APART.width()).sum();
        let fits = whole <= inside + APART.width();
        let mut lines: Vec<Line> = Vec::new();
        for row in 0..columns.iter().map(|column| column.len()).max().unwrap_or(0) {
            let mut spans = Vec::new();
            for (at, (column, (keys, width))) in columns.iter().zip(&sizes).enumerate() {
                if at > 0 {
                    spans.push(Span::styled(APART, theme.fg(Role::OverlayBorder)));
                }
                let width = if fits { *width } else { share.min(*width) };
                match column.get(row) {
                    Some(bound) => spans.extend(cell(bound, *keys, width, theme)),
                    // the last column may be shorter than the rest
                    None => spans.push(Span::raw(" ".repeat(width))),
                }
            }
            lines.push(Line::from(spans));
        }
        if shown < next.len() {
            let under = every.map(|key| format!(", which {key} lists")).unwrap_or_default();
            lines.push(Line::styled(format!("and {} more{under}", next.len() - shown), theme.fg(Role::Muted)));
        }
        // what gives up on them is set apart from them, and in line with the first column
        let keys = sizes.first().map_or(under, |(keys, _)| *keys);
        if !lines.is_empty() && !cancel.is_empty() {
            lines.push(Line::from(""));
        }
        lines.extend(cancel.iter().map(|bound| Line::from(cell(bound, keys, (keys + GAP + bound.0.description().width()).min(inside), theme).to_vec())));
        // as large as its lines and their border, but never past the terminal's edge
        let width = lines.iter().map(|line| line.width()).max().unwrap_or(0) + 2;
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
            .style(theme.behind(Style::default(), Role::Overlay));
        let paragraph = Paragraph::new(lines)
            .block(block)
            .style(theme.on(Role::Text, Role::Overlay));
        // Clear the area first (important for overlays), then render the widget
        frame.render_widget(Clear, overlay_area);
        frame.render_widget(paragraph, overlay_area);
    }
}

/// The columns the widest keys of some actions take, and those the widest of their lines does
///
/// # Arguments
///
/// * `bound` - The actions
fn measured(bound: &[Bound]) -> (usize, usize) {
    let keys = bound.iter().map(|(_, keys)| keys.join(BETWEEN).width()).max().unwrap_or(0);
    let said = bound.iter().map(|(action, _)| action.description().width()).max().unwrap_or(0);
    (keys, keys + GAP + said)
}

/// Draw an action: its keys, then what it does, cut to a width and padded to it
///
/// # Arguments
///
/// * `bound` - The action and its keys
/// * `widest` - The columns its keys are drawn in
/// * `width` - The columns there are for both
/// * `theme` - What it is drawn in
fn cell((action, keys): &Bound, widest: usize, width: usize, theme: &Theme) -> [Span<'static>; 2] {
    let keys = pad(cut(&keys.join(BETWEEN), false, width), (widest + GAP).min(width), false);
    let said = cut(action.description(), false, width.saturating_sub(widest + GAP));
    let room = width.saturating_sub(keys.width());
    [Span::styled(keys, theme.fg(Role::Keys).add_modifier(Modifier::BOLD)), Span::raw(pad(said, room, false))]
}
