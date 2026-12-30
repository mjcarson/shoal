//! The objects about to be deleted from a bucket, as they are previewed

use ratatui::{
    Frame,
    layout::Rect,
    text::Line,
    widgets::{Block, Borders, Paragraph},
};
use shoaladm::wizard::view::human_bytes;
use std::sync::Arc;

use super::browser::{counted, cut_start};
use super::download::Picked;
use super::grid::{cut};
use super::upload::named;
use crate::guard::{self, Access, Refused, Step, WriteKind};
use crate::theme::{Role, Theme};

/// How many of the directories that go whole are named
const NAMED: usize = 3;

/// The keys a delete's preview names, as their keymap writes them
#[derive(Debug, Clone, Default)]
pub struct DeleteKeys {
    /// The key that deletes what is previewed
    pub send: Option<String>,
    /// The key that forgets it
    pub forget: Option<String>,
}

/// The objects about to be deleted, none of which is until they are entered again
#[derive(Debug, Clone)]
pub struct DeletePreview {
    /// What is deleted, held by the write guard. It may be a million paths, so it is shared rather than copied
    held: Option<Arc<Picked>>,
    /// What that is, the bucket's name first, as it is shown
    target: String,
    /// The keys this names
    keys: DeleteKeys,
    /// The first object drawn
    top: usize,
}

impl DeletePreview {
    /// Preview some objects, or refuse to where the session may not write
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    /// * `picked` - The objects
    /// * `target` - What they are, as it is shown
    /// * `keys` - The keys to name
    pub(super) fn new(access: &Access, picked: Picked, target: String, keys: DeleteKeys) -> Result<Self, Refused> {
        let mut held = None;
        guard::enter(access, WriteKind::DeleteObject, &mut held, Arc::new(picked))?;
        Ok(DeletePreview { held, target, keys, top: 0 })
    }

    /// Enter the objects again, handing them back to be deleted with what they are
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub(super) fn enter(&mut self, access: &Access) -> Result<Option<(Picked, String)>, Refused> {
        let Some(picked) = self.held.clone() else { return Ok(None) };
        match guard::enter(access, WriteKind::DeleteObject, &mut self.held, picked)? {
            Step::Send(picked) => Ok(Some((Arc::unwrap_or_clone(picked), self.target.clone()))),
            Step::Previewed => Ok(None),
        }
    }

    /// Move over the objects, held to the last as they are drawn
    ///
    /// # Arguments
    ///
    /// * `down` - How many to move down by, or up if negative
    pub(super) fn scroll(&mut self, down: isize) {
        self.top = self.top.saturating_add_signed(down);
    }

    /// What is said of the delete over its objects
    ///
    /// # Arguments
    ///
    /// * `picked` - What is deleted
    /// * `width` - The width of each line
    /// * `theme` - What it is drawn in
    fn said(&self, picked: &Picked, width: usize, theme: &Theme) -> Vec<Line<'static>> {
        let so_far = if picked.pages() { " read so far" } else { "" };
        let totals = format!("{}, {}{so_far}, of ", counted(picked.objects.len() as u64), human_bytes(picked.bytes()));
        let target = cut_start(&self.target, width.saturating_sub(totals.chars().count()));
        let mut lines = vec![
            Line::from(format!(
                "--- preview: {} deletes, {} forgets ---",
                named(self.keys.send.as_ref(), "send_previewed"),
                named(self.keys.forget.as_ref(), "forget_preview")
            )),
            Line::from(totals + &target),
        ];
        // more goes than is named under this, so it is said which
        if picked.pages() {
            let warn = theme.fg(Role::Warning);
            let more = match picked.directories.len().saturating_sub(NAMED) {
                0 => String::new(),
                more => format!(" and {more} more"),
            };
            let directories = picked.directories.iter().take(NAMED).map(|path| cut_start(path, width / 4));
            let directories = directories.collect::<Vec<_>>().join(", ");
            for said in [
                "the listing is incomplete, so there may be objects that are not named here".to_owned(),
                format!("everything under {directories}{more} is deleted, those among it"),
            ] {
                lines.push(Line::styled(cut(&said, false, width), warn));
            }
        }
        let said = "whatever is at a path by then is deleted, and nothing brings it back";
        lines.push(Line::styled(cut(said, false, width), theme.fg(Role::Muted)));
        lines.push(Line::default());
        lines
    }

    /// Draw what is about to be deleted: what is said of it, then each path and its bytes
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, border: Role, theme: &Theme) {
        let Some(picked) = &self.held else { return };
        let width = usize::from(area.width.saturating_sub(2));
        let mut lines = self.said(picked, width, theme);
        // the objects take what is left of the pane, and those out of sight are not formatted
        let height = usize::from(area.height.saturating_sub(2)).saturating_sub(lines.len());
        self.top = self.top.min(picked.objects.len().saturating_sub(height));
        for object in picked.objects.iter().skip(self.top).take(height) {
            let size = format!("{:>10}  ", human_bytes(object.size));
            let path = cut_start(&object.path, width.saturating_sub(size.chars().count()));
            lines.push(Line::from(size + &path));
        }
        let last = (self.top + height).min(picked.objects.len());
        let title = format!("Delete ({} to {last} of {})", (self.top + 1).min(last), picked.objects.len());
        let block = Block::default().borders(Borders::ALL).title(title).border_style(theme.fg(border));
        frame.render_widget(Paragraph::new(lines).style(theme.fg(Role::Text)).block(block), area);
    }
}
