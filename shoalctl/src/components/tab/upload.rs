//! What is to be uploaded into a bucket: the path it is at as that is typed, and its files as they are previewed

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::Line,
    widgets::{Block, Borders, Paragraph},
};
use shoaladm::wizard::view::human_bytes;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use uuid::Uuid;

use super::browser::cut_start;
use super::grid::{cut, draw_typed};
use super::typed::TypedText;
use crate::guard::{self, Access, Refused, Step, WriteKind};
use crate::keymap::Action;
use crate::theme::{Role, Theme};
use crate::uploads::{CHUNK, Gathered, Upload};

/// A count of files as it is drawn
///
/// # Arguments
///
/// * `files` - How many there are
fn counted(files: usize) -> String {
    match files {
        1 => "1 file".to_owned(),
        files => format!("{files} files"),
    }
}

/// The keys an upload's prompt and its preview name, as their keymap writes them
#[derive(Debug, Clone, Default)]
pub struct UploadKeys {
    /// The key that has the files of the path previewed
    pub start: Option<String>,
    /// The key that puts the prompt away
    pub close: Option<String>,
    /// The key that has objects that differ replaced, or not, while the path is typed
    pub replace: Option<String>,
    /// The key that sends what is previewed
    pub send: Option<String>,
    /// The key that forgets it
    pub forget: Option<String>,
    /// The key that has objects that differ replaced, or not, over the preview
    pub replace_previewed: Option<String>,
}

/// A key as it is named, or its action where it has none
///
/// # Arguments
///
/// * `key` - The key
/// * `action` - The action's name
pub(super) fn named(key: Option<&String>, action: &str) -> String {
    key.cloned().unwrap_or_else(|| action.to_owned())
}

/// The files of a path being looked for, which stops once nobody holds this
#[derive(Debug)]
struct Gathering {
    /// What it was asked for under, which tells it from one no longer waited for
    sent: Uuid,
    /// Set to stop it
    stop: Arc<AtomicBool>,
}

impl Drop for Gathering {
    /// Stop looking, since nobody waits for what would be found
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// The path of what is to be uploaded, being typed
#[derive(Debug, Clone)]
pub struct UploadPrompt {
    /// Where it goes, the bucket's name first
    target: String,
    /// The path
    typed: TypedText,
    /// Whether an object that is there already and differs is replaced
    replace: bool,
    /// Why the path was refused, until it is changed
    problem: Option<String>,
    /// Its files, while they are looked for
    gathering: Option<Arc<Gathering>>,
    /// The keys this names
    keys: UploadKeys,
}

impl UploadPrompt {
    /// Ask what is to be uploaded
    ///
    /// # Arguments
    ///
    /// * `target` - Where it goes, as it is shown
    /// * `typed` - The path to start from
    /// * `keys` - The keys to name
    #[must_use]
    pub fn new(target: String, typed: String, keys: UploadKeys) -> Self {
        UploadPrompt { target, typed: TypedText::new(typed), replace: false, problem: None, gathering: None, keys }
    }

    /// Type a character of the path
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        self.changed();
        self.typed.type_char(c);
    }

    /// Forget what was said or is being looked for of the path, which is another now
    fn changed(&mut self) {
        self.problem = None;
        self.gathering = None;
    }

    /// Do what an action does to the prompt, returning whether it does anything to it
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
        if action == Action::ToggleReplace {
            self.replace = !self.replace;
            // what is being looked for was to be without it
            self.gathering = None;
            return true;
        }
        let Some(changed) = self.typed.edit(action) else {
            return false;
        };
        if changed {
            self.changed();
        }
        true
    }

    /// Start looking for the files of the path, returning the path, whether objects are replaced, what to answer under and
    /// what is set once nobody waits, or nothing if they are being looked for already
    pub(crate) fn gather(&mut self) -> Option<(String, bool, Uuid, Arc<AtomicBool>)> {
        if self.gathering.is_some() {
            return None;
        }
        self.problem = None;
        let (sent, stop) = (Uuid::new_v4(), Arc::new(AtomicBool::new(false)));
        self.gathering = Some(Arc::new(Gathering { sent, stop: stop.clone() }));
        Some((self.typed.text().to_owned(), self.replace, sent, stop))
    }

    /// Take the end of a look for the path's files, returning whether it is the one waited for
    ///
    /// # Arguments
    ///
    /// * `sent` - What it was asked for under
    pub(super) fn gathered(&mut self, sent: Uuid) -> bool {
        let waited = self.gathering.as_ref().is_some_and(|gathering| gathering.sent == sent);
        if waited {
            self.gathering = None;
        }
        waited
    }

    /// Say why the path is no good
    ///
    /// # Arguments
    ///
    /// * `why` - Why
    pub(super) fn refuse(&mut self, why: String) {
        self.problem = Some(why);
    }

    /// Where it goes, as it is shown
    pub(super) fn target(&self) -> &str {
        &self.target
    }

    /// The keys this names
    pub(super) fn keys(&self) -> &UploadKeys {
        &self.keys
    }

    /// Draw the prompt: where it goes, the path, and what becomes of the objects that are there
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `theme` - What it is drawn in
    pub(super) fn draw(&self, frame: &mut Frame, area: Rect, theme: &Theme) {
        let width = usize::from(area.width.saturating_sub(2));
        let replace = named(self.keys.replace.as_ref(), "toggle_replace");
        let there = match self.replace {
            true => format!("an object there that differs is replaced, {replace} refuses it"),
            false => format!("an object there is skipped if it is the same and refused if not, {replace} replaces it"),
        };
        let (last, style) = match (&self.problem, &self.gathering) {
            (Some(problem), _) => (problem.clone(), theme.fg(Role::Error)),
            (None, Some(_)) => ("looking for its files...".to_owned(), theme.fg(Role::Warning)),
            (None, None) => (
                format!(
                    "a file or a directory; {} previews, {} closes",
                    named(self.keys.start.as_ref(), "start_upload"),
                    named(self.keys.close.as_ref(), "close_upload")
                ),
                theme.fg(Role::Muted),
            ),
        };
        let lines = vec![
            Line::from(draw_typed(self.typed.text(), self.typed.cursor(), width, Role::Typed, theme)),
            Line::styled(cut(&there, false, width), theme.fg(Role::Muted)),
            Line::styled(cut(&last, false, width), style),
        ];
        let title = format!("Upload to {}, from", cut_start(&self.target, width.saturating_sub(16)));
        let block = Block::default()
            .borders(Borders::ALL)
            .title(Line::styled(title, Style::default().add_modifier(Modifier::BOLD)))
            .border_style(theme.fg(Role::Typed));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}

/// The files about to be uploaded, which nothing is sent of until they are entered again
#[derive(Debug, Clone)]
pub struct UploadPreview {
    /// The upload, held by the write guard
    held: Option<Upload>,
    /// Where it goes, as it is shown
    target: String,
    /// Which of its files are to go where the tree has an object
    there: HashSet<usize>,
    /// Whether the tree had yet to be read whole, so there may be more of those
    incomplete: bool,
    /// How many entries of its directories were left out
    left_out: u64,
    /// The keys this names
    keys: UploadKeys,
    /// The first file drawn
    top: usize,
}

impl UploadPreview {
    /// Preview some files, or refuse to where the session may not write
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    /// * `gathered` - The files
    /// * `target` - Where they go, as it is shown
    /// * `there` - Which of them are to go where the tree has an object
    /// * `incomplete` - Whether the tree had yet to be read whole
    /// * `keys` - The keys to name
    pub(super) fn new(
        access: &Access,
        gathered: Gathered,
        target: String,
        there: HashSet<usize>,
        incomplete: bool,
        keys: UploadKeys,
    ) -> Result<Self, Refused> {
        let Gathered { upload, left_out } = gathered;
        let mut held = None;
        guard::enter(access, WriteKind::Upload, &mut held, upload)?;
        Ok(UploadPreview { held, target, there, incomplete, left_out, keys, top: 0 })
    }

    /// Enter the files again, handing them back to be sent with where they go
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub(super) fn enter(&mut self, access: &Access) -> Result<Option<(Upload, String)>, Refused> {
        let Some(upload) = self.held.clone() else { return Ok(None) };
        match guard::enter(access, WriteKind::Upload, &mut self.held, upload)? {
            Step::Send(upload) => Ok(Some((upload, self.target.clone()))),
            Step::Previewed => Ok(None),
        }
    }

    /// Have objects that differ replaced, or not, which is another write and so previewed again
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub(super) fn toggle_replace(&mut self, access: &Access) -> Result<(), Refused> {
        if let Some(mut upload) = self.held.clone() {
            upload.replace = !upload.replace;
            guard::enter(access, WriteKind::Upload, &mut self.held, upload)?;
        }
        Ok(())
    }

    /// Move over the files, held to the last as they are drawn
    ///
    /// # Arguments
    ///
    /// * `down` - How many to move down by, or up if negative
    pub(super) fn scroll(&mut self, down: isize) {
        self.top = self.top.saturating_add_signed(down);
    }

    /// What is said of the upload over its files
    ///
    /// # Arguments
    ///
    /// * `upload` - The upload
    /// * `theme` - What it is drawn in
    fn said(&self, upload: &Upload, theme: &Theme) -> Vec<Line<'static>> {
        let warn = theme.fg(Role::Warning);
        let key = named(self.keys.replace_previewed.as_ref(), "toggle_replace");
        let mut lines = vec![
            Line::from(format!(
                "--- preview: {} uploads, {} forgets ---",
                named(self.keys.send.as_ref(), "send_previewed"),
                named(self.keys.forget.as_ref(), "forget_preview")
            )),
            Line::from(format!("{}, {}, to {}", counted(upload.files.len()), human_bytes(upload.bytes()), self.target)),
        ];
        if self.left_out > 0 {
            let said = format!("{} of its entries left out, being links or no files", self.left_out);
            lines.push(Line::styled(said, warn));
        }
        let of = if self.incomplete { "the tree read so far" } else { "the tree" };
        lines.push(match (self.there.len(), upload.replace) {
            (0, _) => Line::from(format!("none is in {of} already; each path is looked at again before it is sent")),
            (there, false) => {
                let said = format!("{there} in {of} already: skipped if the same and refused if not, {key} replaces them");
                Line::styled(said, warn)
            }
            (there, true) => Line::styled(format!("{there} in {of} already: replaced if they differ, {key} refuses them"), warn),
        });
        // what replacing a large object costs if it does not end well
        let large = |(place, file): (usize, &crate::uploads::LocalFile)| {
            file.size > CHUNK as u64 && self.there.contains(&place)
        };
        if upload.replace && upload.files.iter().enumerate().any(large) {
            let said = format!(
                "one over {} is gone from its first chunk on, so a cancel or a failure leaves nothing at its path",
                human_bytes(CHUNK as u64)
            );
            lines.push(Line::styled(said, warn));
        }
        lines.push(Line::styled("if another writer puts to one of these paths too, both land and the later is kept", theme.fg(Role::Muted)));
        lines.push(Line::default());
        lines
    }

    /// Draw what is about to be uploaded: what is said of it, then each path and its bytes
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, border: Role, theme: &Theme) {
        let Some(upload) = &self.held else { return };
        let width = usize::from(area.width.saturating_sub(2));
        let mut lines = self.said(upload, theme);
        // the files take what is left of the pane, and those out of sight are not formatted
        let height = usize::from(area.height.saturating_sub(2)).saturating_sub(lines.len());
        self.top = self.top.min(upload.files.len().saturating_sub(height));
        for (place, file) in upload.files.iter().enumerate().skip(self.top).take(height) {
            let there = self.there.contains(&place);
            let said = format!("{:>10}  {}", human_bytes(file.size), if there { "there already  " } else { "" });
            let path = cut_start(&file.object, width.saturating_sub(said.chars().count()));
            let style = if there { theme.fg(Role::Warning) } else { Style::default() };
            lines.push(Line::styled(said + &path, style));
        }
        let last = (self.top + height).min(upload.files.len());
        let title = format!("Upload ({} to {last} of {})", (self.top + 1).min(last), upload.files.len());
        let block = Block::default().borders(Borders::ALL).title(title).border_style(theme.fg(border));
        frame.render_widget(Paragraph::new(lines).style(theme.fg(Role::Text)).block(block), area);
    }
}
