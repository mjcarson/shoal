//! What of a bucket is to be downloaded, and the path it goes to as that is typed

use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::Line,
    widgets::{Block, Borders, Paragraph},
};
use shoal::shared::identity::BucketId;
use shoaladm::wizard::view::human_bytes;
use std::path::PathBuf;

use super::browser::counted;
use super::grid::{cut, dim, draw_typed};
use super::typed::TypedText;
use crate::downloads::is_a_name;
use crate::keymap::Action;

/// An object to be downloaded
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PickedObject {
    /// Its whole path
    pub path: String,
    /// Its length in bytes, as it was listed
    pub size: u64,
}

/// The objects a download is of, and where each goes under its target
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Picked {
    /// The bucket they are in
    pub bucket: BucketId,
    /// Each of them, once
    pub objects: Vec<PickedObject>,
    /// How much of each path, in bytes, is left out of where it goes under the target
    pub base: usize,
    /// The name of what was picked, or nothing where that is several entries
    pub name: String,
    /// Whether it is one object by itself, which the target may name the file of
    pub one: bool,
    /// Whether the listing they are from had yet to end, so there may be more of them
    pub incomplete: bool,
}

impl Picked {
    /// How many bytes the objects hold, as they were listed
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.objects.iter().fold(0, |bytes: u64, object| bytes.saturating_add(object.size))
    }

    /// The target to offer: what was picked by its own name, in the working directory
    fn offered(&self) -> String {
        // a name no file can have would only be refused
        match is_a_name(&self.name) {
            true => format!("./{}", self.name),
            false => "./".to_owned(),
        }
    }
}

/// The keys a prompt names, as its keymap writes them
#[derive(Debug, Clone, Default)]
pub struct PromptKeys {
    /// The key that starts the download
    pub start: Option<String>,
    /// The key that puts the prompt away
    pub close: Option<String>,
    /// The key that has files that differ replaced, or not
    pub replace: Option<String>,
}

/// The path a download goes to, being typed
#[derive(Debug, Clone)]
pub struct DownloadPrompt {
    /// What is to be downloaded, as it was when this was opened
    picked: Picked,
    /// The path
    typed: TypedText,
    /// Whether a file that is there already and differs is replaced
    replace: bool,
    /// Why the path was refused, until it is changed
    problem: Option<String>,
    /// The keys this names
    keys: PromptKeys,
}

impl DownloadPrompt {
    /// How many lines this is drawn in, its border among them
    pub(super) const HEIGHT: u16 = 5;

    /// Ask where a download goes
    ///
    /// # Arguments
    ///
    /// * `picked` - What is to be downloaded
    /// * `keys` - The keys to name
    #[must_use]
    pub fn new(picked: Picked, keys: PromptKeys) -> Self {
        let typed = TypedText::new(picked.offered());
        DownloadPrompt { picked, typed, replace: false, problem: None, keys }
    }

    /// Type a character of the path
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        self.problem = None;
        self.typed.type_char(c);
    }

    /// Do what an action does to the prompt, returning whether it does anything to it
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
        if action == Action::ToggleReplace {
            self.replace = !self.replace;
            return true;
        }
        let Some(changed) = self.typed.edit(action) else {
            return false;
        };
        if changed {
            self.problem = None;
        }
        true
    }

    /// What to download, the path it goes to and whether files that differ are replaced, or nothing where no path is
    /// typed, which is said
    pub fn target(&mut self) -> Option<(Picked, PathBuf, bool)> {
        let typed = self.typed.text();
        // a shell would have read the `~`, and nothing else does
        let home = std::env::home_dir();
        let target = match (typed, typed.strip_prefix("~/"), home) {
            ("", ..) => Err("type the path to download to"),
            ("~", _, Some(home)) => Ok(home),
            (_, Some(rest), Some(home)) => Ok(home.join(rest)),
            ("~", _, None) | (_, Some(_), None) => Err("there is no home directory to put it in"),
            (typed, None, _) => Ok(PathBuf::from(typed)),
        };
        match target {
            Ok(target) => Some((self.picked.clone(), target, self.replace)),
            Err(problem) => {
                self.problem = Some(problem.to_owned());
                None
            }
        }
    }

    /// Draw the prompt: what is downloaded, the path, and what becomes of the files that are there
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    pub(super) fn draw(&self, frame: &mut Frame, area: Rect) {
        let width = usize::from(area.width.saturating_sub(2));
        let key = |key: &Option<String>, action: &str| key.clone().unwrap_or_else(|| action.to_owned());
        let replace = key(&self.keys.replace, "toggle_replace");
        let there = match self.replace {
            true => format!("a file there that differs is replaced, {replace} refuses it"),
            false => format!("a file there is skipped if it is the same and refused if not, {replace} replaces it"),
        };
        // what is wrong goes before what is only not known yet
        let (last, style) = match &self.problem {
            Some(problem) => (problem.clone(), Style::default().fg(Color::Red)),
            None if self.picked.incomplete => (
                "the listing is incomplete, so this is only what was read of it".to_owned(),
                Style::default().fg(Color::Yellow),
            ),
            None => (
                format!(
                    "{} downloads, {} closes",
                    key(&self.keys.start, "start_download"),
                    key(&self.keys.close, "close_download")
                ),
                dim(),
            ),
        };
        let lines = vec![
            Line::from(draw_typed(self.typed.text(), self.typed.cursor(), width, Color::Yellow)),
            Line::styled(cut(&there, false, width), dim()),
            Line::styled(cut(&last, false, width), style),
        ];
        let objects = counted(self.picked.objects.len() as u64);
        let title = format!("Download {objects}, {}, to", human_bytes(self.picked.bytes()));
        let block = Block::default()
            .borders(Borders::ALL)
            .title(Line::styled(title, Style::default().add_modifier(Modifier::BOLD)))
            .border_style(Style::default().fg(Color::Yellow));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}
