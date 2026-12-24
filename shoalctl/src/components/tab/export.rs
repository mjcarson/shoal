//! The path that rows are exported to, as it is typed, and where the rows of it come from

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::Line,
    widgets::{Block, Borders, Paragraph},
};
use std::path::PathBuf;

use super::grid::{cut, draw_typed};
use super::typed::{TypedText, path_typed};
use crate::downloads::is_a_name;
use crate::exports::Format;
use crate::keymap::Action;
use crate::theme::{Role, Theme};

/// The keys an export's prompt names, as its keymap writes them
#[derive(Debug, Clone, Default)]
pub struct ExportKeys {
    /// The key that starts the export
    pub start: Option<String>,
    /// The key that puts the prompt away
    pub close: Option<String>,
    /// The key that has a file that is there replaced, or not
    pub replace: Option<String>,
    /// The key that goes on to the next format
    pub format: Option<String>,
}

/// The path an export goes to, being typed
#[derive(Debug, Clone)]
pub struct ExportPrompt {
    /// What the rows are of
    name: String,
    /// Where they come from, and what of them is left out
    from: String,
    /// The path
    typed: TypedText,
    /// Whether a file that is there already is replaced
    replace: bool,
    /// Why it was not started, until it is changed
    problem: Option<String>,
    /// The keys this names
    keys: ExportKeys,
}

impl ExportPrompt {
    /// How many lines this is drawn in, its border among them
    pub(super) const HEIGHT: u16 = 6;

    /// Ask where an export goes
    ///
    /// # Arguments
    ///
    /// * `name` - What the rows are of: a table, a bucket, or nothing that has a name
    /// * `from` - Where they come from, and what of them is left out
    /// * `keys` - The keys to name
    #[must_use]
    pub fn new(name: Option<&str>, from: String, keys: ExportKeys) -> Self {
        let name = name.filter(|name| is_a_name(name)).unwrap_or("rows").to_owned();
        let typed = TypedText::new(format!("./{name}.{}", Format::Csv.extension()));
        ExportPrompt { name, from, typed, replace: false, problem: None, keys }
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
        match action {
            Action::ToggleReplace => self.replace = !self.replace,
            Action::NextFormat => self.next_format(),
            _ => match self.typed.edit(action) {
                Some(true) => {}
                Some(false) => return true,
                None => return false,
            },
        }
        self.problem = None;
        true
    }

    /// Give the path the extension of the format after the one it names, or of the first where it names none
    fn next_format(&mut self) {
        let typed = self.typed.text();
        let named = Format::of(typed.as_ref());
        // only an extension that is a format's is taken off, since any other is a part of the name
        let bare = match named.and_then(|_| typed.rfind('.')) {
            Some(dot) => &typed[..dot],
            None => typed.trim_end_matches('.'),
        };
        let format = named.map_or(Format::Csv, Format::next);
        self.typed = TypedText::new(format!("{bare}.{}", format.extension()));
    }

    /// The path typed, the format it names and whether a file there is replaced, or nothing where there is none of
    /// either, which is said
    pub fn target(&mut self) -> Option<(PathBuf, Format, bool)> {
        let target = match self.typed.text() {
            "" => Err("type the path to export to"),
            typed => path_typed(typed),
        };
        let format = target.and_then(|path| match Format::of(&path) {
            Some(format) => Ok((path, format)),
            None => Err("the path's extension names the format: .csv, .json, .ndjson or .jsonl"),
        });
        match format {
            Ok((path, format)) => Some((path, format, self.replace)),
            Err(problem) => {
                self.refuse(problem);
                None
            }
        }
    }

    /// Say why it was not started
    ///
    /// # Arguments
    ///
    /// * `why` - Why
    pub fn refuse<T: Into<String>>(&mut self, why: T) {
        self.problem = Some(why.into());
    }

    /// Draw the prompt: the path, where the rows come from, what becomes of a file that is there, and the keys
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `theme` - What it is drawn in
    pub(super) fn draw(&self, frame: &mut Frame, area: Rect, theme: &Theme) {
        let width = usize::from(area.width.saturating_sub(2));
        let key = |key: &Option<String>, action: Action| key.clone().unwrap_or_else(|| action.name().to_owned());
        let replace = key(&self.keys.replace, Action::ToggleReplace);
        let there = match self.replace {
            true => format!("a file there is replaced, {replace} refuses it"),
            false => format!("a file there is refused, {replace} replaces it"),
        };
        let (last, style) = match &self.problem {
            // a statement that no longer parses is told of over several lines
            Some(problem) => {
                (problem.split_whitespace().collect::<Vec<_>>().join(" "), theme.fg(Role::Error))
            }
            None => (
                format!(
                    "{} exports, {} changes the format, {} closes",
                    key(&self.keys.start, Action::StartExport),
                    key(&self.keys.format, Action::NextFormat),
                    key(&self.keys.close, Action::CloseExport)
                ),
                theme.fg(Role::Muted),
            ),
        };
        let lines = vec![
            Line::from(draw_typed(self.typed.text(), self.typed.cursor(), width, Role::Typed, theme)),
            Line::styled(cut(&self.from, false, width), theme.fg(Role::Muted)),
            Line::styled(cut(&there, false, width), theme.fg(Role::Muted)),
            Line::styled(cut(&last, false, width), style),
        ];
        let block = Block::default()
            .borders(Borders::ALL)
            .title(Line::styled(format!("Export {} to", self.name), Style::default().add_modifier(Modifier::BOLD)))
            .border_style(theme.fg(Role::Typed));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}
