//! The name a query is saved under, asked for under the query box
//!
//! A name that another query has is not taken from it unasked: that query is shown first, and only a second entry of the same name
//! replaces it.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use unicode_width::UnicodeWidthStr;
use uuid::Uuid;

use super::grid::cut;
use super::{TypedText, cut_start};
use crate::keymap::Action;
use crate::saved::{Files, Kept, SavedQuery, Whose};

/// The keys the prompt names, as the user has them bound
#[derive(Debug, Clone, Default)]
pub struct SaveKeys {
    /// Saves the query
    pub keep: Option<String>,
    /// Switches between the user's own queries and the project's
    pub switch: Option<String>,
}

/// What the prompt has to say of the name typed
#[derive(Debug, Clone, PartialEq, Eq)]
enum Said {
    /// Nothing yet
    Nothing,
    /// The query is being saved, asked for under this
    Saving(Uuid),
    /// This query has the name, and is replaced if it is entered again
    Taken(String),
    /// It could not be saved, and why
    Failed(String),
    /// It was saved, and where
    Saved(String),
}

/// A query being given a name
#[derive(Debug, Clone)]
pub struct SavePrompt {
    /// The query
    query: String,
    /// The name typed so far
    name: TypedText,
    /// Whose it will be
    whose: Whose,
    /// What there is to say
    said: Said,
}

impl SavePrompt {
    /// Ask for a name, to save a query to the user's own
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    #[must_use]
    pub fn new(query: String) -> Self {
        SavePrompt { query, name: TypedText::default(), whose: Whose::Mine, said: Said::Nothing }
    }

    /// Whether the query was saved, so that all there is left is to say so
    #[must_use]
    pub fn saved(&self) -> bool {
        matches!(self.said, Said::Saved(_))
    }

    /// Type a character of the name
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        self.name.type_char(c);
        self.said = Said::Nothing;
    }

    /// Do what an action does to the name, returning whether it is an action of text
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
        let edited = self.name.edit(action);
        // what was said is of the name as it was
        if edited == Some(true) {
            self.said = Said::Nothing;
        }
        edited.is_some()
    }

    /// Save it to the project's queries rather than the user's own, or the other way round
    pub fn switch(&mut self) {
        self.whose = self.whose.other();
        self.said = Said::Nothing;
    }

    /// Enter the name, handing back the query to save and the one it may take the place of, unless there is no name
    ///
    /// # Arguments
    ///
    /// * `sent` - What it is saved under, which its outcome is told by
    pub fn enter(&mut self, sent: Uuid) -> Option<(SavedQuery, Option<String>)> {
        // one that is being saved, or was, is not saved again
        if matches!(self.said, Said::Saving(_) | Said::Saved(_)) {
            return None;
        }
        let name = self.name.text().trim().to_owned();
        if name.is_empty() {
            self.said = Said::Failed("it needs a name".to_owned());
            return None;
        }
        let over = match std::mem::replace(&mut self.said, Said::Saving(sent)) {
            Said::Taken(query) => Some(query),
            _ => None,
        };
        Some((SavedQuery { whose: self.whose, name, query: self.query.clone() }, over))
    }

    /// Take what came of saving it, unless the name was changed since
    ///
    /// # Arguments
    ///
    /// * `sent` - What it was saved under
    /// * `outcome` - What came of it
    pub fn settle(&mut self, sent: Uuid, outcome: Result<Kept, String>) {
        if self.said != Said::Saving(sent) {
            return;
        }
        self.said = match outcome {
            Ok(Kept::Saved(path)) => Said::Saved(path.display().to_string()),
            Ok(Kept::Taken(query)) => Said::Taken(query),
            Err(why) => Said::Failed(why),
        };
    }

    /// Draw the prompt under the query box, over whatever is there
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw on
    /// * `query` - Where the query box is
    /// * `files` - Where queries are saved
    /// * `keys` - The keys to name
    pub fn draw(&self, frame: &mut Frame, query: Rect, files: &Files, keys: &SaveKeys) {
        let under = frame.area().bottom().saturating_sub(query.bottom());
        let area = Rect { y: query.bottom(), height: under.min(5), ..query };
        let title = match self.whose {
            Whose::Mine => " Save to your own queries on this cluster ",
            Whose::Project => " Save to the project's queries ",
        };
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Cyan))
            .title(cut(title, false, usize::from(area.width).saturating_sub(2)));
        let inner = block.inner(area);
        let width = usize::from(inner.width);
        let grey = Style::default().fg(Color::DarkGray);
        // a path's end says more than its start, where there is not room for both
        let at = |said: &str, path: &str| format!("{said}{}", cut_start(path, width.saturating_sub(said.width())));
        let place = match files.place(self.whose) {
            Ok(path) => (at("in ", &path.display().to_string()), Color::DarkGray),
            Err(why) => (format!("it cannot be saved here: {why}"), Color::Red),
        };
        // what came of it takes the place of where it goes and the keys
        let enter = keys.keep.as_deref().unwrap_or("saving it");
        let offers = match &keys.switch {
            Some(switch) => format!("{enter} saves it, {switch} switches to {}", match self.whose {
                Whose::Mine => "the project's",
                Whose::Project => "your own",
            }),
            None => format!("{enter} saves it"),
        };
        let ((first, colour), (second, under)) = match &self.said {
            Said::Nothing => (place, (offers, Color::DarkGray)),
            Said::Saving(_) => (place, ("saving it...".to_owned(), Color::DarkGray)),
            Said::Taken(query) => (
                (format!("this name is taken by {query}"), Color::Yellow),
                (format!("{enter} again replaces it"), Color::Yellow),
            ),
            Said::Failed(why) => ((format!("not saved: {why}"), Color::Red), (offers, Color::DarkGray)),
            Said::Saved(path) => ((at("saved in ", path), Color::Green), (String::new(), Color::DarkGray)),
        };
        let lines = vec![
            Line::from(vec![Span::styled("name: ", grey), Span::raw(self.name.text().to_owned())]),
            Line::styled(cut(&first, false, width), Style::default().fg(colour)),
            Line::styled(cut(&second, false, width), Style::default().fg(under)),
        ];
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
        // the cursor is where the next character goes, unless there are none to come
        let before = "name: ".len() + self.name.text()[..self.name.cursor()].width();
        let column = u16::try_from(before).unwrap_or(u16::MAX).min(inner.width.saturating_sub(1));
        if inner.height > 0 && !self.saved() {
            frame.set_cursor_position((inner.x + column, inner.y));
        }
    }
}
