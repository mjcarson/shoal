//! A line of text being typed, and the cursor in it
//!
//! A field's value ([`ValueEditor`](super::ValueEditor)), the path a download goes to and that of an upload are each typed in one
//! of these.

use std::path::PathBuf;

use crate::keymap::Action;

/// The path some text names, a `~/` being the user's home, which a shell would have read and nothing else does
///
/// # Arguments
///
/// * `typed` - The text
///
/// # Errors
///
/// When it is of a home there is none of.
pub(crate) fn path_typed(typed: &str) -> Result<PathBuf, &'static str> {
    let rest = if typed == "~" { Some("") } else { typed.strip_prefix("~/") };
    match (rest, std::env::home_dir()) {
        (None, _) => Ok(PathBuf::from(typed)),
        (Some(""), Some(home)) => Ok(home),
        (Some(rest), Some(home)) => Ok(home.join(rest)),
        (Some(_), None) => Err("there is no home directory"),
    }
}

/// Whether a character is of a word, as a name in SHQL is, rather than between two
///
/// # Arguments
///
/// * `c` - The character
fn of_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// The start of the word before the cursor, or of the text if there is none
///
/// # Arguments
///
/// * `text` - The text
/// * `cursor` - The cursor's place in it, in bytes
pub(super) fn word_before(text: &str, cursor: usize) -> usize {
    // what is between the cursor and the word is passed over first
    let word = text[..cursor].trim_end_matches(|c| !of_word(c));
    word.trim_end_matches(of_word).len()
}

/// The end of the word after the cursor, or of the text if there is none
///
/// # Arguments
///
/// * `text` - The text
/// * `cursor` - The cursor's place in it, in bytes
pub(super) fn word_after(text: &str, cursor: usize) -> usize {
    let word = text[cursor..].trim_start_matches(|c| !of_word(c));
    text.len() - word.trim_start_matches(of_word).len()
}

/// A line of text and the cursor in it
#[derive(Debug, Clone, Default)]
pub struct TypedText {
    /// The text typed so far
    text: String,
    /// The cursor's place in it, in bytes
    cursor: usize,
}

impl TypedText {
    /// Start from some text, the cursor after it
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    #[must_use]
    pub fn new(text: String) -> Self {
        TypedText { cursor: text.len(), text }
    }

    /// The text typed so far
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The cursor's place in it, in bytes
    #[must_use]
    pub fn cursor(&self) -> usize {
        self.cursor
    }

    /// Type a character at the cursor
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        self.text.insert(self.cursor, c);
        self.cursor += c.len_utf8();
    }

    /// Do what an action does to the text, returning whether it changed any of it, or none if it is not of text at all
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> Option<bool> {
        // the characters either side of the cursor
        let before = self.text[..self.cursor].chars().next_back().map_or(0, char::len_utf8);
        let after = self.text[self.cursor..].chars().next().map_or(0, char::len_utf8);
        match action {
            Action::CursorLeft => self.cursor -= before,
            Action::CursorRight => self.cursor += after,
            Action::CursorStart => self.cursor = 0,
            Action::CursorEnd => self.cursor = self.text.len(),
            Action::DeleteBefore if before > 0 => {
                self.cursor -= before;
                self.text.remove(self.cursor);
                return Some(true);
            }
            Action::DeleteAt if after > 0 => {
                self.text.remove(self.cursor);
                return Some(true);
            }
            Action::DeleteBefore | Action::DeleteAt => {}
            // this action is not of the text
            _ => return None,
        }
        Some(false)
    }
}
