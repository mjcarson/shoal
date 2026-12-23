//! A line of text being typed, and the cursor in it
//!
//! A field's value ([`ValueEditor`](super::ValueEditor)) and the path a download goes to are both typed in one of these.

use crate::keymap::Action;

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
