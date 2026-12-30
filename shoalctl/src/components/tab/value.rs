//! A value being typed: the text of it, its cursor, and what it is of its field's type
//!
//! A cell being edited and a field of the form a row is inserted from are both one of these, so what a field takes is
//! judged the same in each.

use shoal::serde_json::Value;
use shoal::shared::queries::parser::{self, ColumnInfo, TypeValidator};

use crate::keymap::Action;

/// The value of a field as it is typed
#[derive(Debug, Clone)]
pub struct ValueEditor {
    /// The name of the field
    field: String,
    /// The name of the field's type, and that it may be null if it may
    takes: String,
    /// What judges a value of the field's type
    validator: TypeValidator,
    /// The text typed so far
    text: String,
    /// The cursor's place in it, in bytes
    cursor: usize,
    /// Whether anything was typed, since text left alone changes nothing
    touched: bool,
    /// The value the text is, or why it is none the field's type can hold
    value: Result<Value, String>,
}

impl ValueEditor {
    /// Start from the value a field holds, or from no text where it holds none
    ///
    /// # Arguments
    ///
    /// * `info` - The field, as the schema describes it
    /// * `validator` - What judges a value of its type
    /// * `holds` - The value it holds, if it has one
    #[must_use]
    pub fn open(info: &ColumnInfo, validator: TypeValidator, holds: Option<Value>) -> Self {
        // a string is typed by its characters and anything else as its literal
        let text = match &holds {
            Some(Value::String(text)) => text.clone(),
            Some(Value::Null) if takes_any_text(validator) => String::new(),
            Some(value) => parser::literal(value),
            None => String::new(),
        };
        ValueEditor {
            field: info.name.to_owned(),
            takes: match info.optional {
                true => format!("{} or null", info.type_name),
                false => info.type_name.clone(),
            },
            validator,
            cursor: text.len(),
            text,
            touched: false,
            value: Ok(holds.unwrap_or(Value::Null)),
        }
    }

    /// The name of the field
    #[must_use]
    pub fn field(&self) -> &str {
        &self.field
    }

    /// The name of the field's type, and that it may be null if it may
    #[must_use]
    pub fn takes(&self) -> &str {
        &self.takes
    }

    /// The text typed so far, and the cursor's place in it in bytes
    #[must_use]
    pub fn text(&self) -> (&str, usize) {
        (&self.text, self.cursor)
    }

    /// Whether anything was typed
    #[must_use]
    pub fn touched(&self) -> bool {
        self.touched
    }

    /// The value the text is, or why it is none the field's type can hold
    ///
    /// # Errors
    ///
    /// What the field takes, which the text is not.
    pub fn value(&self) -> Result<&Value, &str> {
        self.value.as_ref().map_err(String::as_str)
    }

    /// Why the text is no value the field can hold, if it is none
    #[must_use]
    pub fn problem(&self) -> Option<&str> {
        self.value().err()
    }

    /// Whether the field takes any text at all, the empty one among them
    #[must_use]
    pub fn takes_any_text(&self) -> bool {
        takes_any_text(self.validator)
    }

    /// Type a character at the cursor
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        self.text.insert(self.cursor, c);
        self.cursor += c.len_utf8();
        self.judge();
    }

    /// Do what an action does to the text, returning whether it does anything to it
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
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
                self.judge();
            }
            Action::DeleteAt if after > 0 => {
                self.text.remove(self.cursor);
                self.judge();
            }
            Action::DeleteBefore | Action::DeleteAt => {}
            // this action is not of the text
            _ => return false,
        }
        true
    }

    /// Judge the text as it now stands, as something that was typed
    pub fn judge(&mut self) {
        self.touched = true;
        self.value = typed_value(&self.text, self.validator)
            .ok_or_else(|| format!("{} takes {}, which '{}' is not", self.field, self.takes, self.text));
    }

    /// Give the field no value, in place of its text
    ///
    /// # Errors
    ///
    /// When its type has to hold one.
    pub fn set_null(&mut self) -> Result<(), String> {
        if (self.validator)(&Value::Null).is_err() {
            return Err(format!("{} takes {}, and never null", self.field, self.takes));
        }
        self.touched = true;
        self.value = Ok(Value::Null);
        Ok(())
    }

    /// Drop the text, so what is typed next is not typed after what a null took the place of
    pub fn clear_text(&mut self) {
        self.text.clear();
        self.cursor = 0;
    }
}

/// Whether a type takes any text at all, so what is typed for it is never read as anything else
///
/// # Arguments
///
/// * `validator` - What judges a value of the type
fn takes_any_text(validator: TypeValidator) -> bool {
    // a time or a variant is a string too, though never an empty one
    validator(&Value::String(String::new())).is_ok()
}

/// Read what was typed as a value of a type, if it is one
///
/// # Arguments
///
/// * `text` - What was typed
/// * `validator` - What judges a value of the type
fn typed_value(text: &str, validator: TypeValidator) -> Option<Value> {
    let bare = Value::String(text.to_owned());
    // text typed for a string is that string, whatever it reads as
    let literal = match takes_any_text(validator) {
        true => None,
        false => parser::parse_literal(text).ok(),
    };
    // a literal of any other type, or a string written without its quotes, as a time is
    literal.into_iter().chain([bare]).find(|value| validator(value).is_ok())
}
