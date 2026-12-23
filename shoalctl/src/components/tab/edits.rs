//! The edits staged on a grid's rows: a value typed in its cell, and the `UPDATE`s they make
//!
//! Nothing here draws or sends anything. A grid holds its rows as the text they arrived as, which is rust's
//! debug text, so what an edit is held to, its row's key and its filter fields, is read back out of that text by
//! [`read_debug`]. **What it cannot read is refused and never guessed at**, since a key read wrong is another row.
//!
//! An edit takes its row's key and filter fields as its cell is opened, so it does not need its row afterwards: a
//! scan's grid may let it go.

use shoal::serde_json::{Map, Value};
use shoal::shared::queries::parser::{
    self, ColumnInfo, LITERAL_NESTING_CAP, ParsedUpdate, ParsedWrite, TypeValidator, WriteField,
};
use std::time::Instant;
use uuid::Uuid;

use crate::keymap::Action;

/// Read a value back out of the debug text a row's field was shown as
///
/// Strings, numbers, booleans, options, lists, sets and maps keyed by strings are read as what they are, and a bare
/// word or a time as its text. `None` is anything else, such as a struct, or a number a literal cannot hold.
///
/// # Arguments
///
/// * `text` - The debug text
#[must_use]
pub fn read_debug(text: &str) -> Option<Value> {
    let mut rest = text;
    let value = debug_value(&mut rest, 0)?;
    // text that goes on past a value is of something this does not know
    rest.is_empty().then_some(value)
}

/// Read one value off the front of some debug text
///
/// # Arguments
///
/// * `rest` - The text left to read
/// * `depth` - How many lists and maps this value is inside
fn debug_value(rest: &mut &str, depth: usize) -> Option<Value> {
    // held to what a literal may nest, since this calls itself for each
    if depth > LITERAL_NESTING_CAP {
        return None;
    }
    if rest.starts_with('"') {
        return debug_string(rest).map(Value::String);
    }
    // an option is the value in it
    if let Some(inner) = rest.strip_prefix("Some(") {
        *rest = inner;
        let value = debug_value(rest, depth + 1)?;
        *rest = rest.strip_prefix(')')?;
        return Some(value);
    }
    if let Some(inner) = rest.strip_prefix('[') {
        *rest = inner;
        return debug_items(rest, ']', depth);
    }
    if let Some(inner) = rest.strip_prefix('{') {
        *rest = inner;
        return debug_items(rest, '}', depth);
    }
    // anything else runs to where a list, a map or an option goes on
    let end = rest
        .find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '-' | '+' | '.' | ':')))
        .unwrap_or(rest.len());
    let (word, after) = rest.split_at(end);
    *rest = after;
    debug_word(word)
}

/// Read what a bare word of debug text is
///
/// # Arguments
///
/// * `word` - The word
fn debug_word(word: &str) -> Option<Value> {
    match word {
        "" => return None,
        "None" => return Some(Value::Null),
        "true" => return Some(Value::Bool(true)),
        "false" => return Some(Value::Bool(false)),
        _ => {}
    }
    // a whole number is held exactly or not at all
    let digits = word.strip_prefix('-').unwrap_or(word);
    if digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return word
            .parse::<i64>()
            .map(Value::from)
            .or_else(|_| word.parse::<u64>().map(Value::from))
            .ok();
    }
    // a float starts as a number does, so a word that reads as one, such as `inf`, stays a word
    if digits.starts_with(|c: char| c.is_ascii_digit())
        && let Ok(float) = word.parse::<f64>()
    {
        return float.is_finite().then(|| Value::from(float));
    }
    // a unit variant, a time or an id is written as its text
    Some(Value::String(word.to_owned()))
}

/// Read the items of a list, a set or a map, past its opening bracket and through its closing one
///
/// # Arguments
///
/// * `rest` - The text left to read
/// * `close` - The closing bracket
/// * `depth` - How many lists and maps it is inside
fn debug_items(rest: &mut &str, close: char, depth: usize) -> Option<Value> {
    let mut items = Vec::new();
    let mut entries = Map::new();
    // an empty one is told by its brackets alone
    if let Some(after) = rest.strip_prefix(close) {
        *rest = after;
        return Some(if close == '}' { Value::Object(entries) } else { Value::Array(items) });
    }
    loop {
        let item = debug_value(rest, depth + 1)?;
        // only a map's items have a value after a colon, and a literal's keys are strings
        if close == '}' && let Some(after) = rest.strip_prefix(": ") {
            *rest = after;
            let Value::String(key) = item else { return None };
            entries.insert(key, debug_value(rest, depth + 1)?);
        } else {
            items.push(item);
        }
        if let Some(after) = rest.strip_prefix(close) {
            *rest = after;
            break;
        }
        *rest = rest.strip_prefix(", ")?;
    }
    // some of each is neither
    match (items.is_empty(), entries.is_empty()) {
        (false, true) => Some(Value::Array(items)),
        (true, false) => Some(Value::Object(entries)),
        _ => None,
    }
}

/// Read a quoted string, every escape rust writes in one undone
///
/// # Arguments
///
/// * `rest` - The text left to read, at the opening quote
fn debug_string(rest: &mut &str) -> Option<String> {
    let mut text = String::new();
    let mut chars = rest.strip_prefix('"')?.chars();
    loop {
        match chars.next()? {
            '"' => break,
            '\\' => text.push(match chars.next()? {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '0' => '\0',
                same @ ('\\' | '"' | '\'') => same,
                // a character by its number, as `\u{200b}`
                'u' => {
                    let (code, after) = chars.as_str().strip_prefix('{')?.split_once('}')?;
                    chars = after.chars();
                    char::from_u32(u32::from_str_radix(code, 16).ok()?)?
                }
                _ => return None,
            }),
            other => text.push(other),
        }
    }
    *rest = chars.as_str();
    Some(text)
}

/// Read a field of a row back out of the text it is shown as, as its type
///
/// # Arguments
///
/// * `name` - The field's name
/// * `shown` - The text it is shown as
/// * `validator` - What judges a value of its type
///
/// # Errors
///
/// Text no value can be read from, or whose value the field's type does not take.
fn read_shown(name: &str, shown: &str, validator: Option<TypeValidator>) -> Result<WriteField, String> {
    read_debug(shown)
        .filter(|value| validator.is_none_or(|validator| validator(value).is_ok()))
        .map(|value| WriteField::new(name, value))
        .ok_or_else(|| format!("'{name}' holds a value that cannot be written as SHQL, so its row cannot be edited"))
}

/// The row an edit is of, as an `UPDATE` names it and holds it
#[derive(Debug, Clone, PartialEq)]
pub struct EditedRow {
    /// The row's number in its grid
    pub number: u64,
    /// The name of its table
    pub table: String,
    /// Its whole key
    pub key: Vec<WriteField>,
    /// Its filter fields as they were shown, which its update is conditional on
    pub condition: Vec<WriteField>,
}

impl EditedRow {
    /// Read a row out of what is shown of it
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number in its grid
    /// * `table` - The name of its table
    /// * `key` - Each field of its key, the text it is shown as and what judges its type
    /// * `filters` - The same of each filter field that is shown
    ///
    /// # Errors
    ///
    /// A field whose value cannot be read back, by its name.
    pub fn read<'a, K, F>(number: u64, table: &str, key: K, filters: F) -> Result<Self, String>
    where
        K: IntoIterator<Item = (&'a str, &'a str, Option<TypeValidator>)>,
        F: IntoIterator<Item = (&'a str, &'a str, Option<TypeValidator>)>,
    {
        let read = |(name, shown, validator)| read_shown(name, shown, validator);
        Ok(EditedRow {
            number,
            table: table.to_owned(),
            key: key.into_iter().map(read).collect::<Result<_, _>>()?,
            condition: filters.into_iter().map(read).collect::<Result<_, _>>()?,
        })
    }

    /// The statement that reads this row by its key
    #[must_use]
    pub fn select(&self) -> String {
        let key: Vec<String> = self
            .key
            .iter()
            .map(|field| format!("{} = {}", field.name, parser::literal(&field.value)))
            .collect();
        format!("SELECT * FROM {} WHERE {}", self.table, key.join(" AND "))
    }
}

/// A cell being edited
#[derive(Debug, Clone)]
pub struct CellEditor {
    /// The row the cell is in
    row: EditedRow,
    /// The cell's column, by its place in the grid
    column: usize,
    /// The name of its field
    field: String,
    /// The name of its field's type, and that it may be null if it may
    takes: String,
    /// What judges a value of its field's type
    validator: TypeValidator,
    /// The value the grid shows, if it could be read
    shown: Option<Value>,
    /// The text typed so far
    text: String,
    /// The cursor's place in it, in bytes
    cursor: usize,
    /// Whether anything was typed, since text left alone stages nothing
    touched: bool,
    /// The value the text is, or why it is none its field's type can hold
    value: Result<Value, String>,
}

impl CellEditor {
    /// Open a cell on the value it holds
    ///
    /// # Arguments
    ///
    /// * `row` - The row it is in
    /// * `column` - Its column's place in the grid
    /// * `info` - Its field, as the schema describes it
    /// * `validator` - What judges a value of its field's type
    /// * `shown` - The value the grid shows, if it could be read
    /// * `staged` - The value already staged for it, if one is
    #[must_use]
    pub fn open(
        row: EditedRow,
        column: usize,
        info: &ColumnInfo,
        validator: TypeValidator,
        shown: Option<Value>,
        staged: Option<Value>,
    ) -> Self {
        // start from what the cell says now, a string by its characters and anything else as its literal
        let holds = staged.or_else(|| shown.clone());
        let text = match &holds {
            Some(Value::String(text)) => text.clone(),
            Some(Value::Null) if takes_any_text(validator) => String::new(),
            Some(value) => parser::literal(value),
            None => String::new(),
        };
        CellEditor {
            row,
            column,
            field: info.name.to_owned(),
            takes: match info.optional {
                true => format!("{} or null", info.type_name),
                false => info.type_name.clone(),
            },
            validator,
            shown,
            cursor: text.len(),
            text,
            touched: false,
            value: Ok(holds.unwrap_or(Value::Null)),
        }
    }

    /// The number of the row and the place of the column of the cell
    #[must_use]
    pub fn cell(&self) -> (u64, usize) {
        (self.row.number, self.column)
    }

    /// The text typed so far, and the cursor's place in it in bytes
    #[must_use]
    pub fn text(&self) -> (&str, usize) {
        (&self.text, self.cursor)
    }

    /// Why the text is no value its field can hold, if it is none
    #[must_use]
    pub fn problem(&self) -> Option<&str> {
        self.value.as_ref().err().map(String::as_str)
    }

    /// What is being edited, as it is said under the rows
    #[must_use]
    pub fn describe(&self) -> String {
        format!("editing {}, which takes {}", self.field, self.takes)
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

    /// Judge the text as it now stands
    fn judge(&mut self) {
        self.touched = true;
        self.value = typed_value(&self.text, self.validator)
            .ok_or_else(|| format!("{} takes {}, which '{}' is not", self.field, self.takes, self.text));
    }

    /// Give the cell no value, in place of its text
    ///
    /// # Errors
    ///
    /// When its field's type has to hold one.
    pub fn set_null(&mut self) -> Result<(), String> {
        if (self.validator)(&Value::Null).is_err() {
            return Err(format!("{} takes {}, and never null", self.field, self.takes));
        }
        self.touched = true;
        self.value = Ok(Value::Null);
        Ok(())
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

/// What has become of an edit
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EditState {
    /// It waits to be sent
    Staged,
    /// It was sent, and has yet to be answered
    Sending,
    /// It was sent and did not land, and why
    Refused(String),
}

/// A value staged for a cell
#[derive(Debug, Clone)]
pub struct Edit {
    /// The row the cell is in
    row: EditedRow,
    /// The cell's column, by its place in the grid
    column: usize,
    /// The field and the value it is to hold
    set: WriteField,
    /// What has become of it
    state: EditState,
}

impl Edit {
    /// The value the cell is to hold
    #[must_use]
    pub fn value(&self) -> &Value {
        &self.set.value
    }

    /// What has become of it
    #[must_use]
    pub fn state(&self) -> &EditState {
        &self.state
    }
}

/// What came of one row's `UPDATE`
#[derive(Debug, Clone)]
pub enum EditOutcome {
    /// It landed, and this is the row as it was read back
    Read {
        /// The name of each field
        headers: Vec<String>,
        /// The value of each, as it arrived
        values: Vec<String>,
    },
    /// It landed, and the row was gone by the time it was read back
    Gone,
    /// It landed, and the row could not be read back, and why
    Unread(String),
    /// It did not land, or is not known to have, and why
    Failed(String),
}

/// The updates sent together, while any has yet to be answered
#[derive(Debug, Clone)]
struct Round {
    /// Which round this is, so an outcome of one no longer waited for is dropped
    id: Uuid,
    /// When it was sent
    since: Instant,
    /// How many rows it updates
    rows: usize,
    /// How many of them have landed
    landed: usize,
    /// The last thing that went other than it should have
    trouble: Option<String>,
}

/// Every edit staged on a grid, in the order they were made
#[derive(Debug, Clone, Default)]
pub struct Edits {
    /// The edits, a later one of a cell over an earlier
    stack: Vec<Edit>,
    /// The updates being sent, if any are
    round: Option<Round>,
}

impl Edits {
    /// Whether nothing is staged or being sent
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.stack.is_empty()
    }

    /// The edit a cell shows, if it has one
    ///
    /// # Arguments
    ///
    /// * `row` - The row's number
    /// * `column` - The column's place
    #[must_use]
    pub fn at(&self, row: u64, column: usize) -> Option<&Edit> {
        self.stack.iter().rev().find(|edit| edit.row.number == row && edit.column == column)
    }

    /// Stage what was typed in a cell, or drop its edits where that is what the grid shows already
    ///
    /// # Arguments
    ///
    /// * `editor` - The cell
    ///
    /// # Errors
    ///
    /// The cell as it was, when its text is no value its field can hold.
    pub fn stage(&mut self, editor: CellEditor) -> Result<(), Box<CellEditor>> {
        // text nobody touched changes nothing
        if !editor.touched {
            return Ok(());
        }
        let value = match &editor.value {
            Ok(value) => value.clone(),
            Err(_) => return Err(Box::new(editor)),
        };
        let (row, column) = editor.cell();
        if editor.shown.as_ref() == Some(&value) {
            self.stack.retain(|edit| edit.row.number != row || edit.column != column);
            return Ok(());
        }
        self.stack.push(Edit {
            row: editor.row,
            column,
            set: WriteField::new(editor.field, value),
            state: EditState::Staged,
        });
        Ok(())
    }

    /// Drop the last edit staged, returning whether there was one
    pub fn undo(&mut self) -> bool {
        self.stack.pop().is_some()
    }

    /// The `UPDATE` of each edited row, in the order the rows were first edited
    #[must_use]
    pub fn updates(&self) -> Vec<(EditedRow, ParsedWrite)> {
        let mut updates: Vec<(EditedRow, ParsedUpdate)> = Vec::new();
        for edit in &self.stack {
            // a row is held to what was shown when it was first edited
            let at = match updates.iter().position(|(row, _)| row.number == edit.row.number) {
                Some(at) => at,
                None => {
                    let update = ParsedUpdate {
                        table: edit.row.table.as_str().into(),
                        set: Vec::new(),
                        key: edit.row.key.clone(),
                        condition: edit.row.condition.clone(),
                    };
                    updates.push((edit.row.clone(), update));
                    updates.len() - 1
                }
            };
            // a later edit of a cell takes the place of an earlier
            let set = &mut updates[at].1.set;
            match set.iter_mut().find(|field| field.name == edit.set.name) {
                Some(field) => *field = edit.set.clone(),
                None => set.push(edit.set.clone()),
            }
        }
        updates.into_iter().map(|(row, update)| (row, ParsedWrite::Update(update))).collect()
    }

    /// Mark every edit as sent, returning the round their outcomes come under
    ///
    /// # Arguments
    ///
    /// * `rows` - How many rows are updated
    pub fn sent(&mut self, rows: usize) -> Uuid {
        for edit in &mut self.stack {
            edit.state = EditState::Sending;
        }
        let id = Uuid::new_v4();
        self.round = Some(Round { id, since: Instant::now(), rows, landed: 0, trouble: None });
        id
    }

    /// When the updates being sent were, and what to say of them, if any are
    #[must_use]
    pub fn sending(&self) -> Option<(Instant, String)> {
        let round = self.round.as_ref()?;
        let said = match round.rows {
            1 => "sending 1 update...".to_owned(),
            rows => format!("sending {rows} updates..."),
        };
        Some((round.since, said))
    }

    /// Whether an outcome is of the updates being waited for
    ///
    /// # Arguments
    ///
    /// * `round` - The round it came under
    #[must_use]
    pub fn waits_for(&self, round: Uuid) -> bool {
        self.round.as_ref().is_some_and(|waited| waited.id == round)
    }

    /// Take in what came of a row's update, returning what to say once every row has been answered, and whether any
    /// went other than it should have
    ///
    /// A row that landed has its edits dropped, and one that did not keeps them, saying why.
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number
    /// * `outcome` - What came of it
    pub fn settle(&mut self, number: u64, outcome: &EditOutcome) -> Option<(String, bool)> {
        let round = self.round.as_mut()?;
        // what is said of a row that did not go as it should have
        let trouble = match outcome {
            EditOutcome::Read { .. } => None,
            EditOutcome::Gone => Some(format!("row {number} was gone when it was read back")),
            EditOutcome::Unread(why) => Some(format!("row {number} could not be read back: {why}")),
            EditOutcome::Failed(why) => Some(format!("row {number}: {why}")),
        };
        if let EditOutcome::Failed(why) = outcome {
            for edit in self.stack.iter_mut().filter(|edit| edit.row.number == number) {
                edit.state = EditState::Refused(why.clone());
            }
        } else {
            round.landed += 1;
            self.stack.retain(|edit| edit.row.number != number);
        }
        if trouble.is_some() {
            round.trouble = trouble;
        }
        // the rest are still waited for
        if self.stack.iter().any(|edit| edit.state == EditState::Sending) {
            return None;
        }
        let round = self.round.take()?;
        let rows = if round.rows == 1 { "row" } else { "rows" };
        Some(match round.trouble {
            None => (format!("updated {} {rows}", round.landed), false),
            // every one landed, though not every row is shown as it now is
            Some(trouble) if round.landed == round.rows => (format!("updated {} {rows}; {trouble}", round.rows), true),
            Some(trouble) => (format!("updated {} of {} {rows}; {trouble}", round.landed, round.rows), true),
        })
    }

    /// Stop waiting for the updates being sent, which may still land, returning whether any were
    pub fn stop_waiting(&mut self) -> bool {
        if self.round.take().is_none() {
            return false;
        }
        // nothing says whether they did, so they are kept
        for edit in &mut self.stack {
            if edit.state == EditState::Sending {
                edit.state = EditState::Refused("nobody waited for its answer, so it may still be applied".to_owned());
            }
        }
        true
    }

    /// How many cells have an edit, and how many of those did not land
    #[must_use]
    pub fn count(&self) -> (usize, usize) {
        // an edit another has taken the place of is not of a cell any more
        let showing = |at: usize, edit: &Edit| {
            !self.stack[at + 1..]
                .iter()
                .any(|later| later.row.number == edit.row.number && later.column == edit.column)
        };
        let cells = self.stack.iter().enumerate().filter(|(at, edit)| showing(*at, edit));
        cells.fold((0, 0), |(all, refused), (_, edit)| {
            (all + 1, refused + usize::from(matches!(edit.state, EditState::Refused(_))))
        })
    }
}

#[cfg(test)]
mod tests {
    use shoal::serde_json::json;
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;

    /// A value is read back out of the text rust prints it as, whatever it holds
    #[test]
    fn a_value_is_read_back_out_of_its_debug_text() {
        // each of these is what a row's field is shown as
        let map = BTreeMap::from([("it's: \"a\", b}", vec![Some(1), None]), ("", vec![])]);
        let set = BTreeSet::from(["a, b", "]"]);
        for (text, value) in [
            (format!("{:?}", "a \"b\" \\ 'c'\n\r\t\0\u{200b}\u{7f} é"), json!("a \"b\" \\ 'c'\n\r\t\0\u{200b}\u{7f} é")),
            (format!("{:?}", ""), json!("")),
            (format!("{:?}", "None"), json!("None")),
            (format!("{:?}", u64::MAX), json!(u64::MAX)),
            (format!("{:?}", i64::MIN), json!(i64::MIN)),
            (format!("{:?}", 1e21), json!(1e21)),
            (format!("{:?}", -0.5), json!(-0.5)),
            (format!("{:?}", 8.0), json!(8.0)),
            (format!("{:?}", Some(Some(true))), json!(true)),
            (format!("{:?}", None::<u8>), json!(null)),
            (format!("{:?}", [["a, ]"], ["b"]]), json!([["a, ]"], ["b"]])),
            (format!("{map:?}"), json!({"it's: \"a\", b}": [1, null], "": []})),
            (format!("{set:?}"), json!(["]", "a, b"])),
            ("2026-11-05T09:30:00.5Z".to_owned(), json!("2026-11-05T09:30:00.5Z")),
            ("Released".to_owned(), json!("Released")),
        ] {
            assert_eq!(read_debug(&text).as_ref(), Some(&value), "{text}");
        }
    }

    /// Text no literal is of is refused, and never read as something near it
    #[test]
    fn text_that_is_no_value_is_refused() {
        let nested = "[".repeat(LITERAL_NESTING_CAP + 5) + &"]".repeat(LITERAL_NESTING_CAP + 5);
        for text in [
            "",
            "Point { x: 1, y: 2 }",
            "Carved(3)",
            "\"unended",
            "\"a\" b",
            "[1, 2",
            "{1: 2}",
            "'c'",
            "340282366920938463463374607431768211455",
            "1e999",
            nested.as_str(),
        ] {
            assert_eq!(read_debug(text), None, "{text}");
        }
        // what is no number is left a word, which no number's type takes
        for text in ["NaN", "inf", "-inf"] {
            assert_eq!(read_debug(text), Some(json!(text)));
        }
    }
}
