//! The edits staged on a grid's rows: a value typed in its cell, and the `UPDATE`s they make
//!
//! Nothing here draws or sends anything. A grid holds its rows as the text they arrived as, which is rust's
//! debug text, so what an edit is held to, its row's key and its filter fields, is read back out of that text by
//! [`read_debug`]. **What it cannot read is refused and never guessed at**, since a key read wrong is another row.
//!
//! An edit is held to the value it replaces beside its row's filter fields, so what another writer set in between is
//! never written over unseen ([F174](../../../../docs/src/features/conditions-on-any-field.md)). A delete takes the whole
//! row out, so it is held to every field shown.
//!
//! An edit takes its row's key and filter fields as its cell is opened, so it does not need its row afterwards: a
//! scan's grid may let it go.

use shoal::shared::queries::parser::{
    self, ColumnInfo, LITERAL_NESTING_CAP, Literal, ParsedDelete, ParsedUpdate, ParsedWrite, TypeValidator, WriteField,
};
use std::collections::BTreeMap;
use std::time::Instant;
use uuid::Uuid;

use super::round::Round;
use super::value::ValueEditor;

/// What a bare `inf`, `-inf` or `NaN` of some debug text is read as
///
/// Rust writes a float that is not finite as it would a unit variant of that name, so only a field's type tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bare {
    /// A word, as any other bare one is
    Word,
    /// The float it is the text of
    Float,
}

/// Read a value back out of the debug text a row's field was shown as
///
/// Strings, numbers, booleans, options, lists, sets and maps keyed by strings are read as what they are, and a bare
/// word or a time as its text. An infinity and a `NaN` are bare words here: [`read_typed`] tells them by a field's type.
/// `None` is anything else, such as a struct, or a number a literal cannot hold.
///
/// # Arguments
///
/// * `text` - The debug text
#[must_use]
pub fn read_debug(text: &str) -> Option<Literal> {
    read_as(text, Bare::Word)
}

/// Read a value of a field's type back out of the debug text it was shown as
///
/// An `inf`, a `-inf` and a `NaN` are floats where the type takes no word in their place
/// ([F184](../../../../docs/src/features/shql-nonfinite-floats.md)). `None` is text no value can be read from, or whose value
/// the type does not take.
///
/// # Arguments
///
/// * `text` - The debug text
/// * `validator` - What judges a value of the type, without which a bare word stays one
#[must_use]
pub fn read_typed(text: &str, validator: Option<TypeValidator>) -> Option<Literal> {
    let Some(judge) = validator else { return read_debug(text) };
    [Bare::Word, Bare::Float].into_iter().filter_map(|bare| read_as(text, bare)).find(|value| judge(value).is_ok())
}

/// Read a value back out of debug text, a float that is not finite as it is said to be
///
/// # Arguments
///
/// * `text` - The debug text
/// * `bare` - What such a float is read as
fn read_as(text: &str, bare: Bare) -> Option<Literal> {
    let mut rest = text;
    let value = debug_value(&mut rest, 0, bare)?;
    // text that goes on past a value is of something this does not know
    rest.is_empty().then_some(value)
}

/// Read one value off the front of some debug text
///
/// # Arguments
///
/// * `rest` - The text left to read
/// * `depth` - How many lists and maps this value is inside
/// * `bare` - What a float that is not finite is read as
fn debug_value(rest: &mut &str, depth: usize, bare: Bare) -> Option<Literal> {
    // held to what a literal may nest, since this calls itself for each
    if depth > LITERAL_NESTING_CAP {
        return None;
    }
    if rest.starts_with('"') {
        return debug_string(rest).map(Literal::String);
    }
    // an option is the value in it
    if let Some(inner) = rest.strip_prefix("Some(") {
        *rest = inner;
        let value = debug_value(rest, depth + 1, bare)?;
        *rest = rest.strip_prefix(')')?;
        return Some(value);
    }
    if let Some(inner) = rest.strip_prefix('[') {
        *rest = inner;
        return debug_items(rest, ']', depth, bare);
    }
    if let Some(inner) = rest.strip_prefix('{') {
        *rest = inner;
        return debug_items(rest, '}', depth, bare);
    }
    // anything else runs to where a list, a map or an option goes on
    let end = rest
        .find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '-' | '+' | '.' | ':')))
        .unwrap_or(rest.len());
    let (word, after) = rest.split_at(end);
    *rest = after;
    debug_word(word, bare)
}

/// Read what a bare word of debug text is
///
/// # Arguments
///
/// * `word` - The word
/// * `bare` - What a float that is not finite is read as
fn debug_word(word: &str, bare: Bare) -> Option<Literal> {
    match word {
        "" => return None,
        "None" => return Some(Literal::Null),
        "true" => return Some(Literal::Bool(true)),
        "false" => return Some(Literal::Bool(false)),
        // as rust writes each, and never as SHQL may also spell it
        "inf" | "-inf" | "NaN" if bare == Bare::Float => return parser::nonfinite(word).map(Literal::Float),
        _ => {}
    }
    // a whole number is held exactly or not at all
    let digits = word.strip_prefix('-').unwrap_or(word);
    if digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return word
            .parse::<i128>()
            .map(Literal::from)
            .or_else(|_| word.parse::<u128>().map(Literal::from))
            .ok();
    }
    // a float starts as a number does, so a word that reads as one, such as `inf`, stays a word
    if digits.starts_with(|c: char| c.is_ascii_digit())
        && let Ok(float) = word.parse::<f64>()
    {
        return float.is_finite().then(|| Literal::from(float));
    }
    // a unit variant, a time or an id is written as its text
    Some(Literal::String(word.to_owned()))
}

/// Read the items of a list, a set or a map, past its opening bracket and through its closing one
///
/// # Arguments
///
/// * `rest` - The text left to read
/// * `close` - The closing bracket
/// * `depth` - How many lists and maps it is inside
/// * `bare` - What a float that is not finite is read as
fn debug_items(rest: &mut &str, close: char, depth: usize, bare: Bare) -> Option<Literal> {
    let mut items = Vec::new();
    let mut entries = BTreeMap::new();
    // an empty one is told by its brackets alone
    if let Some(after) = rest.strip_prefix(close) {
        *rest = after;
        return Some(if close == '}' { Literal::Map(entries) } else { Literal::List(items) });
    }
    loop {
        let item = debug_value(rest, depth + 1, bare)?;
        // only a map's items have a value after a colon, and a literal's keys are strings
        if close == '}' && let Some(after) = rest.strip_prefix(": ") {
            *rest = after;
            let Literal::String(key) = item else { return None };
            entries.insert(key, debug_value(rest, depth + 1, bare)?);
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
        (false, true) => Some(Literal::List(items)),
        (true, false) => Some(Literal::Map(entries)),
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
    read_typed(shown, validator)
        .map(|value| WriteField::new(name, value))
        .ok_or_else(|| format!("'{name}' holds a value that cannot be written as SHQL, so its row can be neither edited nor deleted"))
}

/// The row an edit or a delete is of, as an `UPDATE` or a `DELETE` names it and holds it
#[derive(Debug, Clone, PartialEq)]
pub struct EditedRow {
    /// The row's number in its grid
    pub number: u64,
    /// The name of its table
    pub table: String,
    /// Its whole key
    pub key: Vec<WriteField>,
    /// Its filter fields as they were shown, which an edit and a delete are both conditional on
    ///
    /// What else each is held to is its own: an edit the fields it sets, and a delete every other one shown. One that
    /// holds a `NaN` is left out, since a `NaN` equals nothing and a write held to one is always refused.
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
            condition: filters
                .into_iter()
                .map(read)
                .filter(|field| !field.as_ref().is_ok_and(|field| field.value.holds_nan()))
                .collect::<Result<_, _>>()?,
        })
    }

    /// The statement that takes this row out, held to its filter fields and to others of its fields as they were shown
    ///
    /// # Arguments
    ///
    /// * `others` - The fields that are neither of its key nor filters, as they were shown
    #[must_use]
    pub fn delete(&self, others: Vec<WriteField>) -> ParsedWrite {
        // the filter fields come first, as they do in an update
        let mut condition = self.condition.clone();
        condition.extend(others);
        ParsedWrite::Delete(ParsedDelete {
            table: self.table.as_str().into(),
            key: self.key.clone(),
            condition,
        })
    }
}

/// The statement that reads a row by its key
///
/// # Arguments
///
/// * `table` - The name of the row's table
/// * `key` - Its whole key
#[must_use]
pub fn select_row(table: &str, key: &[WriteField]) -> String {
    let key: Vec<String> = key.iter().map(|field| format!("{} = {}", field.name, parser::literal(&field.value))).collect();
    format!("SELECT * FROM {table} WHERE {}", key.join(" AND "))
}

/// A cell being edited
#[derive(Debug, Clone)]
pub struct CellEditor {
    /// The row the cell is in
    row: EditedRow,
    /// The cell's column, by its place in the grid
    column: usize,
    /// The value the grid shows, if it could be read
    shown: Option<Literal>,
    /// The value as it is typed
    typed: ValueEditor,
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
        shown: Option<Literal>,
        staged: Option<Literal>,
    ) -> Self {
        // start from what the cell says now
        let typed = ValueEditor::open(info, validator, staged.or_else(|| shown.clone()));
        CellEditor { row, column, shown, typed }
    }

    /// The number of the row and the place of the column of the cell
    #[must_use]
    pub fn cell(&self) -> (u64, usize) {
        (self.row.number, self.column)
    }

    /// The value as it is typed
    #[must_use]
    pub fn typed(&self) -> &ValueEditor {
        &self.typed
    }

    /// The value as it is typed, to type in
    pub fn typed_mut(&mut self) -> &mut ValueEditor {
        &mut self.typed
    }

    /// What is being edited, as it is said under the rows
    #[must_use]
    pub fn describe(&self) -> String {
        format!("editing {}, which takes {}", self.typed.field(), self.typed.takes())
    }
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
    /// The value it was shown holding, which its update is held to, if that could be read
    shown: Option<Literal>,
    /// What has become of it
    state: EditState,
}

impl Edit {
    /// The value the cell is to hold
    #[must_use]
    pub fn value(&self) -> &Literal {
        &self.set.value
    }

    /// What has become of it
    #[must_use]
    pub fn state(&self) -> &EditState {
        &self.state
    }
}

/// What came of one row's `UPDATE`, or of its `INSERT`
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
        if !editor.typed.touched() {
            return Ok(());
        }
        let value = match editor.typed.value() {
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
            set: WriteField::new(editor.typed.field(), value),
            shown: editor.shown,
            state: EditState::Staged,
        });
        Ok(())
    }

    /// Drop the last edit staged, returning whether there was one
    pub fn undo(&mut self) -> bool {
        self.stack.pop().is_some()
    }

    /// The `UPDATE` of each edited row, in the order the rows were first edited, held to its row's filter fields and to
    /// the value each field it sets was shown holding
    ///
    /// A field whose shown value could not be read or holds a `NaN`, which equals nothing, is set without being held to anything: its update's `SET` names it
    /// and its `IF` does not, which is how the preview tells it.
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
            let update = &mut updates[at].1;
            // hold the field to what it was shown holding, once, whether it is a filter field already or edited twice
            if let Some(shown) = edit.shown.as_ref().filter(|shown| !shown.holds_nan())
                && update.condition.iter().all(|field| field.name != edit.set.name)
            {
                update.condition.push(WriteField::new(edit.set.name.as_str(), shown.clone()));
            }
            // a later edit of a cell takes the place of an earlier
            let set = &mut update.set;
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
        let round = Round::sent("update", "updated", rows);
        let id = round.id();
        self.round = Some(round);
        id
    }

    /// When the updates being sent were, and what to say of them, if any are
    #[must_use]
    pub fn sending(&self) -> Option<(Instant, String)> {
        self.round.as_ref().map(Round::sending)
    }

    /// Whether an outcome is of the updates being waited for
    ///
    /// # Arguments
    ///
    /// * `round` - The round it came under
    #[must_use]
    pub fn waits_for(&self, round: Uuid) -> bool {
        self.round.as_ref().is_some_and(|waited| waited.id() == round)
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
        round.answered(!matches!(outcome, EditOutcome::Failed(_)), trouble);
        if let EditOutcome::Failed(why) = outcome {
            for edit in self.stack.iter_mut().filter(|edit| edit.row.number == number) {
                edit.state = EditState::Refused(why.clone());
            }
        } else {
            self.drop_row(number);
        }
        // the rest are still waited for
        if self.stack.iter().any(|edit| edit.state == EditState::Sending) {
            return None;
        }
        self.round.take().map(Round::summary)
    }

    /// Drop every edit of a row
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number
    pub fn drop_row(&mut self, number: u64) {
        self.stack.retain(|edit| edit.row.number != number);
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
    use shoal::shared::queries::parser::make_validator;
    use std::collections::BTreeSet;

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
            assert_eq!(read_debug(&text), Some(value.into()), "{text}");
        }
        // and an integer JSON has no number for, wherever it is (F183)
        let wide = u128::from(u64::MAX) + 1;
        for (text, value) in [
            (format!("{:?}", u128::MAX), Literal::from(u128::MAX)),
            (format!("{:?}", Some(i128::MIN)), Literal::from(i128::MIN)),
            (format!("{:?}", [1, wide]), Literal::List(vec![Literal::from(1u8), Literal::from(wide)])),
        ] {
            assert_eq!(read_debug(&text), Some(value), "{text}");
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
            "340282366920938463463374607431768211456",
            "1e999",
            nested.as_str(),
        ] {
            assert_eq!(read_debug(text), None, "{text}");
        }
        // what no digits write is left a word where nothing says what type it is of
        for text in ["NaN", "inf", "-inf"] {
            assert_eq!(read_debug(text), Some(Literal::from(text)));
        }
    }

    /// An infinity and a `NaN` are floats where the field's type takes one, and the names of variants where it takes those (F184)
    #[test]
    fn a_nonfinite_float_is_read_by_its_fields_type() {
        let read = |text: &str, validator| read_typed(text, Some(validator)).map(|value| parser::literal(&value));
        for (text, literal) in [("inf", "inf"), ("-inf", "-inf"), ("NaN", "NaN"), ("Some(-inf)", "-inf"), ("2.5", "2.5")] {
            assert_eq!(read(text, make_validator::<Option<f32>>()).as_deref(), Some(literal), "{text}");
        }
        let list = format!("{:?}", [f64::INFINITY, 1.0, f64::NAN]);
        assert_eq!(read(&list, make_validator::<Vec<f64>>()).as_deref(), Some("[inf, 1.0, NaN]"));
        // a type that takes the word takes it still, and one that takes neither refuses both
        let word: TypeValidator = |value| match value {
            Literal::String(_) => Ok("Odd".to_owned()),
            _ => Err("no variant".to_owned()),
        };
        assert_eq!(read("NaN", word).as_deref(), Some("'NaN'"));
        assert_eq!(read("inf", make_validator::<u64>()), None);
        // SHQL's other spellings are nothing rust writes a float as
        assert_eq!(read("Infinity", make_validator::<f64>()), None);
    }

    /// No write is held to a `NaN`, which equals nothing, while an infinity is held to as any value is, and a `NaN` typed over
    /// a `NaN` is no edit (F184)
    #[test]
    fn no_write_is_held_to_a_nan() {
        let float: TypeValidator = make_validator::<f64>();
        let row = |low| EditedRow::read(1, "Gauge", [("id", "1", None)], [("low", low, Some(float))]).expect("a row that reads");
        let info = ColumnInfo::of::<f64>("high", &[]);
        // what an edit of a cell from one value to another is sent as
        let sent = |low, shown: f64, typed: &str| {
            let mut editor = CellEditor::open(row(low), 2, &info, float, Some(Literal::from(shown)), None);
            editor.typed.clear_text();
            typed.chars().for_each(|c| editor.typed_mut().type_char(c));
            let mut edits = Edits::default();
            edits.stage(editor).expect("a float");
            edits.updates().iter().map(|(_, update)| update.to_string()).collect::<Vec<_>>()
        };
        assert_eq!(sent("-inf", f64::INFINITY, "1.5"), ["UPDATE Gauge SET high = 1.5 WHERE id = 1 IF low = -inf AND high = inf"]);
        assert_eq!(sent("NaN", f64::NAN, "-inf"), ["UPDATE Gauge SET high = -inf WHERE id = 1"]);
        assert!(sent("1.0", f64::NAN, "nan").is_empty() && sent("1.0", f64::INFINITY, "Infinity").is_empty());
        assert_eq!(row("NaN").delete(Vec::new()).to_string(), "DELETE FROM Gauge WHERE id = 1");
    }
}
