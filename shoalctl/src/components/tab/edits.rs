//! The edits staged on a grid's rows: a value typed in its cell, and the `UPDATE`s they make
//!
//! Nothing here draws or sends anything. A grid holds its rows as the text they arrived as, so what an edit is held to, its
//! row's key and its filter fields, is read back out of that text by [`read_typed`]. Each value is written so that it reads
//! back as itself or not at all ([F186](../../../../docs/src/features/typed-grid-values.md)). **What cannot be read is refused
//! and never guessed at**, since a key read wrong is another row.
//!
//! An edit is held to the value it replaces beside its row's filter fields, so what another writer set in between is
//! never written over unseen ([F190](../../../../docs/src/features/conditions-on-any-field.md)). A delete takes the whole
//! row out, so it is held to every field shown.
//!
//! An edit takes its row's key and filter fields as its cell is opened, so it does not need its row afterwards: a
//! scan's grid may let it go.

use shoal::shared::queries::parser::{
    self, ColumnInfo, Literal, ParsedDelete, ParsedUpdate, ParsedWrite, TypeValidator, WriteField, read_typed,
};
use std::time::Instant;
use uuid::Uuid;

use super::round::Round;
use super::value::ValueEditor;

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
    /// What else each is held to is its own: an edit the fields it sets, and a delete every other one shown.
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
    /// A field whose shown value could not be read is set without being held to anything: its update's `SET` names it and its
    /// `IF` does not, which is how the preview tells it.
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
            if let Some(shown) = edit.shown.as_ref()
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
    use shoal::shared::queries::parser::make_validator;

    use super::*;

    /// An edit and a delete are held to a `NaN` as to any value (F185), in a filter field and in the one that is edited, and
    /// a `NaN` typed over a `NaN` is no edit (F184)
    #[test]
    fn a_write_is_held_to_a_nan() {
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
        assert_eq!(sent("NaN", f64::NAN, "-inf"), ["UPDATE Gauge SET high = -inf WHERE id = 1 IF low = NaN AND high = NaN"]);
        assert!(sent("1.0", f64::NAN, "nan").is_empty() && sent("1.0", f64::INFINITY, "Infinity").is_empty());
        assert_eq!(row("NaN").delete(Vec::new()).to_string(), "DELETE FROM Gauge WHERE id = 1 IF low = NaN");
    }
}
