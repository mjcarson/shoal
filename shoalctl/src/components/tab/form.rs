//! The form a row is inserted from: a line a field of its table, each typed and checked as a cell is
//!
//! A form is blank, or filled from a row of a grid. It sends nothing: it makes the `INSERT` its tab previews and sends.
//! A field it knows no value of is never guessed at, so a copy of a row whose answer lacks a field asks for that field,
//! even one that may be null.

use ratatui::{
    Frame,
    layout::Rect,
    style::Modifier,
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use shoal::serde_json::Value;
use shoal::shared::queries::parser::{ColumnInfo, ColumnRole, ParsedInsert, ParsedWrite, TypeValidator, WriteField};
use std::time::Instant;
use unicode_width::UnicodeWidthStr;
use uuid::Uuid;

use super::edits::read_debug;
use super::grid::{COLUMN_CAP, CellKind, Note, cut, draw_editor, pad, value_text};
use super::running;
use super::value::ValueEditor;
use crate::keymap::Action;
use crate::theme::{Role, Theme};

/// What is said to a change of a form whose insert is being sent
pub(super) const STILL_INSERTING: &str = "the insert is being sent: wait for it, or cancel to stop waiting";

/// A field of a form
#[derive(Debug, Clone)]
pub struct FormField {
    /// The field, as the schema describes it
    info: ColumnInfo,
    /// Its value as it is typed
    typed: ValueEditor,
    /// Whether it began with a value, which is what it holds until another is typed
    holds: bool,
    /// Why the row it is copied from gave it no value, if it gave none
    lost: Option<&'static str>,
}

impl FormField {
    /// A field with no value yet
    ///
    /// # Arguments
    ///
    /// * `info` - The field
    /// * `validator` - What judges a value of its type
    fn blank(info: ColumnInfo, validator: TypeValidator) -> Self {
        let typed = ValueEditor::open(&info, validator, None);
        FormField { info, typed, holds: false, lost: None }
    }

    /// A field with the value a row shows for it
    ///
    /// # Arguments
    ///
    /// * `info` - The field
    /// * `validator` - What judges a value of its type
    /// * `shown` - The text the row shows for it, if its answer has the field
    fn copied(info: ColumnInfo, validator: TypeValidator, shown: Option<&str>) -> Self {
        let read = shown.and_then(read_debug).filter(|value| validator(value).is_ok());
        // a value there is no telling is asked for, whether the field may be null or not
        let lost = match (shown, &read) {
            (_, Some(_)) => None,
            (None, None) => Some("is not in the answer the row was copied from"),
            (Some(_), None) => Some("holds a value that cannot be written as SHQL in the row it was copied from"),
        };
        let holds = read.is_some();
        let typed = ValueEditor::open(&info, validator, read);
        FormField { info, typed, holds, lost }
    }

    /// The value the field is given, nothing where it may be left out, or why it cannot be inserted as it is
    ///
    /// # Errors
    ///
    /// A field that needs a value and has none, or whose text is no value of its type.
    pub fn given(&self) -> Result<Option<&Value>, String> {
        if self.typed.touched() || self.holds {
            return self.typed.value().map(Some).map_err(str::to_owned);
        }
        let (name, takes) = (self.info.name, self.typed.takes());
        if let Some(lost) = self.lost {
            return Err(format!("{name} {lost}, so it needs a value: it takes {takes}"));
        }
        if self.info.optional { Ok(None) } else { Err(format!("{name} needs a value: it takes {takes}")) }
    }

    /// Draw the field's value where it is not the one being typed in
    ///
    /// # Arguments
    ///
    /// * `width` - The room there is for it
    /// * `theme` - What it is drawn in
    fn draw(&self, width: usize, theme: &Theme) -> Span<'static> {
        match self.given() {
            Ok(Some(value)) => {
                let (kind, text) = value_text(value);
                // empty text would look like a field nobody filled in
                let text = if text.is_empty() { "''".to_owned() } else { text };
                let style = match kind {
                    CellKind::Null => theme.fg(Role::Null).add_modifier(Modifier::ITALIC),
                    CellKind::Number | CellKind::Text => theme.fg(Role::Text),
                };
                Span::styled(cut(&text, false, width), style)
            }
            Ok(None) => Span::styled(cut("left out", false, width), theme.fg(Role::Muted)),
            // text that is no value is shown as it was typed
            Err(_) if self.typed.touched() => {
                Span::styled(cut(self.typed.text().0, false, width), theme.fg(Role::Error))
            }
            Err(_) => Span::styled(cut("needs a value", false, width), theme.fg(Role::Warning)),
        }
    }
}

/// A row being filled in, to be inserted
#[derive(Debug, Clone)]
pub struct Form {
    /// The name of the table it goes in
    table: String,
    /// The number of the row it was copied from, if it was
    copied: Option<u64>,
    /// Every field of the table, in the order it declares them
    fields: Vec<FormField>,
    /// The place of the field being typed in
    at: usize,
    /// Whether the row goes in only if no row has its key
    if_absent: bool,
    /// Whether what was typed was said to be about to be dropped
    closing: bool,
    /// The insert being sent and when it was, if it is
    sent: Option<(Uuid, Instant)>,
    /// What is said under the fields, until the next key
    note: Option<Note>,
}

impl Form {
    /// Open a form on some fields
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table
    /// * `copied` - The number of the row it is copied from, if it is
    /// * `fields` - The table's fields
    fn open(table: &str, copied: Option<u64>, fields: Vec<FormField>) -> Self {
        // the first field with something to fill in, or the first of all
        let at = fields.iter().position(|field| field.given().is_err()).unwrap_or(0);
        Form { table: table.to_owned(), copied, fields, at, if_absent: true, closing: false, sent: None, note: None }
    }

    /// A form with no value in any field
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table
    /// * `columns` - Its fields and what judges each one's type
    #[must_use]
    pub fn blank(table: &str, columns: Vec<(ColumnInfo, TypeValidator)>) -> Self {
        let fields = columns.into_iter().map(|(info, validator)| FormField::blank(info, validator)).collect();
        Self::open(table, None, fields)
    }

    /// A form with the values a row shows
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table
    /// * `columns` - Its fields and what judges each one's type
    /// * `number` - The row's number in its grid
    /// * `shown` - What the row shows for a field, by the field's name
    #[must_use]
    pub fn copy<'a, F>(table: &str, columns: Vec<(ColumnInfo, TypeValidator)>, number: u64, shown: F) -> Self
    where
        F: Fn(&str) -> Option<&'a str>,
    {
        let fields = columns
            .into_iter()
            .map(|(info, validator)| {
                let shown = shown(info.name);
                FormField::copied(info, validator, shown)
            })
            .collect();
        Self::open(table, Some(number), fields)
    }

    /// The name of the table the row goes in
    #[must_use]
    pub fn table(&self) -> &str {
        &self.table
    }

    /// The name of the field being typed in
    #[must_use]
    pub fn field(&self) -> &str {
        self.fields.get(self.at).map_or("", |field| field.info.name)
    }

    /// What is said under the fields, if anything is
    #[must_use]
    pub fn note(&self) -> Option<&Note> {
        self.note.as_ref()
    }

    /// Say something under the fields, until the next key
    ///
    /// # Arguments
    ///
    /// * `text` - What went wrong
    pub fn say<T: Into<String>>(&mut self, text: T) {
        self.note = Some(Note { text: text.into(), problem: true });
    }

    /// Whether anything can be changed, saying why not where the insert is being sent
    fn open_to_change(&mut self) -> bool {
        // whatever was said was of the key before
        self.note = None;
        if self.sent.is_some() {
            self.say(STILL_INSERTING);
            return false;
        }
        self.closing = false;
        true
    }

    /// Type a character in the field being typed in
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        if self.open_to_change()
            && let Some(field) = self.fields.get_mut(self.at)
        {
            field.typed.type_char(c);
        }
    }

    /// Move to another field, stopping at the first and the last
    ///
    /// # Arguments
    ///
    /// * `down` - How many fields to move down by, or up if negative
    pub fn step(&mut self, down: isize) {
        self.note = None;
        self.closing = false;
        self.at = self.at.saturating_add_signed(down).min(self.fields.len().saturating_sub(1));
    }

    /// Do what an action does to the form, returning whether it does anything to it
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
        match action {
            Action::NextField => self.step(1),
            Action::PreviousField => self.step(-1),
            // let the insert replace a row that has its key, or not
            Action::ToggleReplace => {
                if self.open_to_change() {
                    self.if_absent = !self.if_absent;
                }
            }
            Action::SetNull => {
                if self.open_to_change()
                    && let Some(field) = self.fields.get_mut(self.at)
                {
                    match field.typed.set_null() {
                        // what is typed after this is a value of its own
                        Ok(()) => field.typed.clear_text(),
                        Err(why) => self.say(why),
                    }
                }
            }
            Action::DeleteBefore
            | Action::DeleteAt
            | Action::CursorLeft
            | Action::CursorRight
            | Action::CursorStart
            | Action::CursorEnd => {
                if self.open_to_change()
                    && let Some(field) = self.fields.get_mut(self.at)
                {
                    // nothing left to erase in a field of text makes it empty text, which is a value
                    if action == Action::DeleteBefore && field.typed.text().0.is_empty() && field.typed.takes_any_text() {
                        field.typed.judge();
                    } else {
                        field.typed.edit(action);
                    }
                }
            }
            // this action is not of a form
            _ => return false,
        }
        true
    }

    /// Whether the form may be closed: at once with nothing typed, and otherwise the second time in a row
    pub fn close(&mut self) -> bool {
        self.note = None;
        if self.sent.is_some() {
            self.say(STILL_INSERTING);
            return false;
        }
        if self.closing || !self.fields.iter().any(|field| field.typed.touched()) {
            return true;
        }
        self.closing = true;
        self.say("what was typed here is dropped if this is pressed again");
        false
    }

    /// The `INSERT` of the row as it is filled in
    ///
    /// # Errors
    ///
    /// The first field that needs a value or whose text is none, which is then the one typed in, said under the fields.
    pub fn insert(&mut self) -> Result<ParsedWrite, String> {
        let mut fields = Vec::with_capacity(self.fields.len());
        for (at, field) in self.fields.iter().enumerate() {
            match field.given() {
                Ok(Some(value)) => fields.push(WriteField::new(field.info.name, value.clone())),
                // one that may be null and was never filled in goes unnamed
                Ok(None) => {}
                Err(why) => {
                    self.at = at;
                    self.say(why.clone());
                    return Err(why);
                }
            }
        }
        Ok(ParsedWrite::Insert(ParsedInsert { table: self.table.as_str().into(), fields, if_absent: self.if_absent }))
    }

    /// The row's whole key, which it is read back by
    #[must_use]
    pub fn key(&self) -> Vec<WriteField> {
        self.fields
            .iter()
            .filter(|field| field.info.has_role(ColumnRole::Partition) || field.info.has_role(ColumnRole::Sort))
            .map(|field| WriteField::new(field.info.name, field.typed.value().cloned().unwrap_or(Value::Null)))
            .collect()
    }

    /// Mark the insert as sent, returning what its outcome comes under
    pub fn sent(&mut self) -> Uuid {
        let id = Uuid::new_v4();
        self.note = None;
        self.sent = Some((id, Instant::now()));
        id
    }

    /// When the insert being sent was, and what to say of it, if it is
    #[must_use]
    pub fn sending(&self) -> Option<(Instant, String)> {
        self.sent.map(|(_, since)| (since, format!("inserting into {}...", self.table)))
    }

    /// Whether an outcome is of the insert being waited for
    ///
    /// # Arguments
    ///
    /// * `sent` - What it came under
    #[must_use]
    pub fn waits_for(&self, sent: Uuid) -> bool {
        self.sent.is_some_and(|(id, _)| id == sent)
    }

    /// Take the insert as answered with why it did not land, the form left as it was filled in
    ///
    /// # Arguments
    ///
    /// * `why` - Why it did not
    pub fn refuse(&mut self, why: String) {
        self.sent = None;
        self.say(why);
    }

    /// Stop waiting for the insert being sent, which may still land, returning whether one was
    pub fn stop_waiting(&mut self) -> bool {
        if self.sent.is_none() {
            return false;
        }
        self.refuse("stopped waiting: the insert may still be applied".to_owned());
        true
    }

    /// The line under the fields: what went wrong, or what the field being typed in takes
    ///
    /// # Arguments
    ///
    /// * `theme` - What it is drawn in
    fn last_line(&self, theme: &Theme) -> Line<'static> {
        let problem = theme.fg(Role::Error);
        if let Some(note) = &self.note {
            return Line::styled(note.text.clone(), problem);
        }
        let Some(field) = self.fields.get(self.at) else { return Line::default() };
        if field.typed.touched()
            && let Some(why) = field.typed.problem()
        {
            return Line::styled(why.to_owned(), problem);
        }
        let mut said = format!("{} takes {}", field.info.name, field.typed.takes());
        // how to give the values that nothing typed is
        if field.info.optional {
            said.push_str(", Ctrl-n for null");
        }
        if field.typed.takes_any_text() && field.typed.text().0.is_empty() {
            said.push_str(", Backspace for empty text");
        }
        Line::styled(said, theme.fg(Role::Warning))
    }

    /// Draw the form: what becomes of a row with its key, a line a field, and what the one typed in takes
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    pub fn draw(&self, frame: &mut Frame, area: Rect, border: Role, theme: &Theme) {
        let inner = usize::from(area.width.saturating_sub(2));
        // each part of a field's line is as wide as its widest, up to a column's cap
        let widest = |part: fn(&FormField) -> String| {
            self.fields.iter().map(|field| part(field).width()).max().unwrap_or(0).min(COLUMN_CAP)
        };
        let (name, takes, roles): (fn(&FormField) -> String, fn(&FormField) -> String, fn(&FormField) -> String) = (
            |field| field.info.name.to_owned(),
            |field| field.typed.takes().to_owned(),
            |field| field.info.roles.iter().map(ToString::to_string).collect::<Vec<_>>().join(", "),
        );
        let widths = [widest(name), widest(takes), widest(roles)];
        // what is left of the line past those, a gap after each, is the value's
        let room = inner.saturating_sub(widths.iter().sum::<usize>() + 6).max(1);
        // the border, the line over the fields and the one under them take four lines, and the field typed in is
        // always among those shown
        let height = usize::from(area.height.saturating_sub(4)).max(1);
        let first = (self.at + 1).saturating_sub(height);
        let held = match self.if_absent {
            true => "IF NOT EXISTS: refused if a row already has this key (Ctrl-r to replace it instead)",
            false => "a row that already has this key is replaced (Ctrl-r to refuse instead)",
        };
        let mut lines = vec![Line::styled(held, if self.if_absent { theme.fg(Role::Muted) } else { theme.fg(Role::Error) })];
        for (at, field) in self.fields.iter().enumerate().skip(first).take(height) {
            let part = |text: String, width: usize| pad(cut(&text, false, width), width, false) + "  ";
            let mut spans = vec![
                Span::styled(part(name(field), widths[0]), theme.fg(Role::Header).add_modifier(Modifier::BOLD)),
                Span::styled(part(takes(field), widths[1]), theme.fg(Role::Muted)),
                Span::styled(part(roles(field), widths[2]), theme.fg(Role::Muted)),
            ];
            let text = field.typed.text().0;
            if at != self.at {
                spans.push(field.draw(room, theme));
            } else if text.is_empty() {
                // the cursor, and what the field holds with no text in it
                spans.extend(draw_editor(&field.typed, 1, theme));
                spans.push(field.draw(room.saturating_sub(1), theme));
            } else {
                spans.extend(draw_editor(&field.typed, room, theme));
            }
            lines.push(Line::from(spans));
        }
        lines.push(self.last_line(theme));
        // whose copy it is, and how long its insert has been waited for
        let mut title = format!("Insert into {}", self.table);
        if let Some(number) = self.copied {
            title.push_str(&format!(", a copy of row {number}"));
        }
        if let Some((since, said)) = self.sending() {
            let ran = since.elapsed();
            title.push_str(&format!(" ({said} {} {})", running::spinner(ran), running::time(ran)));
        }
        let block = Block::default().borders(Borders::ALL).title(title).border_style(theme.fg(border));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}
