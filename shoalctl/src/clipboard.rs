//! A selection of a grid's rows copied to the user's clipboard, as TSV, CSV, JSON or the `INSERT`s that write them
//!
//! It is sent by OSC 52, a sequence the terminal takes out of what is drawn on it and puts in the clipboard of the machine it runs on. So it
//! reaches the user's own clipboard over ssh, where a program on this side has none of theirs to write to.
//!
//! # Invariants
//!
//! **A copy is whole or is not made.** A terminal drops a sequence longer than it takes, or cuts it, and says neither, so one past
//! [`ClipboardLimit`] is refused before a byte of it is written.

use crossterm::Command;
use crossterm::clipboard::CopyToClipboard;
use serde::Deserialize;
use shoal::shared::queries::parser::{ColumnInfo, ParsedInsert, ParsedWrite, WriteField};
use std::io::{self, Write, stdout};

use crate::components::grouped;
use crate::exports::{Cell, Field, Format, RowWriter};
use crate::keymap::Action;

/// What a selection is copied as
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyAs {
    /// Its values alone, a tab between two of a row
    Tsv,
    /// A line of the columns' names, then a line a row
    Csv,
    /// One array of an object a row
    Json,
    /// An `INSERT` a row, each of the whole row
    Inserts,
}

impl CopyAs {
    /// What an action copies a selection as, if it copies one
    ///
    /// # Arguments
    ///
    /// * `action` - The action
    #[must_use]
    pub fn of(action: Action) -> Option<Self> {
        match action {
            Action::CopyTsv => Some(CopyAs::Tsv),
            Action::CopyCsv => Some(CopyAs::Csv),
            Action::CopyJson => Some(CopyAs::Json),
            Action::CopyInserts => Some(CopyAs::Inserts),
            _ => None,
        }
    }

    /// What it is called where a copy is told of
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            CopyAs::Tsv => "TSV",
            CopyAs::Csv => "CSV",
            CopyAs::Json => "JSON",
            CopyAs::Inserts => "INSERTs",
        }
    }
}

/// A selection as the text it is copied as
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Copied {
    /// The text
    pub text: String,
    /// What was selected, as it is told of
    pub what: String,
}

/// Write a value of TSV, quoted only where it would otherwise be read as more than one value
///
/// # Arguments
///
/// * `text` - The value
/// * `out` - Where to
fn tsv_value(text: &str, out: &mut String) {
    // a quote elsewhere than at the start is read as itself
    if !text.starts_with('"') && !text.contains(['\t', '\n', '\r']) {
        out.push_str(text);
        return;
    }
    out.push('"');
    out.push_str(&text.replace('"', "\"\""));
    out.push('"');
}

/// Rows as TSV: their values alone, a line a row, and one value alone as its bare text
///
/// # Arguments
///
/// * `fields` - The columns
/// * `rows` - The rows, each a value a column as it arrived
fn tsv(fields: &[Field], rows: &[&[String]]) -> String {
    // a null is nothing at all, as in a spreadsheet's empty cell
    let read = |field: &Field, shown: &str| match field.read(shown) {
        Cell::Null => String::new(),
        Cell::Text(text) | Cell::Json(text) => text,
    };
    // nothing is beside one value for it to be told from, so it is copied as it is
    if let ([field], [[shown]]) = (fields, rows) {
        return read(field, shown);
    }
    let mut out = String::new();
    for (at, row) in rows.iter().enumerate() {
        // no line's end follows the last row, which a shell it is pasted in would run
        if at > 0 {
            out.push('\n');
        }
        for (at, (field, shown)) in fields.iter().zip(row.iter()).enumerate() {
            if at > 0 {
                out.push('\t');
            }
            tsv_value(&read(field, shown), &mut out);
        }
    }
    out
}

/// Rows as the text they are copied as, but for `INSERT`s, which [`inserts`] writes
///
/// # Arguments
///
/// * `copy_as` - What to copy them as
/// * `fields` - The columns
/// * `rows` - The rows, each a value a column as it arrived
pub(crate) fn values(copy_as: CopyAs, fields: Vec<Field>, rows: &[&[String]]) -> String {
    let format = match copy_as {
        CopyAs::Csv => Format::Csv,
        CopyAs::Json => Format::Json,
        CopyAs::Tsv | CopyAs::Inserts => return tsv(&fields, rows),
    };
    // these are what an export's file of the same rows holds
    let mut writer = RowWriter::new(format, fields);
    let mut out = Vec::new();
    writer.start(&mut out);
    for row in rows {
        writer.row(row, &mut out);
    }
    writer.end(&mut out);
    String::from_utf8_lossy(&out).into_owned()
}

/// The first field of a table that an answer does not show, without which none of its rows can be written again
///
/// # Arguments
///
/// * `columns` - The table's fields
/// * `fields` - The answer's columns
pub(crate) fn missing(columns: &[ColumnInfo], fields: &[Field]) -> Option<&'static str> {
    columns.iter().map(|info| info.name).find(|name| fields.iter().all(|field| field.name != *name))
}

/// Rows as the `INSERT`s that write them, a statement a row
///
/// Each replaces a row that has its key, so what is written is the rows as they were copied.
///
/// # Arguments
///
/// * `table` - The rows' table
/// * `columns` - The table's fields
/// * `fields` - The columns of the rows
/// * `rows` - The rows, each by its number and a value a column as it arrived
///
/// # Errors
///
/// A field that is not shown or a value that cannot be written as SHQL, by the field's name.
pub(crate) fn inserts(table: &str, columns: &[ColumnInfo], fields: &[Field], rows: &[(u64, &[String])]) -> Result<String, String> {
    if let Some(name) = missing(columns, fields) {
        return Err(format!("this answer does not show '{name}', and a row of {table} is written whole: select every field of it"));
    }
    let mut out = String::new();
    for (number, row) in rows {
        // the fields are named in the table's order, whichever the answer has them in
        let named = columns.iter().map(|info| {
            let shown = fields.iter().zip(row.iter()).find(|(field, _)| field.name == info.name);
            shown
                .and_then(|(field, shown)| field.value(shown))
                .map(|value| WriteField::new(info.name, value))
                .ok_or_else(|| format!("'{}' of row {number} holds a value that cannot be written as SHQL", info.name))
        });
        let fields = named.collect::<Result<Vec<_>, _>>()?;
        let insert = ParsedWrite::Insert(ParsedInsert { table: table.into(), fields, if_absent: false });
        out.push_str(&format!("{insert};\n"));
    }
    Ok(out)
}

/// The longest sequence a terminal is sent to copy something, in bytes
///
/// It is held to the sequence and not the text in it, a third shorter, since that is what a terminal counts. None at all copies nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct ClipboardLimit(pub usize);

impl Default for ClipboardLimit {
    /// The bound most terminals that have one are known by, which is about 75 KB of text
    fn default() -> Self {
        Self(100_000)
    }
}

/// Why tmux would drop a copy, by what its `set-clipboard` is, if it would
///
/// # Arguments
///
/// * `option` - The option's value, as tmux prints it
fn dropped_by_tmux(option: &str) -> Option<String> {
    let option = option.trim();
    // nothing is known where it printed nothing, and a copy is then sent
    (!option.is_empty() && option != "on").then(|| {
        format!("tmux drops what a program copies while its set-clipboard is {option}: run `tmux set -s set-clipboard on`")
    })
}

/// The user's clipboard, by way of the terminal
pub struct Clipboard {
    /// The terminal
    out: Box<dyn Write + Send>,
    /// The longest sequence it is sent
    limit: ClipboardLimit,
    /// Whether tmux is between this and the terminal
    in_tmux: bool,
}

impl Default for Clipboard {
    /// A clipboard nothing reaches, for a UI that is given no terminal
    fn default() -> Self {
        Self::new(Box::new(io::sink()), ClipboardLimit::default())
    }
}

impl Clipboard {
    /// A clipboard written to through something
    ///
    /// # Arguments
    ///
    /// * `out` - What takes the sequences
    /// * `limit` - The longest it is sent
    #[must_use]
    pub fn new(out: Box<dyn Write + Send>, limit: ClipboardLimit) -> Self {
        Clipboard { out, limit, in_tmux: false }
    }

    /// The clipboard of the terminal this program runs in
    ///
    /// # Arguments
    ///
    /// * `limit` - The longest sequence it is sent
    #[must_use]
    pub fn of_terminal(limit: ClipboardLimit) -> Self {
        let in_tmux = std::env::var_os("TMUX").is_some_and(|socket| !socket.is_empty());
        Clipboard { in_tmux, ..Self::new(Box::new(stdout()), limit) }
    }

    /// Copy some text, whole or not at all
    ///
    /// A terminal says nothing back, so this only tells that it was sent.
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    ///
    /// # Errors
    ///
    /// When it is past the limit, tmux would drop it, or the terminal cannot be written to.
    pub fn copy(&mut self, text: &str) -> Result<(), String> {
        let mut sequence = String::new();
        CopyToClipboard::to_clipboard_from(text).write_ansi(&mut sequence).map_err(|error| error.to_string())?;
        if sequence.len() > self.limit.0 {
            let (size, limit) = (grouped(sequence.len() as u64), grouped(self.limit.0 as u64));
            return Err(format!("it takes {size} bytes to send, past clipboard_limit's {limit}"));
        }
        // asked each time, since the option is changed while this runs
        if self.in_tmux {
            let asked = std::process::Command::new("tmux").args(["show-options", "-sv", "set-clipboard"]).output();
            let option = asked.map(|asked| String::from_utf8_lossy(&asked.stdout).into_owned()).unwrap_or_default();
            if let Some(why) = dropped_by_tmux(&option) {
                return Err(why);
            }
        }
        // between two frames, so it is never in the midst of one
        self.out.write_all(sequence.as_bytes()).and_then(|()| self.out.flush()).map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::components::Written;

    /// A terminal that keeps what it is sent
    #[derive(Clone, Default)]
    struct Kept(Arc<Mutex<Vec<u8>>>);

    impl Write for Kept {
        /// Keep some bytes
        ///
        /// # Arguments
        ///
        /// * `bytes` - The bytes
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        /// Nothing waits to be written
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A column of a table's field
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    fn field(name: &str) -> Field {
        Field { name: name.to_owned(), written: Written::Debug, validator: None }
    }

    /// A value is quoted only where a tab, a line's end or a quote at its start would have it read as something else
    #[test]
    fn a_value_is_quoted_only_where_it_must_be() {
        for (value, written) in [
            ("plain", "plain"),
            ("say \"hi\"", "say \"hi\""),
            ("a, b", "a, b"),
            ("\"quoted\"", "\"\"\"quoted\"\"\""),
            ("a\tb", "\"a\tb\""),
            ("two\nlines", "\"two\nlines\""),
            ("", ""),
        ] {
            let row = ["1".to_owned(), format!("{value:?}")];
            assert_eq!(tsv(&[field("id"), field("v")], &[&row]), format!("1\t{written}"));
            // and one value alone is never quoted
            assert_eq!(tsv(&[field("v")], &[&row[1..]]), value);
        }
        let null = ["None".to_owned(), "7".to_owned()];
        assert_eq!(tsv(&[field("a"), field("b")], &[&null, &null]), "\t7\n\t7");
    }

    /// A sequence as long as the limit is sent whole, and one a byte longer is not begun
    #[test]
    fn the_limit_is_of_the_whole_sequence() {
        let text = "x".repeat(300);
        let sent = Kept::default();
        Clipboard::new(Box::new(sent.clone()), ClipboardLimit::default()).copy(&text).expect("it is sent");
        let length = sent.0.lock().unwrap().len();
        assert!(length > 400, "{length} bytes");
        let exact = Kept::default();
        Clipboard::new(Box::new(exact.clone()), ClipboardLimit(length)).copy(&text).expect("it is sent");
        assert_eq!(*exact.0.lock().unwrap(), *sent.0.lock().unwrap());
        let short = Kept::default();
        let refused = Clipboard::new(Box::new(short.clone()), ClipboardLimit(length - 1)).copy(&text);
        assert!(refused.expect_err("it is past the limit").contains(&format!("clipboard_limit's {}", length - 1)));
        assert!(short.0.lock().unwrap().is_empty());
    }

    /// Only a tmux that passes copies on is sent one, and one that says nothing is not guessed at
    #[test]
    fn a_tmux_that_drops_copies_is_named() {
        for option in ["external\n", "off\n"] {
            let why = dropped_by_tmux(option).expect("it would be dropped");
            assert!(why.contains(option.trim()) && why.contains("set-clipboard on"), "{why}");
        }
        assert_eq!(dropped_by_tmux("on\n"), None);
        assert_eq!(dropped_by_tmux(""), None);
    }
}
