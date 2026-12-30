//! Rows of a CSV or JSON file inserted into a table: shoalctl's own `IMPORT`
//!
//! ```text
//! IMPORT <path> INTO <table> [IF NOT EXISTS]
//! ```
//!
//! [`check`] reads the whole file and binds every row of it, sending nothing. [`run`] reads it again and sends it, in bundles of
//! which several are in flight. Each row is the statement an `INSERT` parses to, with no text between
//! ([F188](../../docs/src/features/shql-writes.md)), so it is held to what a typed one is.
//!
//! # Invariants
//!
//! **Nothing is sent of a file that was not checked.** What [`run`] takes is a [`Checked`], and a file that is another by then, by
//! its length or when it was changed, is refused.
//!
//! **Every row that was sent is told of**: it landed, or it is in the refused file with why, whatever ends the import. What was not
//! sent is told of by its first line.
//!
//! **A row is sent again only where that is safe.** One its node says it never ran is, and one whose fate is not known is only where
//! rows replace: under `IF NOT EXISTS` its second try could be refused for the row its first one left.
//!
//! **Two rows of one key are never in flight together**, so the later of them in the file is the one that stays.
//!
//! How many rows are in flight follows what the cluster takes ([`Pace`]).

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use rkyv::Archive;
use shoal::QuerySuceededOpts;
use shoal::client::{Errors, SendOptions, Shoal, ShqlParseError};
use shoal::serde_json::value::RawValue;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::queries::parser::{self, ColumnRole, Literal, ParsedInsert, ParsedWrite, TypeValidator, WriteField};
use shoal::traits::QuerySupport;
use std::collections::HashSet;
use std::fs::{File, Metadata};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{mpsc, watch};
use tracing::{Level, event};

use crate::components::{count, grouped, path_typed};
use crate::exports::Format;
use crate::script::asked;

pub mod pace;
pub mod rows;

use pace::{Overload, Pace};
use rows::{Broken, Cell, Held, Object, RefusedFile, Row, RowReader, read_json};

/// How many rows a bundle holds at most, as decided with the user (2026-12-24)
pub const ROWS_A_BUNDLE: usize = 100;

/// How much of a file a bundle holds at most, unless one row is more
const BUNDLE_BYTES: usize = 1 << 20;

/// How much of a file is in flight at most, unless one row is more, so that wide rows do not fill memory
const FLIGHT_BYTES: usize = 64 << 20;

/// How long a row its node did not take is sent again for, what it waits for other rows not counted
const PATIENCE: Duration = Duration::from_secs(30);

/// How long is waited before a row is first sent again
const PAUSE_FIRST: Duration = Duration::from_millis(20);

/// The longest that is waited before a row is sent again
const PAUSE_CAP: Duration = Duration::from_millis(500);

/// How many of the rows that cannot be read are named, the refused file having every one where they are skipped
const NAMED: usize = 3;

/// The word an import begins with
const IMPORT: &str = "IMPORT";

/// The column that says why a row was refused, which an import skips
const REFUSAL: &str = "refusal";

/// The same where the table has a field of that name
const REFUSAL_TOO: &str = "refusal (2)";

/// An `IMPORT`, as it was written
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Import {
    /// The file
    pub path: PathBuf,
    /// What its extension says it is written as
    pub format: Format,
    /// The table its rows go in
    pub table: String,
    /// Whether a row goes in only if none has its key, rather than in place of one that has
    pub if_absent: bool,
}

/// Where a part of a text begins in it
///
/// # Arguments
///
/// * `text` - The text
/// * `part` - A slice of it
fn offset(text: &str, part: &str) -> usize {
    part.as_ptr() as usize - text.as_ptr() as usize
}

/// Take a word off the front of some text, in any case, returning what is after it and the space that follows
///
/// # Arguments
///
/// * `text` - The text
/// * `word` - The word
fn after_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let rest = text.get(..word.len()).filter(|found| found.eq_ignore_ascii_case(word)).map(|_| &text[word.len()..])?;
    // a longer word is another
    (rest.is_empty() || rest.starts_with(char::is_whitespace)).then(|| rest.trim_start())
}

/// Part the path of an import from what is after its `INTO`
///
/// # Arguments
///
/// * `rest` - What is after `IMPORT`
fn parted(rest: &str) -> Option<(String, &str)> {
    if let Some(quoted) = rest.strip_prefix('\'') {
        // a quote in the path is written twice, so the first that is alone ends it
        let mut quotes = quoted.char_indices().filter(|(_, c)| *c == '\'').map(|(at, _)| at).peekable();
        while let Some(at) = quotes.next() {
            if quotes.next_if_eq(&(at + 1)).is_none() {
                let after = after_word(quoted[at + 1..].trim_start(), "INTO")?;
                return Some((quoted[..at].replace("''", "'"), after));
            }
        }
        return None;
    }
    // a bare path may have the word in it, so the last is the statement's own
    let spaces = rest.char_indices().rev().filter(|(_, c)| c.is_whitespace());
    let mut parts = spaces.filter_map(|(at, c)| Some((at, after_word(&rest[at + c.len_utf8()..], "INTO")?)));
    parts.next().map(|(at, after)| (rest[..at].trim_end().to_owned(), after))
}

impl Import {
    /// Read an `IMPORT`, or nothing where a statement is of another kind
    ///
    /// Its path is quoted as a string of SHQL is, or is all there is up to the last `INTO`. The file is not looked at.
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// When it is not whole, names a table that takes no rows, or a file whose extension says no format.
    #[must_use]
    pub fn parse<S: QuerySupport>(query: &str) -> Option<Result<Self, ShqlParseError>> {
        let statement = query.trim().trim_end_matches(';').trim_end();
        let rest = after_word(statement, IMPORT)?;
        let refused = |why: String, part: &str| {
            let start = offset(query, part);
            Some(Err(ShqlParseError::new(why, start, start + part.len(), query)))
        };
        let Some((path, after)) = parted(rest) else {
            let why = "IMPORT takes a file and a table, such as IMPORT ./movies.csv INTO Movie IF NOT EXISTS";
            return refused(why.to_owned(), statement);
        };
        let table = after.split_whitespace().next().unwrap_or_default();
        let clause = after[table.len()..].trim_start();
        // a table a bucket generated is written by the bucket alone
        if let Some((_, bucket)) = S::generated_tables().iter().find(|(name, _)| *name == table) {
            return refused(format!("{table} is a table of the bucket {bucket}, whose objects are uploaded"), table);
        }
        if S::table_columns(table).is_none() {
            let generated = |name: &str| S::generated_tables().iter().any(|(table, _)| *table == name);
            let names: Vec<&str> = S::table_names().iter().copied().filter(|name| !generated(name)).collect();
            let blamed = if table.is_empty() { statement } else { table };
            let start = offset(query, blamed);
            let fix = parser::rename_table::<S>(table, (start, start + table.len())).filter(|_| !table.is_empty());
            let why = format!("there is no table '{table}' to import into. The tables are: {}", names.join(", "));
            return Some(Err(ShqlParseError::new(why, start, start + blamed.len(), query).with_fix(fix)));
        }
        let words: Vec<String> = clause.split_whitespace().map(str::to_ascii_uppercase).collect();
        let if_absent = match words.iter().map(String::as_str).collect::<Vec<_>>()[..] {
            [] => false,
            ["IF", "NOT", "EXISTS"] => true,
            _ => return refused("only IF NOT EXISTS may follow an IMPORT's table".to_owned(), clause),
        };
        let path = match path_typed(&path) {
            Ok(path) => path,
            Err(why) => return refused(why.to_owned(), rest),
        };
        let Some(format) = Format::of(&path) else {
            let why = "the file's extension says what it is written as: .csv, .json, .ndjson or .jsonl";
            return refused(why.to_owned(), rest);
        };
        Some(Ok(Import { path, format, table: table.to_owned(), if_absent }))
    }
}

/// A file that was read whole and found fit to be sent
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checked {
    /// The import it is of
    pub import: Import,
    /// How many rows it has
    pub rows: u64,
    /// How many of them cannot be read as the table's, which are skipped
    pub bad: u64,
    /// The first of those, each with its line and why
    pub named: Vec<String>,
    /// Its length in bytes
    size: u64,
    /// When it was changed, where the filesystem says
    changed: Option<SystemTime>,
}

impl Checked {
    /// What is to be sent, as its preview says it
    #[must_use]
    pub fn lines(&self) -> Vec<String> {
        let Import { path, table, if_absent, .. } = &self.import;
        let there = match if_absent {
            true => "a row whose key is there already is refused",
            false => "a row whose key is there already is replaced",
        };
        let mut lines = vec![
            format!("{} has {} for {table}", path.display(), count(self.rows - self.bad, "row")),
            format!("{there}; those refused go to a file beside it"),
        ];
        if self.bad > 0 {
            lines.push(format!("{} cannot be read and will be skipped, as --skip-bad-rows says:", count(self.bad, "row")));
            lines.extend(self.named.iter().map(|named| format!("  {named}")));
            let more = self.bad - self.named.len() as u64;
            if more > 0 {
                lines.push(format!("  and {} more", grouped(more)));
            }
        }
        lines
    }
}

/// A field of the table that rows are imported into
struct Field {
    /// Its name
    name: &'static str,
    /// Whether it may hold no value
    optional: bool,
    /// Whether it is of the row's key
    keyed: bool,
    /// Whether it takes any text as it is
    text: bool,
    /// What judges a value of its type
    validator: Option<TypeValidator>,
}

impl Field {
    /// Read a value of a CSV file as this field's
    ///
    /// One that no reading fits is left as text, for the field's type to refuse by name.
    ///
    /// # Arguments
    ///
    /// * `cell` - The value
    fn value(&self, cell: &Cell) -> Literal {
        // nothing at all is no value, where the field may hold none
        if self.optional && !cell.quoted && cell.text.is_empty() {
            return Literal::Null;
        }
        let text = || Literal::from(cell.text.as_str());
        if self.text {
            return text();
        }
        let fits = |value: &Literal| self.validator.is_none_or(|judge| judge(value).is_ok());
        // a number, a bool, a list or a map is its JSON, and what is not is a type written as text, such as a date
        match read_json(&cell.text).map(|value| self.with_floats(value)) {
            Ok(value) if value != Literal::Null && fits(&value) => value,
            _ => self.with_floats(text()),
        }
    }

    /// Take the strings of a value that are the text of an infinity or a `NaN` for those floats, where this field's type
    /// takes them and not the strings ([F184](../../docs/src/features/shql-nonfinite-floats.md))
    ///
    /// JSON has no number for one, so an [export](crate::exports) writes its text. A value its type takes neither way is
    /// left as it was, for the type to refuse.
    ///
    /// # Arguments
    ///
    /// * `value` - The value
    fn with_floats(&self, value: Literal) -> Literal {
        // few values have such a string, and the type is asked of no other
        let Some(judge) = self.validator.filter(|_| !self.text && names_float(&value)) else { return value };
        if judge(&value).is_ok() {
            return value;
        }
        let floats = read_floats(&value);
        if judge(&floats).is_ok() { floats } else { value }
    }
}

/// Whether a value is or holds a string that is the text of an infinity or a `NaN`
///
/// # Arguments
///
/// * `value` - The value
fn names_float(value: &Literal) -> bool {
    match value {
        Literal::String(text) => parser::nonfinite(text).is_some(),
        Literal::List(items) => items.iter().any(names_float),
        Literal::Map(entries) => entries.values().any(names_float),
        _ => false,
    }
}

/// A value with each string that is the text of an infinity or a `NaN` made that float
///
/// # Arguments
///
/// * `value` - The value
fn read_floats(value: &Literal) -> Literal {
    match value {
        Literal::String(text) => parser::nonfinite(text).map_or_else(|| value.clone(), Literal::Float),
        Literal::List(items) => Literal::List(items.iter().map(read_floats).collect()),
        // a map's keys are strings whatever they say
        Literal::Map(entries) => Literal::Map(entries.iter().map(|(key, item)| (key.clone(), read_floats(item))).collect()),
        _ => value.clone(),
    }
}

/// Say why a file cannot be read on, by its path and line
///
/// # Arguments
///
/// * `path` - The file
/// * `broken` - The line and why
fn placed(path: &Path, broken: &Broken) -> String {
    format!("{}:{}: {}", path.display(), broken.line, broken.why)
}

/// What a row is to be sent as, or why it cannot be
type Insert = Result<ParsedInsert, String>;

/// A file being read as rows of a table
struct Source {
    /// The import it is of
    import: Import,
    /// The table's fields
    fields: Vec<Field>,
    /// The column that says why a row was refused before
    refusal: &'static str,
    /// The field each column of a CSV file is of, or none for the refusal
    columns: Vec<Option<usize>>,
    /// What reads its rows
    reader: RowReader,
}

impl Source {
    /// Open a file, handing back what the filesystem says of it too
    ///
    /// # Arguments
    ///
    /// * `import` - The import it is of
    ///
    /// # Errors
    ///
    /// When it cannot be read, or its columns are not the table's.
    fn open<S: QuerySupport>(import: &Import) -> Result<(Self, Metadata), String> {
        let said = |error: std::io::Error| format!("{}: {error}", import.path.display());
        // it is read twice, which nothing but a file can be, and opening a pipe would wait for its writer
        if !std::fs::metadata(&import.path).map_err(said)?.is_file() {
            return Err(format!("{}: it is no file", import.path.display()));
        }
        let file = File::open(&import.path).map_err(said)?;
        let metadata = file.metadata().map_err(said)?;
        let columns = S::table_columns(&import.table).ok_or_else(|| format!("there is no table {}", import.table))?;
        let fields: Vec<Field> = columns
            .iter()
            .map(|column| {
                let validator = S::table_field_validator(&import.table, column.name);
                let takes = |value: Literal| validator.is_some_and(|judge| judge(&value).is_ok());
                Field {
                    name: column.name,
                    optional: column.optional,
                    keyed: column.has_role(ColumnRole::Partition) || column.has_role(ColumnRole::Sort),
                    // a type that takes a list too is one of any value, whose text may be of any kind
                    text: takes(Literal::from("")) && !takes(Literal::List(Vec::new())),
                    validator,
                }
            })
            .collect();
        let refusal = if fields.iter().any(|field| field.name == REFUSAL) { REFUSAL_TOO } else { REFUSAL };
        let reader = RowReader::new(file, import.format).map_err(|broken| placed(&import.path, &broken))?;
        let mut source = Source { import: import.clone(), fields, refusal, columns: Vec::new(), reader };
        // the first line of a CSV file names the columns of every row
        if import.format == Format::Csv {
            let names = source.reader.names();
            source.judge(names.iter().map(String::as_str)).map_err(|why| placed(&import.path, &Broken { line: 1, why }))?;
            source.columns = names.iter().map(|name| source.fields.iter().position(|field| field.name == name)).collect();
        }
        Ok((source, metadata))
    }

    /// Hold the names of a row's values to the table's fields
    ///
    /// # Arguments
    ///
    /// * `names` - The names
    ///
    /// # Errors
    ///
    /// When one is of no field or comes twice, or a field that has to have a value is not among them.
    fn judge<'a>(&self, names: impl Iterator<Item = &'a str>) -> Result<(), String> {
        let table = &self.import.table;
        let mut seen = vec![false; self.fields.len()];
        for name in names.filter(|name| *name != self.refusal) {
            let Some(at) = self.fields.iter().position(|field| field.name == name) else {
                let fields: Vec<&str> = self.fields.iter().map(|field| field.name).collect();
                return Err(format!("{table} has no field '{name}'. Its fields are: {}", fields.join(", ")));
            };
            if std::mem::replace(&mut seen[at], true) {
                return Err(format!("the field '{name}' is given twice"));
            }
        }
        let missing = self.fields.iter().zip(seen).filter(|(field, seen)| !seen && !field.optional);
        let missing: Vec<String> = missing.map(|(field, _)| format!("'{}'", field.name)).collect();
        match missing.is_empty() {
            true => Ok(()),
            false => Err(format!("a row of {table} needs every field that is not optional, and this lacks {}", missing.join(", "))),
        }
    }

    /// The next row and what it is to be sent as, or nothing after the last
    ///
    /// # Errors
    ///
    /// When the file cannot be read on, or a row's names are not the table's.
    fn next(&mut self) -> Result<Option<(Row, Insert)>, String> {
        let Some(row) = self.reader.next_row().map_err(|broken| placed(&self.import.path, &broken))? else {
            return Ok(None);
        };
        let fields = match &row.held {
            Held::Cells(cells) => {
                let field = |(at, cell): (&Option<usize>, &Cell)| {
                    let field = &self.fields[(*at)?];
                    Some(WriteField::new(field.name, field.value(cell)))
                };
                Ok(self.columns.iter().zip(cells).filter_map(field).collect())
            }
            Held::Object(Object(held)) => {
                // each object has names of its own
                self.judge(held.iter().map(|(name, _)| name.as_str()))
                    .map_err(|why| placed(&self.import.path, &Broken { line: row.line, why }))?;
                let field = |(name, value): &(String, Box<RawValue>)| {
                    let read = read_json(value.get()).map(|value| {
                        // the names were held to the table's above, so each has its field
                        match self.fields.iter().find(|field| field.name == name) {
                            Some(field) => field.with_floats(value),
                            None => value,
                        }
                    });
                    read.map(|value| WriteField::new(name.as_str(), value)).map_err(|error| format!("field '{name}': {error}"))
                };
                held.iter().filter(|(name, _)| *name != self.refusal).map(field).collect::<Result<Vec<_>, _>>()
            }
        };
        let (table, if_absent) = (self.import.table.as_str().into(), self.import.if_absent);
        Ok(Some((row, fields.map(|fields| ParsedInsert { table, fields, if_absent }))))
    }

    /// What tells a row's key from another's
    ///
    /// One key may be spelled in two ways, as a UUID in capitals is, so only its letters and digits count and their case does
    /// not. Two keys taken for one are only not in flight together. A time given in two offsets is the spelling this misses.
    ///
    /// # Arguments
    ///
    /// * `insert` - What the row is sent as
    fn key(&self, insert: &ParsedInsert) -> u64 {
        let mut hasher = DefaultHasher::new();
        for keyed in self.fields.iter().filter(|field| field.keyed) {
            let Some(field) = insert.fields.iter().find(|field| field.name == keyed.name) else { continue };
            match field.value.as_f64() {
                // `1` and `1.0` are one number, and `-0.0` is zero
                Some(number) => (number + 0.0).to_bits().hash(&mut hasher),
                None => field
                    .value
                    .to_json()
                    .chars()
                    .filter(|c| c.is_alphanumeric())
                    .flat_map(char::to_lowercase)
                    .for_each(|c| c.hash(&mut hasher)),
            }
            // so that no two fields run together
            0xff_u8.hash(&mut hasher);
        }
        hasher.finish()
    }
}

/// Read a whole file and hold every row of it to the table, sending nothing
///
/// This reads the file where it is called, which for a large one takes too long for the UI's own loop.
///
/// # Arguments
///
/// * `import` - The import it is of
/// * `skip_bad_rows` - Whether a row that cannot be read as the table's is skipped, rather than refusing the file
///
/// # Errors
///
/// Why none of it can be sent, naming the line.
pub fn check<S: QuerySupport>(import: &Import, skip_bad_rows: bool) -> Result<Checked, String> {
    let (mut source, metadata) = Source::open::<S>(import)?;
    let (mut rows, mut bad, mut named) = (0, 0, Vec::new());
    while let Some((row, insert)) = source.next()? {
        rows += 1;
        // binding is what reads each value as its field's type
        let bound = insert.and_then(|insert| S::bind_write(&ParsedWrite::Insert(insert)).map_err(|error| error.to_string()));
        if let Err(why) = bound {
            bad += 1;
            if named.len() < NAMED {
                named.push(format!("line {}: {why}", row.line));
            }
        }
    }
    if bad > 0 && !skip_bad_rows {
        let more = bad - named.len() as u64;
        let more = if more > 0 { format!("; and {} more", grouped(more)) } else { String::new() };
        return Err(format!(
            "{}: {} of {} cannot be read, so nothing was sent: {}{more}. --skip-bad-rows sends the others",
            import.path.display(),
            grouped(bad),
            count(rows, "row"),
            named.join("; "),
        ));
    }
    let (size, changed) = (metadata.len(), metadata.modified().ok());
    Ok(Checked { import: import.clone(), rows, bad, named, size, changed })
}

/// How far an import has got, which it writes and each frame reads
#[derive(Debug)]
pub struct Progress {
    /// How many rows it is of
    rows: u64,
    /// How many are done with, whatever came of them
    done: AtomicU64,
    /// When it was started
    since: Instant,
}

impl Progress {
    /// The progress of an import that has sent nothing
    ///
    /// # Arguments
    ///
    /// * `rows` - How many rows it is of
    #[must_use]
    pub fn of(rows: u64) -> Self {
        Progress { rows, done: AtomicU64::new(0), since: Instant::now() }
    }

    /// How far it has got, in few words
    #[must_use]
    pub fn said(&self) -> String {
        let done = self.done.load(Ordering::Relaxed);
        let percent = (done * 100).checked_div(self.rows).unwrap_or(100);
        let millis = u64::try_from(self.since.elapsed().as_millis()).unwrap_or(u64::MAX);
        // the first moments are too few to tell a rate by
        let rate = match millis {
            0..500 => String::new(),
            millis => format!(", {} rows/s", grouped(done.saturating_mul(1_000) / millis)),
        };
        format!("importing: {} of {}, {percent}%{rate}", grouped(done), count(self.rows, "row"))
    }
}

/// What an import came to
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Outcome {
    /// How many rows were put
    pub landed: u64,
    /// How many were sent and were not, or may not have been
    pub refused: u64,
    /// How many could not be read, and were not sent
    pub skipped: u64,
    /// Where those are, if any was
    pub file: Option<PathBuf>,
    /// Why it stopped before its end, if it did for a reason of its own
    pub failed: Option<String>,
    /// The line of the first row that was not sent, where it stopped before its end
    pub unsent: Option<u64>,
}

impl Outcome {
    /// Say what it came to, in one line
    ///
    /// # Arguments
    ///
    /// * `table` - The table the rows were for
    #[must_use]
    pub fn said(&self, table: &str) -> String {
        let mut said = format!("imported {} into {table}", count(self.landed, "row"));
        if self.refused > 0 {
            said += &format!(", {} refused", grouped(self.refused));
        }
        if self.skipped > 0 {
            said += &format!(", {} skipped", grouped(self.skipped));
        }
        if let Some(file) = &self.file {
            said += &format!(": {}", file.display());
        }
        if let Some(why) = &self.failed {
            said = format!("the import stopped, {why}; {said}");
        }
        if let Some(line) = self.unsent {
            said += &format!("; the rows from line {line} on were not sent");
        }
        said
    }
}

/// A row that is to be sent
struct Outgoing {
    /// The row as the file has it
    row: Row,
    /// What it is sent as
    insert: Insert,
}

/// Rows that are sent together, no two of one key
#[derive(Default)]
struct Bundle {
    /// The rows, in the file's order
    rows: Vec<Outgoing>,
    /// Their keys
    keys: HashSet<u64>,
    /// How much of the file they are
    bytes: usize,
}

/// Read a file's rows into bundles, until there are none left or nobody takes them
///
/// # Arguments
///
/// * `checked` - The file
/// * `bundles` - Where they go
///
/// # Errors
///
/// When the file cannot be read on, or is not the one that was checked.
fn read_bundles<S: QuerySupport>(checked: &Checked, bundles: &mpsc::Sender<Result<Bundle, String>>) -> Result<(), String> {
    let (mut source, metadata) = Source::open::<S>(&checked.import)?;
    if metadata.len() != checked.size || metadata.modified().ok() != checked.changed {
        return Err(format!("{} was changed since it was checked", checked.import.path.display()));
    }
    let mut bundle = Bundle::default();
    while let Some((row, insert)) = source.next()? {
        // a row with no reading is never sent, so its key is nobody's
        let key = insert.as_ref().ok().map(|insert| source.key(insert));
        let full = bundle.rows.len() == ROWS_A_BUNDLE || bundle.bytes + row.bytes > BUNDLE_BYTES;
        let twice = key.is_some_and(|key| bundle.keys.contains(&key));
        // with nobody taking them the import has stopped
        if !bundle.rows.is_empty() && (full || twice) && bundles.blocking_send(Ok(std::mem::take(&mut bundle))).is_err() {
            return Ok(());
        }
        bundle.bytes += row.bytes;
        bundle.keys.extend(key);
        bundle.rows.push(Outgoing { row, insert });
    }
    if !bundle.rows.is_empty() {
        let _ = bundles.blocking_send(Ok(bundle));
    }
    Ok(())
}

/// What is to be done with a row that did not land
#[derive(Debug, PartialEq, Eq)]
enum Fate {
    /// Its node refused it, and would again
    Refused(String),
    /// Its node did not run it, and may yet
    Again(String),
    /// Nobody can say whether it landed
    Unknown(String),
    /// No row after it would fare better
    Stop(String),
}

/// What is to be done with a row, by how it failed
///
/// # Arguments
///
/// * `error` - How
/// * `its_own` - Whether that is the answer to this row, rather than what ended its bundle with some rows perhaps already run
fn fate(error: &Errors, its_own: bool) -> Fate {
    match error {
        Errors::Refused { reason, .. } => Fate::Refused(format!("{reason:?}")),
        Errors::QueryDidNotSucceed { .. } => Fate::Refused("its node did not insert it".to_owned()),
        // it was too long to be sent at all
        Errors::Protocol(error) => Fate::Refused(format!("{error:?}")),
        // no connection was had, so nothing was sent
        Errors::ConnectionPool(why) => Fate::Again(why.clone()),
        Errors::Server { code, msg, .. } => {
            let said = format!("{code:?}: {msg}");
            match code {
                ErrorCode::RequestTooLarge => Fate::Refused(said),
                ErrorCode::Shedding
                | ErrorCode::NotLeader
                | ErrorCode::Unavailable
                | ErrorCode::QuorumUnavailable
                | ErrorCode::StaleTopology => match its_own {
                    true => Fate::Again(said),
                    false => Fate::Unknown(said),
                },
                ErrorCode::OutcomeUnknown | ErrorCode::ConnectionLost | ErrorCode::GoingAway | ErrorCode::Timeout => {
                    Fate::Unknown(said)
                }
                _ => Fate::Stop(said),
            }
        }
        Errors::IO(_) | Errors::Channel(_) | Errors::StreamAlreadyTerminated => Fate::Unknown(format!("{error:?}")),
        _ => Fate::Stop(format!("{error:?}")),
    }
}

/// What came of a bundle
#[derive(Default)]
struct Delivered {
    /// How many of its rows landed
    landed: u64,
    /// How many could not be read as the table's
    skipped: u64,
    /// Those and the others that did not land, each with why
    refused: Vec<(Row, String)>,
    /// Why no other bundle is to be sent, if none is
    stop: Option<String>,
    /// The keys it held
    keys: HashSet<u64>,
    /// How much of the file it was
    bytes: usize,
}

impl Delivered {
    /// Settle a row that did not land, handing it back if it is to be sent again
    ///
    /// # Arguments
    ///
    /// * `out` - The row
    /// * `fate` - What is to be done with it
    /// * `if_absent` - Whether it goes in only where none has its key
    fn settle(&mut self, out: Outgoing, fate: Fate, if_absent: bool) -> Option<(Outgoing, String)> {
        match fate {
            Fate::Again(why) => return Some((out, why)),
            // a row that replaces lands the same however often it is sent
            Fate::Unknown(why) if !if_absent => return Some((out, why)),
            Fate::Refused(why) => self.refused.push((out.row, why)),
            Fate::Unknown(why) => {
                self.refused.push((out.row, format!("it may have been inserted: {why}")));
                self.stop.get_or_insert(why);
            }
            Fate::Stop(why) => {
                self.refused.push((out.row, why.clone()));
                self.stop.get_or_insert(why);
            }
        }
        None
    }
}

/// An import's pace, for as long as it takes to read or tell it something
///
/// It is never held over an `.await`.
///
/// # Arguments
///
/// * `pace` - The pace
fn paced(pace: &Mutex<Pace>) -> MutexGuard<'_, Pace> {
    pace.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Wait until rows may be sent again, saying whether they may
///
/// The wait for others to land is no fault of these rows, so it is not counted against how long they are tried for. It is once the import
/// has stopped, so that an import whose cluster takes nothing ends about when its first rows are given up.
///
/// # Arguments
///
/// * `pace` - The pace, which has taken them as sent if they may be
/// * `rows` - How many they are
/// * `pause` - How long they wait at least
/// * `since` - When they were first sent, put later by how long they waited for others
async fn turn(pace: &Mutex<Pace>, rows: usize, pause: Duration, since: &mut Instant) -> bool {
    tokio::time::sleep(pause).await;
    loop {
        {
            let mut pace = paced(pace);
            if pace.takes_again(rows) {
                return true;
            }
            if pace.ended && since.elapsed() > PATIENCE {
                return false;
            }
        }
        let began = Instant::now();
        tokio::time::sleep(PAUSE_FIRST).await;
        if !paced(pace).ended {
            *since += began.elapsed();
        }
    }
}

/// Send a bundle, and again those of its rows that may yet land, until each has landed or is refused
///
/// # Arguments
///
/// * `shoal` - The client to send through
/// * `bundle` - The bundle
/// * `if_absent` - Whether its rows go in only where none has their key
/// * `pace` - What says when rows may be sent again, and is told what came of each
/// * `stop` - Whether the import was asked to stop, after which nothing is sent again
async fn deliver<S>(
    shoal: &Shoal<S>,
    bundle: Bundle,
    if_absent: bool,
    pace: &Mutex<Pace>,
    mut stop: watch::Receiver<bool>,
) -> Delivered
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived:
        Send + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let Bundle { rows: mut waiting, keys, bytes } = bundle;
    let mut came = Delivered { keys, bytes, ..Delivered::default() };
    let (mut since, mut pause) = (Instant::now(), PAUSE_FIRST);
    loop {
        let tried = waiting.len();
        // bind each as it is sent, since a bound row cannot be kept to be sent again
        let (mut queries, mut sent) = (shoal.query(), Vec::with_capacity(waiting.len()));
        for Outgoing { row, insert } in waiting.drain(..) {
            let bound = match &insert {
                Ok(insert) => S::bind_write(&ParsedWrite::Insert(insert.clone())).map_err(|error| error.to_string()),
                Err(why) => Err(why.clone()),
            };
            match bound {
                Ok(query) => {
                    queries.add_mut(query);
                    sent.push(Outgoing { row, insert });
                }
                Err(why) => {
                    came.skipped += 1;
                    came.refused.push((row, why));
                }
            }
        }
        if sent.is_empty() {
            paced(pace).done(tried, Instant::now());
            return came;
        }
        let mut sent = sent.into_iter();
        let mut again = Vec::new();
        // how a node said that it has too much to do, and of how many rows
        let (sent_at, mut overload) = (Instant::now(), None::<(Overload, u64)>);
        // the answers come in the rows' order, a refused row's among them
        let lost = match shoal.send_with(queries, &SendOptions::new()).await {
            Err(error) => Some(error),
            Ok(mut answers) => loop {
                if sent.len() == 0 {
                    break None;
                }
                match answers.next().await {
                    Ok(Some(answer)) => {
                        let Some(out) = sent.next() else { break None };
                        match answer.suceeded(QuerySuceededOpts::default()) {
                            Ok(()) => came.landed += 1,
                            Err(error) => {
                                if let Some(how) = Overload::of(&error) {
                                    overload.get_or_insert((how, 0)).1 += 1;
                                }
                                again.extend(came.settle(out, fate(&error, true), if_absent));
                            }
                        }
                    }
                    Ok(None) => break Some(Errors::StreamAlreadyTerminated),
                    Err(error) => break Some(error),
                }
            },
        };
        // whatever ended the bundle is of every row that was not answered
        if let Some(error) = lost {
            if let Some(how) = Overload::of(&error) {
                overload.get_or_insert((how, 0)).1 += sent.len() as u64;
            }
            again.extend(sent.filter_map(|out| came.settle(out, fate(&error, false), if_absent)));
        }
        // told before any is sent again, since that too is held to what the node takes
        {
            let (mut pace, now) = (paced(pace), Instant::now());
            if let Some((how, rows)) = overload {
                pace.overloaded(how, rows, sent_at, now);
            }
            pace.done(tried - again.len(), now);
            pace.put_back(again.len());
        }
        let Some((_, why)) = again.first() else { return came };
        if since.elapsed() + pause > PATIENCE {
            came.stop.get_or_insert(format!("rows were still not taken after {} s: {why}", PATIENCE.as_secs()));
        }
        // nothing is sent again once the import has stopped or been asked to
        let stopped = came.stop.is_some()
            || tokio::select! {
                () = asked(&mut stop) => true,
                going = turn(pace, again.len(), pause, &mut since) => !going,
            };
        if stopped {
            let mut pace = paced(pace);
            pace.gave_up(again.len());
            pace.ended |= came.stop.is_some();
            drop(pace);
            came.refused.extend(again.into_iter().map(|(out, why)| (out.row, why)));
            return came;
        }
        waiting.extend(again.into_iter().map(|(out, _)| out));
        pause = (pause * 2).min(PAUSE_CAP);
    }
}

/// Wait for the next bundle read from a file, or for its reader to end
///
/// It may be raced in a `select!`: a tokio receive that is dropped takes nothing from its channel, where a kanal one can lose
/// what it was handed (#152). The receiver's type is named here so that a channel changed to kanal's does not compile.
///
/// # Arguments
///
/// * `read` - The bundles, as the file's reader sends them
async fn next_read(read: &mut mpsc::Receiver<Result<Bundle, String>>) -> Option<Result<Bundle, String>> {
    // the reader drops its end once the file is read, which ends this with none
    read.recv().await
}

/// Send the rows of a file that was checked, each bundle that was sent waited for whatever ends it
///
/// # Arguments
///
/// * `shoal` - The client to send through
/// * `checked` - The file
/// * `progress` - Where its rows are counted
/// * `stop` - Whether it was asked to stop
pub async fn run<S>(shoal: &Shoal<S>, checked: &Checked, progress: &Progress, mut stop: watch::Receiver<bool>) -> Outcome
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived:
        Send + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let mut outcome = Outcome::default();
    // the columns are read here too, since the refused file has them
    let opened = Source::open::<S>(&checked.import).map(|(source, _)| {
        RefusedFile::new(&checked.import.path, checked.import.format, source.refusal, source.reader.names())
    });
    let mut refused = match opened {
        Ok(refused) => refused,
        Err(why) => return Outcome { failed: Some(why), ..outcome },
    };
    // a file is read on a thread of its own, a few bundles ahead of what is sent
    let (bundles, mut read) = mpsc::channel(4);
    let reading = checked.clone();
    let reader = tokio::task::spawn_blocking(move || {
        if let Err(why) = read_bundles::<S>(&reading, &bundles) {
            let _ = bundles.blocking_send(Err(why));
        }
    });
    let (began, pace) = (Instant::now(), Mutex::new(Pace::new(Instant::now())));
    let (mut flights, mut held, mut bytes) = (FuturesUnordered::new(), HashSet::<u64>::new(), 0);
    let (mut next, mut ended, mut stopped) = (None::<Bundle>, false, *stop.borrow());
    loop {
        let halted = stopped || outcome.failed.is_some();
        // send the next once there is room for it, and no row in flight has a key of its
        let ready = next.take_if(|bundle| {
            let room = flights.is_empty() || bytes + bundle.bytes <= FLIGHT_BYTES;
            // the pace is asked last, since it takes what it refuses for held back by it alone
            !halted && room && bundle.keys.is_disjoint(&held) && paced(&pace).takes(bundle.rows.len())
        });
        if let Some(bundle) = ready {
            bytes += bundle.bytes;
            held.extend(&bundle.keys);
            paced(&pace).sent(bundle.rows.len());
            flights.push(deliver(shoal, bundle, checked.import.if_absent, &pace, stop.clone()));
        }
        // with nothing in flight, what is left is only what will not be sent
        if flights.is_empty() && (halted || (ended && next.is_none())) {
            break;
        }
        tokio::select! {
            Some(came) = flights.next(), if !flights.is_empty() => {
                let Delivered { landed, skipped, refused: rows, stop: why, keys, bytes: of } = came;
                bytes -= of;
                // no other bundle in flight has a key of its
                for key in &keys {
                    held.remove(key);
                }
                outcome.landed += landed;
                outcome.skipped += skipped;
                outcome.refused += rows.len() as u64 - skipped;
                progress.done.fetch_add(landed + rows.len() as u64, Ordering::Relaxed);
                if let Some(why) = why {
                    outcome.failed.get_or_insert(why);
                }
                if let Err(error) = refused.add(&rows) {
                    // with nowhere to say what was refused, no more is risked
                    let lines: Vec<String> = rows.iter().take(NAMED).map(|(row, why)| format!("line {}: {why}", row.line)).collect();
                    let why = format!("the refused rows could not be written: {error}: {}", lines.join("; "));
                    outcome.failed.get_or_insert(why);
                }
            }
            got = next_read(&mut read), if next.is_none() && !ended && !halted => match got {
                Some(Ok(bundle)) => next = Some(bundle),
                Some(Err(why)) => outcome.failed = Some(why),
                None => ended = true,
            },
            () = asked(&mut stop), if !stopped => stopped = true,
        }
    }
    // the first row that was not sent is the one held back, or the next that was read
    if stopped || outcome.failed.is_some() {
        if next.is_none() && !ended {
            next = next_read(&mut read).await.and_then(Result::ok);
        }
        outcome.unsent = next.and_then(|bundle| bundle.rows.first().map(|out| out.row.line));
    }
    {
        let pace = paced(&pace);
        event!(
            Level::INFO,
            msg = "an import ended",
            landed = outcome.landed,
            refused = outcome.refused,
            took_ms = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX),
            shed = pace.shed,
            timed_out = pace.timed_out,
            most_in_flight = pace.most(),
            window = pace.window(),
        );
    }
    // dropped, so that a reader with more to send ends
    drop(read);
    if reader.await.is_err() {
        outcome.failed.get_or_insert("shoalctl panicked reading the file".to_owned());
    }
    match refused.end() {
        Ok(file) => outcome.file = file,
        Err(error) => {
            outcome.failed.get_or_insert(format!("the refused rows could not be written: {error}"));
        }
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal::shared::queries::parser::make_validator;

    /// A field of a type, as an import reads values for it
    ///
    /// # Arguments
    ///
    /// * `validator` - What judges a value of the type
    fn field(validator: TypeValidator) -> Field {
        let text = validator(&Literal::from("")).is_ok();
        Field { name: "v", optional: true, keyed: false, text, validator: Some(validator) }
    }

    /// The text an export writes a float that is not finite as is that float again where its field takes one, and the text
    /// it is anywhere else (F184)
    #[test]
    fn a_nonfinite_float_is_read_by_its_fields_type() {
        // a value of a CSV file, and the same of a JSON one, each as the literal it is sent as
        let csv = |validator, text: &str| {
            let cell = Cell { text: text.to_owned(), quoted: false };
            parser::literal(&field(validator).value(&cell))
        };
        let json = |validator, text: &str| {
            parser::literal(&field(validator).with_floats(read_json(text).expect("it is JSON")))
        };
        for (text, float) in [("inf", "inf"), ("-inf", "-inf"), ("NaN", "NaN"), ("-Infinity", "-inf")] {
            assert_eq!(csv(make_validator::<f64>(), text), float);
            assert_eq!(json(make_validator::<Option<f32>>(), &format!("\"{text}\"")), float);
            // a string's field keeps the text, and a number's that is no float is left it to refuse
            assert_eq!(csv(make_validator::<String>(), text), format!("'{text}'"));
            assert_eq!(json(make_validator::<Option<String>>(), &format!("\"{text}\"")), format!("'{text}'"));
            assert_eq!(json(make_validator::<u64>(), &format!("\"{text}\"")), format!("'{text}'"));
        }
        // inside a list, beside numbers and beside nulls
        let list = r#"["inf",1.5,null,"NaN"]"#;
        assert_eq!(csv(make_validator::<Vec<Option<f64>>>(), list), "[inf, 1.5, null, NaN]");
        assert_eq!(json(make_validator::<Vec<Option<f64>>>(), list), "[inf, 1.5, null, NaN]");
        assert_eq!(json(make_validator::<Vec<String>>(), r#"["inf","a"]"#), "['inf', 'a']");
    }
}
