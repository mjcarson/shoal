//! Rows written to a file, as CSV, JSON or newline-delimited JSON
//!
//! [`RowWriter`] turns rows into bytes and does no I/O of its own. An export is one task that hands it a page of rows at a time,
//! those an answer already holds or those of its statement run again, and writes the bytes to a temporary file beside where they go.
//!
//! # Invariants
//!
//! **A file is at its own path only once every row is in it.** Until then it is a temporary file, which is removed when what holds
//! it is dropped: by a refusal, or by the task's end wherever it waits.
//!
//! **The next page is asked for only once the last is written.** So what is held of a scan is what its client reads ahead and one
//! page's bytes, however many rows there are.
//!
//! **A write is never run again.** Only a statement that reads is a [`Source`].

use kanal::AsyncSender;
use rkyv::Archive;
use shoal::client::scans::{PageFacts, Scan};
use shoal::client::{Errors, Shoal};
use shoal::serde_json::{self, Value};
use shoal::shared::aggregates::Partial;
use shoal::shared::groups::Groups;
use shoal::shared::placement::TABLET_COUNT;
use shoal::shared::queries::{ShqlAggregate, ShqlScan};
use shoal::shared::queries::parser::TypeValidator;
use shoal::traits::QuerySupport;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::AppEvent;
use crate::components::{Statement, Written, read_debug, refusal, written_key};
use crate::downloads::temporary;
use crate::tasks;
use crate::transfers::{Progress, Started, Stop, Transfers, Way};

/// How many of the rows an answer holds are written at a time, and how many are asked for at a time of an ordered scan
const ROWS_AT_ONCE: usize = 1_000;

/// What rows are written as
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// A line of the columns' names, then a line a row
    Csv,
    /// One array of an object a row
    Json,
    /// An object a row, each on a line of its own
    Ndjson,
}

impl Format {
    /// The format a path's extension names, if it names one
    ///
    /// # Arguments
    ///
    /// * `path` - The path
    #[must_use]
    pub fn of(path: &Path) -> Option<Self> {
        match path.extension()?.to_str()?.to_ascii_lowercase().as_str() {
            "csv" => Some(Format::Csv),
            "json" => Some(Format::Json),
            "ndjson" | "jsonl" => Some(Format::Ndjson),
            _ => None,
        }
    }

    /// The extension a file of it is given
    #[must_use]
    pub fn extension(self) -> &'static str {
        match self {
            Format::Csv => "csv",
            Format::Json => "json",
            Format::Ndjson => "ndjson",
        }
    }

    /// The format after this one, the first after the last
    #[must_use]
    pub fn next(self) -> Self {
        match self {
            Format::Csv => Format::Json,
            Format::Json => Format::Ndjson,
            Format::Ndjson => Format::Csv,
        }
    }
}

/// A column of the rows that are written
#[derive(Debug, Clone)]
pub struct Field {
    /// Its name
    pub name: String,
    /// How its values are written in the text they arrive as
    pub written: Written,
    /// What judges a value of its type, for a table's field
    pub validator: Option<TypeValidator>,
}

/// A value of a row, read out of the text it arrived as
#[derive(Debug, PartialEq, Eq)]
enum Cell {
    /// No value
    Null,
    /// Text
    Text(String),
    /// A number, a boolean, a list or a map, as the JSON it is
    Json(String),
}

/// Whether some text is a whole number and nothing else, however large
///
/// # Arguments
///
/// * `text` - The text
fn is_whole(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

impl Field {
    /// Read a value of this column out of the text it arrived as
    ///
    /// # Arguments
    ///
    /// * `shown` - The text
    fn read(&self, shown: &str) -> Cell {
        match self.written {
            Written::Text => Cell::Text(shown.to_owned()),
            Written::Number if shown == "NULL" => Cell::Null,
            // its own digits are kept, since a sum may be of more than a float holds
            Written::Number if serde_json::from_str::<serde_json::Number>(shown).is_ok() => Cell::Json(shown.to_owned()),
            // an estimate, or a float JSON has no number for
            Written::Number => Cell::Text(shown.to_owned()),
            Written::Debug => self.read_field(shown),
        }
    }

    /// Read a value of a table's field out of its debug text
    ///
    /// # Arguments
    ///
    /// * `shown` - The debug text
    fn read_field(&self, shown: &str) -> Cell {
        match read_debug(shown) {
            Some(Value::Null) => Cell::Null,
            Some(Value::String(text)) => Cell::Text(text),
            // an empty set and an empty map are written alike, so which it is goes by the field's type
            Some(Value::Object(map)) if map.is_empty() && self.is_a_list() => Cell::Json("[]".to_owned()),
            Some(value) => Cell::Json(value.to_string()),
            None => {
                // a number past what is read back is still its digits
                let mut bare = shown;
                while let Some(inner) = bare.strip_prefix("Some(").and_then(|rest| rest.strip_suffix(')')) {
                    bare = inner;
                }
                match is_whole(bare) {
                    true => Cell::Json(bare.to_owned()),
                    // a value of a type of its own is kept as it is shown
                    false => Cell::Text(shown.to_owned()),
                }
            }
        }
    }

    /// Whether this column's type takes a list and no map
    fn is_a_list(&self) -> bool {
        self.validator.is_some_and(|judge| {
            judge(&Value::Array(Vec::new())).is_ok() && judge(&Value::Object(serde_json::Map::new())).is_err()
        })
    }
}

/// Write a value of a CSV file, quoted if it has to be
///
/// # Arguments
///
/// * `text` - The value
/// * `out` - Where to
fn csv_value(text: &str, out: &mut Vec<u8>) {
    // nothing at all is a null, so text that is empty is told from it by its quotes
    if !text.is_empty() && !text.contains([',', '"', '\n', '\r']) {
        out.extend_from_slice(text.as_bytes());
        return;
    }
    out.push(b'"');
    out.extend_from_slice(text.replace('"', "\"\"").as_bytes());
    out.push(b'"');
}

/// Turns rows into the bytes of a file, a row at a time
#[derive(Debug)]
pub struct RowWriter {
    /// What they are written as
    format: Format,
    /// The columns, no two of a name
    fields: Vec<Field>,
    /// How many rows were written
    rows: u64,
}

impl RowWriter {
    /// A writer of rows of these columns, a name that repeats told apart by how many times it had
    ///
    /// # Arguments
    ///
    /// * `format` - What to write them as
    /// * `fields` - The columns
    #[must_use]
    pub fn new(format: Format, mut fields: Vec<Field>) -> Self {
        for at in 1..fields.len() {
            let (before, rest) = fields.split_at_mut(at);
            let taken = |name: &str| before.iter().any(|field| field.name == name);
            // an object holds a name once, so each after the first is given one that is free
            if taken(&rest[0].name) {
                let free = (2..).map(|nth| format!("{} ({nth})", rest[0].name)).find(|name| !taken(name));
                rest[0].name = free.expect("fewer names are taken than there are numbers");
            }
        }
        RowWriter { format, fields, rows: 0 }
    }

    /// Write what comes before the first row
    ///
    /// # Arguments
    ///
    /// * `out` - Where to
    pub fn start(&self, out: &mut Vec<u8>) {
        match self.format {
            Format::Csv => {
                for (at, field) in self.fields.iter().enumerate() {
                    if at > 0 {
                        out.push(b',');
                    }
                    csv_value(&field.name, out);
                }
                out.push(b'\n');
            }
            Format::Json => out.push(b'['),
            Format::Ndjson => {}
        }
    }

    /// Write a row
    ///
    /// # Arguments
    ///
    /// * `row` - Its values, one a column, as they arrived
    /// * `out` - Where to
    pub fn row(&mut self, row: &[String], out: &mut Vec<u8>) {
        match self.format {
            Format::Csv => self.csv_row(row, out),
            Format::Json => {
                // each on a line of its own, so the array reads as its rows do
                out.extend_from_slice(if self.rows == 0 { b"\n" } else { b",\n" });
                self.object(row, out);
            }
            Format::Ndjson => {
                self.object(row, out);
                out.push(b'\n');
            }
        }
        self.rows += 1;
    }

    /// Write what comes after the last row
    ///
    /// # Arguments
    ///
    /// * `out` - Where to
    pub fn end(&self, out: &mut Vec<u8>) {
        if self.format == Format::Json {
            out.extend_from_slice(if self.rows == 0 { b"]\n" } else { b"\n]\n" });
        }
    }

    /// Write a row as a line of CSV
    ///
    /// # Arguments
    ///
    /// * `row` - Its values
    /// * `out` - Where to
    fn csv_row(&self, row: &[String], out: &mut Vec<u8>) {
        for (at, (field, shown)) in self.fields.iter().zip(row).enumerate() {
            if at > 0 {
                out.push(b',');
            }
            match field.read(shown) {
                // a line of nothing is no row to whatever reads the file, so a lone null is quoted
                Cell::Null if self.fields.len() == 1 => out.extend_from_slice(b"\"\""),
                Cell::Null => {}
                Cell::Text(text) | Cell::Json(text) => csv_value(&text, out),
            }
        }
        out.push(b'\n');
    }

    /// Write a row as a JSON object, its fields in the columns' order
    ///
    /// # Arguments
    ///
    /// * `row` - Its values
    /// * `out` - Where to
    fn object(&self, row: &[String], out: &mut Vec<u8>) {
        // a string is written with every escape JSON asks for
        let quoted = |text: &str| Value::from(text).to_string();
        out.push(b'{');
        for (at, (field, shown)) in self.fields.iter().zip(row).enumerate() {
            if at > 0 {
                out.push(b',');
            }
            out.extend_from_slice(quoted(&field.name).as_bytes());
            out.push(b':');
            let value = match field.read(shown) {
                Cell::Null => "null".to_owned(),
                Cell::Text(text) => quoted(&text),
                Cell::Json(json) => json,
            };
            out.extend_from_slice(value.as_bytes());
        }
        out.push(b'}');
    }
}

/// Where the rows of an export come from
pub enum Source<S: QuerySupport> {
    /// Those an answer holds
    Held(Vec<Vec<String>>),
    /// A statement that reads, run again to its end
    Again(Statement<S>),
}

impl<S: QuerySupport> Source<S> {
    /// The rows of a statement, to be run again
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    ///
    /// # Errors
    ///
    /// When it no longer parses, or is a write.
    pub fn again(statement: &str) -> Result<Self, String> {
        match Statement::parse(statement) {
            Ok(Statement::Write(..)) => Err("a write is never run again to export what it answered".to_owned()),
            Ok(statement) => Ok(Source::Again(statement)),
            Err(error) => Err(error.to_string()),
        }
    }

    /// Whether every tablet is read for it, so that how much is left can be told
    fn reads_every_tablet(&self) -> bool {
        // one held to a limit ends wherever that is met
        match self {
            Source::Again(Statement::Scan(scan)) => scan.limit.is_none(),
            Source::Again(Statement::List(list)) => list.limit.is_none(),
            _ => false,
        }
    }
}

/// What is exported, and where to
pub struct Export<S: QuerySupport> {
    /// Where its rows come from
    pub source: Source<S>,
    /// Their columns
    pub fields: Vec<Field>,
    /// The file they go to
    pub path: PathBuf,
    /// What they are written as
    pub format: Format,
    /// Whether a file that is there already is replaced
    pub replace: bool,
}

/// The file an export is writing, and how far it has got
struct Sink {
    /// The temporary file
    file: tokio::fs::File,
    /// What turns its rows into bytes
    writer: RowWriter,
    /// The bytes of the rows being written
    buffer: Vec<u8>,
    /// What to count them in
    progress: Arc<Progress>,
}

impl Sink {
    /// Write what is in the buffer
    async fn flush(&mut self) -> Result<(), String> {
        let written = self.file.write_all(&self.buffer).await;
        written.map_err(|error| error.to_string())?;
        self.progress.wrote(self.buffer.len() as u64);
        self.buffer.clear();
        Ok(())
    }

    /// Write some rows
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows
    async fn rows(&mut self, rows: &[Vec<String>]) -> Result<(), String> {
        for rows in rows.chunks(ROWS_AT_ONCE) {
            for row in rows {
                self.writer.row(row, &mut self.buffer);
            }
            self.flush().await?;
            self.progress.landed.fetch_add(rows.len() as u64, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Count the tablets a page read to their end
    ///
    /// # Arguments
    ///
    /// * `facts` - What the page was
    fn read(&self, facts: &PageFacts) {
        let finished = facts.tablets.iter().filter(|tablet| tablet.next.is_none()).count();
        self.progress.settled.fetch_add(finished as u64, Ordering::Relaxed);
    }

    /// Write every page of a scan
    ///
    /// # Arguments
    ///
    /// * `running` - The scan, started
    async fn pages<S>(&mut self, mut running: Scan<'_, S, Vec<String>>) -> Result<(), String>
    where
        S: QuerySupport + Send + Sync + 'static,
    {
        while let Some(page) = running.next_page_with_facts().await {
            let (rows, facts) = page.map_err(|error| refusal(&error))?;
            self.rows(&rows).await?;
            self.read(&facts);
        }
        Ok(())
    }

    /// Fold an aggregate to its end and write its total
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to read through
    /// * `scan` - The statement
    /// * `aggregate` - What it asks
    async fn total<S>(&mut self, shoal: &Shoal<S>, scan: ShqlScan, aggregate: &ShqlAggregate) -> Result<(), String>
    where
        S: QuerySupport + Send + Sync + 'static,
    {
        let said = |error: Errors| refusal(&error);
        // one by group, or of a count that is not of rows, folds groups
        let rows = if aggregate.group.is_some() {
            let mut running: Scan<'_, S, Groups> = shoal.groups_shql(scan).start().await.map_err(said)?;
            let mut total = running.no_groups().map_err(said)?;
            while let Some(page) = running.next_page_with_facts().await {
                let (pages, facts) = page.map_err(said)?;
                for groups in pages {
                    total.fold(groups).map_err(|error| format!("its groups did not fold: {error}"))?;
                }
                self.read(&facts);
            }
            aggregate.rows_keyed(&total, None, written_key)
        } else {
            let mut running: Scan<'_, S, Partial> = shoal.aggregate_shql(scan).start().await.map_err(said)?;
            let mut total = Partial::empty(running.terms());
            while let Some(page) = running.next_page_with_facts().await {
                let (partials, facts) = page.map_err(said)?;
                for partial in &partials {
                    total.fold(partial).map_err(|error| format!("its partials did not fold: {error}"))?;
                }
                self.read(&facts);
            }
            vec![aggregate.row(&total)]
        };
        self.rows(&rows).await
    }
}

/// Write an export's rows to its file, which is at its path only once all of them are in it
///
/// # Arguments
///
/// * `shoal` - The client to read through
/// * `export` - What to export, and where to
/// * `progress` - What to count its rows in
async fn run<S>(shoal: Arc<Shoal<S>>, export: Export<S>, progress: Arc<Progress>) -> Result<(), String>
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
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
    let Export { source, fields, path, format, replace } = export;
    // a file that is there is told of before anything is read; the path is beside each of these where it is shown
    match tokio::fs::symlink_metadata(&path).await {
        Ok(there) if there.is_dir() => return Err("a directory is there".to_owned()),
        Ok(_) if !replace => return Err("a file is there already".to_owned()),
        Err(error) if error.kind() != ErrorKind::NotFound => return Err(error.to_string()),
        _ => {}
    }
    // a bare name is in the working directory, whose own path is written `.`
    let directory = path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let made = temporary(directory).map_err(|error| format!("{}: {error}", directory.display()))?;
    let (file, temporary) = made.into_parts();
    let file = tokio::fs::File::from_std(file);
    let writer = RowWriter::new(format, fields);
    let mut sink = Sink { file, writer, buffer: Vec::new(), progress };
    sink.writer.start(&mut sink.buffer);
    let said = |error: Errors| refusal(&error);
    match source {
        Source::Held(rows) => sink.rows(&rows).await?,
        Source::Again(Statement::Scan(scan)) => match scan.aggregate.clone() {
            Some(aggregate) => sink.total(&shoal, scan, &aggregate).await?,
            None => sink.pages(shoal.scan_shql(scan).start().await.map_err(said)?).await?,
        },
        Source::Again(Statement::List(list)) => sink.pages(shoal.list_shql(list).start().await.map_err(said)?).await?,
        Source::Again(Statement::Ordered(ordered)) => {
            let mut running = shoal.ordered_shql(ordered).start().await.map_err(said)?;
            while let Some(rows) = running.next_page(ROWS_AT_ONCE).await {
                sink.rows(&rows.map_err(said)?).await?;
            }
        }
        Source::Again(Statement::Get(query)) => {
            // one that finds nothing is an error of the client's, and leaves the file it would have replaced as it was
            let response = shoal.send_one(query).await.map_err(|error| match error {
                Errors::QueryDidNotSucceed { .. } => "run again, it found no row".to_owned(),
                error => refusal(&error),
            })?;
            let (_, rows) = response.format_response().ok_or("it was answered with no rows")?;
            sink.rows(&rows).await?;
        }
        Source::Again(Statement::Write(..)) => return Err("a write is never run again".to_owned()),
    }
    sink.writer.end(&mut sink.buffer);
    sink.flush().await?;
    // a write that failed after it was taken is only told of here
    sink.file.flush().await.map_err(|error| error.to_string())?;
    drop(sink);
    // nothing is waited for from here, so a cancel comes before the file is in its place or after
    let kept = match replace {
        true => temporary.persist(&path),
        false => temporary.persist_noclobber(&path),
    };
    kept.map_err(|error| error.error.to_string())
}

impl Transfers {
    /// Start an export, the transfers that have ended cleared away
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to read through
    /// * `app_tx` - Where its end goes
    /// * `export` - What to export, and where to
    pub fn export<S>(&mut self, shoal: &Arc<Shoal<S>>, app_tx: &AsyncSender<AppEvent<S>>, export: Export<S>)
    where
        S: QuerySupport + Send + Sync + 'static,
        S::TableNames: Send,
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
        let id = Uuid::new_v4();
        let tablets = export.source.reads_every_tablet().then_some(TABLET_COUNT as u64);
        let progress = Arc::new(Progress::of_rows(tablets));
        let target = export.path.display().to_string();
        let app_tx = app_tx.clone();
        let post = move |outcome| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::Transferred { id, outcome }).await;
        };
        let running = run(shoal.clone(), export, progress.clone());
        let answered = post.clone();
        let task = tasks::spawn(async move { answered(running.await).await }, move |said| post(Err(said)));
        self.begin(Started { id, bucket: None, target, progress, stop: Stop::Drop(task) });
    }

    /// Whether any export is running, or has ended and was not cleared away
    #[must_use]
    pub fn exports(&self) -> bool {
        self.any(Way::Export)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A column of a table's field, its values rust's debug text
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    fn field(name: &str) -> Field {
        Field { name: name.to_owned(), written: Written::Debug, validator: None }
    }

    /// Rows as the file they are written to
    ///
    /// # Arguments
    ///
    /// * `format` - What to write them as
    /// * `fields` - Their columns
    /// * `rows` - The rows
    fn written(format: Format, fields: Vec<Field>, rows: &[&[&str]]) -> String {
        let mut writer = RowWriter::new(format, fields);
        let mut out = Vec::new();
        writer.start(&mut out);
        for row in rows {
            writer.row(&row.iter().map(ToString::to_string).collect::<Vec<_>>(), &mut out);
        }
        writer.end(&mut out);
        String::from_utf8(out).expect("a file of text")
    }

    /// A value with a comma, a quote or a line's end is quoted, and any other is not
    #[test]
    fn a_value_is_quoted_as_csv_quotes_it() {
        let values = ["plain", "a, b", "say \"hi\"", "two\nlines", "a return\r", " spaced ", "'single'"];
        let shown: Vec<Vec<String>> = values.iter().map(|value| vec!["1".to_owned(), format!("{value:?}")]).collect();
        let rows: Vec<Vec<&str>> = shown.iter().map(|row| row.iter().map(String::as_str).collect()).collect();
        let rows: Vec<&[&str]> = rows.iter().map(Vec::as_slice).collect();
        let file = written(Format::Csv, vec![field("id"), field("a \"name\", quoted")], &rows);
        let expected = "id,\"a \"\"name\"\", quoted\"\n1,plain\n1,\"a, b\"\n1,\"say \"\"hi\"\"\"\n1,\"two\nlines\"\n\
                        1,\"a return\r\"\n1, spaced \n1,'single'\n";
        assert_eq!(file, expected);
        // and what others read CSV with reads each back as it was
        let mut reader = csv::Reader::from_reader(file.as_bytes());
        assert_eq!(&reader.headers().expect("a line of names")[1], "a \"name\", quoted");
        let read: Vec<String> = reader.records().map(|row| row.expect("a row")[1].to_owned()).collect();
        assert_eq!(read, values);
    }

    /// A null is nothing at all and an empty string is quoted, but where a line of nothing would be no row
    #[test]
    fn a_null_is_told_from_an_empty_string() {
        let rows: &[&[&str]] = &[&["None", "\"\""], &["Some(\"\")", "None"], &["Some(\"None\")", "\"NULL\""]];
        assert_eq!(written(Format::Csv, vec![field("a"), field("b")], rows), "a,b\n,\"\"\n\"\",\nNone,NULL\n");
        let json = "{\"a\":null,\"b\":\"\"}\n{\"a\":\"\",\"b\":null}\n{\"a\":\"None\",\"b\":\"NULL\"}\n";
        assert_eq!(written(Format::Ndjson, vec![field("a"), field("b")], rows), json);
        assert_eq!(written(Format::Csv, vec![field("a")], &[&["None"], &["7"]]), "a\n\"\"\n7\n");
    }

    /// Each value is of the kind it was, and one that cannot be read is kept as it is shown
    #[test]
    fn a_value_keeps_its_kind() {
        let of = |shown: &str| written(Format::Ndjson, vec![field("v")], &[&[shown]]);
        for (shown, json) in [
            ("-7", "-7"),
            ("2.5", "2.5"),
            ("true", "true"),
            ("[\"a\", \"b, c\"]", "[\"a\",\"b, c\"]"),
            ("{\"k\": 1}", "{\"k\":1}"),
            ("18446744073709551615", "18446744073709551615"),
            // past what a literal holds
            ("340282366920938463463374607431768211455", "340282366920938463463374607431768211455"),
            ("Some(340282366920938463463374607431768211455)", "340282366920938463463374607431768211455"),
            ("2026-12-23T23:46:13Z", "\"2026-12-23T23:46:13Z\""),
            ("NaN", "\"NaN\""),
            ("Point { x: 1 }", "\"Point { x: 1 }\""),
        ] {
            assert_eq!(of(shown), format!("{{\"v\":{json}}}\n"), "{shown}");
        }
        // a list in a line of CSV is its JSON, quoted as any value is
        let list = written(Format::Csv, vec![field("v")], &[&["[\"a\", \"b\"]"]]);
        assert_eq!(list, "v\n\"[\"\"a\"\",\"\"b\"\"]\"\n");
    }

    /// A total's digits are its own, and a listing's text is never read as anything else
    #[test]
    fn totals_and_listings_are_read_as_they_are_written() {
        let fields = |written| vec![Field { name: "v".to_owned(), written, validator: None }];
        let sum = "170141183460469231731687303715884105727";
        let rows: &[&[&str]] = &[&[sum], &["NULL"], &["~1234"], &["2.5"]];
        let total = written(Format::Ndjson, fields(Written::Number), rows);
        assert_eq!(total, format!("{{\"v\":{sum}}}\n{{\"v\":null}}\n{{\"v\":\"~1234\"}}\n{{\"v\":2.5}}\n"));
        let listing = written(Format::Ndjson, fields(Written::Text), &[&["NULL"], &["12"]]);
        assert_eq!(listing, "{\"v\":\"NULL\"}\n{\"v\":\"12\"}\n");
    }

    /// An empty set is a list and an empty map a map, by what the field's type takes
    #[test]
    fn an_empty_set_is_no_map() {
        let lists: TypeValidator = |value| if value.is_array() { Ok(String::new()) } else { Err("a list".to_owned()) };
        let mut set = field("v");
        assert_eq!(written(Format::Ndjson, vec![set.clone()], &[&["{}"]]), "{\"v\":{}}\n");
        set.validator = Some(lists);
        assert_eq!(written(Format::Ndjson, vec![set], &[&["{}"]]), "{\"v\":[]}\n");
    }

    /// Columns of one name are told apart, and no rows are still a file of each format
    #[test]
    fn names_repeat_and_rows_may_be_none() {
        let fields = vec![field("n"), field("n"), field("n (2)"), field("n")];
        let names = written(Format::Csv, fields, &[]);
        assert_eq!(names, "n,n (2),n (2) (2),n (3)\n");
        assert_eq!(written(Format::Json, vec![field("n")], &[]), "[]\n");
        assert_eq!(written(Format::Ndjson, vec![field("n")], &[]), "");
        let array = written(Format::Json, vec![field("n")], &[&["1"], &["2"]]);
        assert_eq!(array, "[\n{\"n\":1},\n{\"n\":2}\n]\n");
        assert_eq!(serde_json::from_str::<Value>(&array).expect("JSON").as_array().map(Vec::len), Some(2));
    }

    /// A format is a path's extension, whichever case it is in, and is no other
    #[test]
    fn a_format_is_an_extension() {
        for (path, format) in [
            ("a.csv", Some(Format::Csv)),
            ("a/b.JSON", Some(Format::Json)),
            ("a.jsonl", Some(Format::Ndjson)),
            ("a.b.ndjson", Some(Format::Ndjson)),
            ("a.txt", None),
            ("csv", None),
        ] {
            assert_eq!(Format::of(Path::new(path)), format, "{path}");
        }
    }
}
