//! Statements run one after another with no one to ask: those of `-e`, of a file given to `-f`, and of a `SOURCE` in the UI
//!
//! A [`Script`] is text split into statements, each knowing the line it began on. [`run`] sends them in order and hands what comes of
//! each to an [`Output`]: the process's own streams for a command ([`Streams`]), and a tab's text for a `SOURCE` ([`Transcript`]).
//!
//! # Invariants
//!
//! **Every statement parses before any is sent.** A `Script` exists only once each was bound to the schema, so a mistyped word on the
//! last line never leaves the writes above it done.
//!
//! **Nothing is sent after a statement that fails**, nor once a run was asked to stop or what it writes to has gone.
//!
//! **A write that was sent is waited for.** A stop is taken between statements and while one reads, never while one writes, so what
//! became of each write is known.
//!
//! **An `IMPORT`'s file is read whole with the statements**, so one that cannot be imported refuses the script before any of it is
//! sent.
//!
//! **A script that writes is held to the session's [`Access`](crate::guard::Access) by whoever runs it**, as a whole and before any of
//! it is sent.

use rkyv::Archive;
use shoal::shared::queries::parser::ParsedWrite;
use shoal::traits::QuerySupport;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{ErrorKind, Write};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;

use crate::app::{outcome, write_failure};
use crate::components::{Grid, QueryError, Statement, explained, found_none, refusal};
use crate::exports::{Field, Format, RowWriter};
use crate::guard::WriteKind;
use crate::imports::{self, Checked, Import, Progress};
use crate::reads::{ROWS_AT_ONCE, RowSink, read_get, read_pages, read_total};
use crate::session::{Session, Set};
use crate::table::TableWriter;

/// The most characters of a statement that are said where it failed
const SAID: usize = 160;

/// The most lines a [`Transcript`] keeps, its earliest let go of, as decided with the user (2026-12-24)
pub const TRANSCRIPT_LINES: usize = 10_000;

/// A statement of a script
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Piece {
    /// Where the script came from: a file's path as it was given, or `-e`
    pub place: Arc<str>,
    /// The line of it the statement begins on, counted from one
    pub line: usize,
    /// The statement, any comment in it blanked out
    pub text: String,
}

impl Piece {
    /// The statement in one line, cut where it is long
    fn said(&self) -> String {
        let line = self.text.split_whitespace().collect::<Vec<_>>().join(" ");
        match line.char_indices().nth(SAID) {
            Some((end, _)) => format!("{}…", &line[..end]),
            None => line,
        }
    }

    /// The failure of this statement
    ///
    /// # Arguments
    ///
    /// * `line` - The line to name
    /// * `why` - Why it failed
    fn failed(&self, line: usize, why: String) -> Failure {
        Failure { place: self.place.clone(), line, statement: self.said(), why }
    }

    /// Say why this is no statement a script can run, naming the line that is wrong rather than the one it begins on
    ///
    /// # Errors
    ///
    /// When it does not parse against the schema, or is a `SOURCE`.
    fn check<S: QuerySupport>(&self) -> Result<Does, Failure> {
        match Statement::<S>::parse(&self.text) {
            Ok(Statement::Source(_)) => {
                Err(self.failed(self.line, "a script cannot run another: SOURCE is only for the query box".to_owned()))
            }
            Ok(Statement::Watch { .. }) => {
                Err(self.failed(self.line, "a script runs each statement once: WATCH is only for the query box".to_owned()))
            }
            Ok(Statement::Import(import)) => Ok(Does::Import(import)),
            Ok(Statement::Write(..)) => Ok(Does::Write),
            Ok(Statement::Set(_)) => Ok(Does::Set),
            Ok(_) => Ok(Does::Read),
            Err(error) => {
                // what is wrong may be lines below where the statement begins
                let before = &self.text.as_bytes()[..error.start.min(self.text.len())];
                let line = self.line + before.iter().filter(|byte| **byte == b'\n').count();
                Err(self.failed(line, QueryError::parse(&error).message))
            }
        }
    }
}

/// What a statement of a script does
enum Does {
    /// It reads
    Read,
    /// It writes a row
    Write,
    /// It says how what is after it is read
    Set,
    /// It imports a file, which is yet to be looked at
    Import(Import),
}

/// A statement of a script that failed, and why
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// Where the script came from
    pub place: Arc<str>,
    /// The line of it to look at
    pub line: usize,
    /// The statement, in one line
    pub statement: String,
    /// Why it failed
    pub why: String,
}

impl fmt::Display for Failure {
    /// Say where it was and why, as a compiler does, and the statement under that
    ///
    /// # Arguments
    ///
    /// * `f` - Where to write it
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}: {}\n    {}", self.place, self.line, self.why, self.statement)
    }
}

impl std::error::Error for Failure {}

/// Split text into statements at each `;` outside a string, comments blanked out
///
/// A comment is `--` and all after it on its line, outside a string. SHQL has none, so each is written over with as many spaces,
/// which leaves everything else where it was.
///
/// # Arguments
///
/// * `place` - Where the text came from
/// * `text` - The text
fn split(place: &Arc<str>, text: &str) -> Vec<Piece> {
    let mut pieces = Vec::new();
    // the statement being read, and the line it began on once it has
    let (mut held, mut began) = (String::new(), None);
    let (mut line, mut quoted, mut comment) = (1, false, false);
    // a file saved with a byte order mark begins after it
    let mut chars = text.strip_prefix('\u{feff}').unwrap_or(text).chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\n' {
            line += 1;
            comment = false;
        }
        // a quote written twice closes its string and opens it again, which comes to the same
        quoted ^= c == '\'' && !comment;
        comment |= c == '-' && !quoted && chars.peek() == Some(&'-');
        if comment {
            held.extend(std::iter::repeat_n(' ', c.len_utf8()));
        } else if c == ';' && !quoted {
            pieces.extend(began.take().map(|line| Piece { place: place.clone(), line, text: std::mem::take(&mut held) }));
            held.clear();
        } else if began.is_some() || !c.is_whitespace() {
            // what is before a statement is no part of it
            if began.is_none() {
                held.clear();
                began = Some(line);
            }
            held.push(c);
        }
    }
    // the last needs nothing to end it
    pieces.extend(began.map(|line| Piece { place: place.clone(), line, text: held }));
    pieces.iter_mut().for_each(|piece| piece.text.truncate(piece.text.trim_end().len()));
    pieces
}

/// Statements to be run in order, each of which parsed
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Script {
    /// The statements
    pieces: Vec<Piece>,
    /// How many of them write
    writes: usize,
    /// The files of those that import one, by the statement's place among them
    imports: BTreeMap<usize, Checked>,
}

impl Script {
    /// Read a script out of one text or several, holding each statement to the schema
    ///
    /// # Arguments
    ///
    /// * `texts` - Where each text came from, and the text
    /// * `skip_bad_rows` - Whether an import skips the rows it cannot read
    ///
    /// # Errors
    ///
    /// The first statement that does not parse, that no script may hold, or whose file cannot be imported.
    pub fn parse<S: QuerySupport>(texts: &[(String, String)], skip_bad_rows: bool) -> Result<Self, Failure> {
        let pieces: Vec<Piece> =
            texts.iter().flat_map(|(place, text)| split(&Arc::from(place.as_str()), text)).collect();
        // every statement is parsed before a file is read, which may take long
        let does = pieces.iter().map(Piece::check::<S>).collect::<Result<Vec<_>, _>>()?;
        let (mut writes, mut files) = (0, BTreeMap::new());
        for (at, (piece, does)) in pieces.iter().zip(does).enumerate() {
            writes += usize::from(!matches!(does, Does::Read | Does::Set));
            if let Does::Import(import) = does {
                let checked = imports::check::<S>(&import, skip_bad_rows);
                files.insert(at, checked.map_err(|why| piece.failed(piece.line, why))?);
            }
        }
        Ok(Script { pieces, writes, imports: files })
    }

    /// The script of one `IMPORT`, as the query box runs it
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    /// * `import` - What it was read as
    /// * `skip_bad_rows` - Whether it skips the rows it cannot read
    ///
    /// # Errors
    ///
    /// Why its file cannot be imported.
    pub fn of_import<S: QuerySupport>(query: &str, import: &Import, skip_bad_rows: bool) -> Result<Self, String> {
        let checked = imports::check::<S>(import, skip_bad_rows)?;
        let piece = Piece { place: Arc::from("IMPORT"), line: 1, text: query.trim().to_owned() };
        Ok(Script { pieces: vec![piece], writes: 1, imports: BTreeMap::from([(0, checked)]) })
    }

    /// What it is as a write: an import where that is all it is
    #[must_use]
    pub fn kind(&self) -> WriteKind {
        match (self.pieces.len(), self.imports.len()) {
            (1, 1) => WriteKind::Import,
            _ => WriteKind::Script,
        }
    }

    /// The file that one of its statements imports, if it does
    ///
    /// # Arguments
    ///
    /// * `at` - The statement's place among them
    #[must_use]
    pub fn import(&self, at: usize) -> Option<&Checked> {
        self.imports.get(&at)
    }

    /// Its statements, in the order they run
    #[must_use]
    pub fn pieces(&self) -> &[Piece] {
        &self.pieces
    }

    /// How many of its statements write
    #[must_use]
    pub fn writes(&self) -> usize {
        self.writes
    }
}

/// What the rows of a script's reads are written as
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Shown {
    /// Aligned columns, for a person
    Table,
    /// A line of the columns' names, then a line a row
    Csv,
    /// An array of an object a row
    Json,
    /// An object a row, each on a line of its own
    Ndjson,
}

impl Shown {
    /// What rows are written as where nothing says: a table to a terminal, and CSV to anything else
    ///
    /// # Arguments
    ///
    /// * `terminal` - Whether they are written to a terminal
    #[must_use]
    pub fn unless_told(terminal: bool) -> Self {
        if terminal { Shown::Table } else { Shown::Csv }
    }
}

/// Where what comes of a script goes
pub trait Output: Send {
    /// Hear that a statement is about to run
    ///
    /// # Arguments
    ///
    /// * `piece` - The statement
    fn begin(&mut self, _piece: &Piece) {}

    /// Write some of a result
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes, whole lines of text
    fn write(&mut self, bytes: &[u8]) -> impl Future<Output = std::io::Result<()>> + Send;

    /// Say what a write did, or what a read's rows do not say of themselves
    ///
    /// # Arguments
    ///
    /// * `said` - What there is to say
    fn note(&mut self, said: &str);

    /// Hear that an import begins, and where to read how far it has got
    ///
    /// # Arguments
    ///
    /// * `progress` - How far it has got
    fn importing(&mut self, _progress: Arc<Progress>) {}
}

/// The process's own streams: results on stdout, and everything else on stderr
#[derive(Debug)]
pub struct Streams(tokio::io::Stdout);

impl Default for Streams {
    /// The streams the process was started with
    fn default() -> Self {
        Streams(tokio::io::stdout())
    }
}

impl Output for Streams {
    /// Write some of a result to stdout
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    async fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.0.write_all(bytes).await?;
        // a write that failed after it was taken is only told of here
        self.0.flush().await
    }

    /// Say what a write did on stderr, so that stdout is results alone
    ///
    /// # Arguments
    ///
    /// * `said` - What it did
    fn note(&mut self, said: &str) {
        // with stderr closed there is nobody to tell
        let _ = writeln!(std::io::stderr(), "{said}");
    }
}

/// The lines a transcript holds, and whether they changed since they were last taken
#[derive(Debug, Default)]
struct Lines {
    /// The lines, the last of them the latest
    kept: VecDeque<String>,
    /// How many were let go of since they were last taken
    dropped: usize,
    /// Whether there is anything to take
    changed: bool,
    /// How far the import it is at has got, if it is at one
    import: Option<Arc<Progress>>,
}

/// What a script came to so far as one text, its latest [`TRANSCRIPT_LINES`] lines
///
/// The script's task adds to it and its tab takes it when it next draws, so however fast the script goes nothing queues behind it.
#[derive(Debug, Clone, Default)]
pub struct Transcript(Arc<Mutex<Lines>>);

impl Transcript {
    /// Add lines, letting go of the earliest there is no room for
    ///
    /// # Arguments
    ///
    /// * `text` - The lines
    pub fn add(&self, text: &str) {
        // nothing panics while it holds this
        let mut lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        lines.kept.extend(text.lines().map(str::to_owned));
        let over = lines.kept.len().saturating_sub(TRANSCRIPT_LINES);
        lines.kept.drain(..over);
        lines.dropped += over;
        lines.changed = true;
    }

    /// The whole text and how many lines were let go of since it was last taken, if any of it changed
    #[must_use]
    pub fn take(&self) -> Option<(String, usize)> {
        let mut lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !std::mem::take(&mut lines.changed) {
            return None;
        }
        let text = lines.kept.iter().fold(String::new(), |text, line| text + line + "\n");
        Some((text, std::mem::take(&mut lines.dropped)))
    }

    /// How far the import it is at has got, if it is at one
    #[must_use]
    pub fn importing(&self) -> Option<String> {
        let lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        lines.import.as_ref().map(|progress| progress.said())
    }
}

impl Output for Transcript {
    /// Write the statement over what comes of it
    ///
    /// # Arguments
    ///
    /// * `piece` - The statement
    fn begin(&mut self, piece: &Piece) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).import = None;
        self.add(&format!("> {}", piece.said()));
    }

    /// Add some of a result
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    async fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.add(&String::from_utf8_lossy(bytes));
        Ok(())
    }

    /// Say what a write did
    ///
    /// # Arguments
    ///
    /// * `said` - What it did
    fn note(&mut self, said: &str) {
        self.add(said);
    }

    /// Keep where to read how far an import has got
    ///
    /// # Arguments
    ///
    /// * `progress` - How far it has got
    fn importing(&mut self, progress: Arc<Progress>) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).import = Some(progress);
    }
}

/// Why a script did not run to its end
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Halt {
    /// A statement failed
    Failed(Failure),
    /// What its results were written to was closed, as `head` closes it once it has read enough
    Closed,
    /// It was asked to stop
    Stopped,
}

/// What turns the rows of one read into bytes
enum Writer {
    /// Aligned columns
    Table(TableWriter),
    /// A file's format, unless nothing is known of its columns
    Rows(RowWriter),
}

/// The rows of one read, on their way out
struct Sink<'a, O> {
    /// What turns them into bytes
    writer: Writer,
    /// Those not written yet
    buffer: Vec<u8>,
    /// Where they go
    out: &'a mut O,
    /// Whether that was closed
    closed: bool,
}

impl<'a, O: Output> Sink<'a, O> {
    /// Start writing the rows of a read
    ///
    /// # Arguments
    ///
    /// * `shown` - What to write them as
    /// * `fields` - Their columns, none where nothing is known of them
    /// * `out` - Where they go
    fn new(shown: Shown, fields: Vec<Field>, out: &'a mut O) -> Self {
        let mut buffer = Vec::new();
        let format = match shown {
            Shown::Table => None,
            Shown::Csv => Some(Format::Csv),
            Shown::Json => Some(Format::Json),
            Shown::Ndjson => Some(Format::Ndjson),
        };
        let writer = match format {
            None => Writer::Table(TableWriter::new(fields)),
            Some(format) => {
                // a line of no names would be a line of nothing
                let nameless = format == Format::Csv && fields.is_empty();
                let rows = RowWriter::new(format, fields);
                if !nameless {
                    rows.start(&mut buffer);
                }
                Writer::Rows(rows)
            }
        };
        Sink { writer, buffer, out, closed: false }
    }

    /// Write what is in the buffer
    async fn flush(&mut self) -> Result<(), String> {
        let written = self.out.write(&self.buffer).await;
        self.buffer.clear();
        written.map_err(|error| {
            self.closed = error.kind() == ErrorKind::BrokenPipe;
            format!("its rows could not be written: {error}")
        })
    }

    /// Write what comes after the last row
    async fn end(&mut self) -> Result<(), String> {
        match &mut self.writer {
            Writer::Table(table) => table.end(&mut self.buffer),
            Writer::Rows(rows) => rows.end(&mut self.buffer),
        }
        self.flush().await
    }
}

impl<O: Output> RowSink for Sink<'_, O> {
    /// Write some rows
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows
    async fn rows(&mut self, rows: &[Vec<String>]) -> Result<(), String> {
        for rows in rows.chunks(ROWS_AT_ONCE) {
            for row in rows {
                match &mut self.writer {
                    Writer::Table(table) => table.row(row, &mut self.buffer),
                    Writer::Rows(writer) => writer.row(row, &mut self.buffer),
                }
            }
            self.flush().await?;
        }
        Ok(())
    }

    /// Say what the rows do not, apart from them
    ///
    /// # Arguments
    ///
    /// * `said` - What there is to say
    fn caution(&mut self, said: &str) {
        self.out.note(said);
    }
}

/// Run a statement that reads, writing its rows
///
/// # Arguments
///
/// * `session` - What to read through, and how
/// * `text` - The statement's text
/// * `statement` - The statement
/// * `shown` - What to write its rows as
/// * `out` - Where they go
///
/// # Errors
///
/// Why it failed, and whether that is only that what it writes to was closed.
async fn read<S, O>(
    session: &Session<S>,
    text: &str,
    statement: Statement<S>,
    shown: Shown,
    out: &mut O,
) -> Result<(), (String, bool)>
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
    O: Output,
{
    // a scan's columns are known before its rows, and a get's come with them
    let (fields, held, pages) = match statement {
        Statement::Get(query) => {
            let table = S::query_table_name(&query).to_string();
            match read_get(session, query).await.map_err(|why| (why, false))? {
                Some((headers, rows)) => (Grid::of_rows::<S, _>(&table, &headers).fields::<S>(), rows, None),
                None => (found_none::<S>(text, &table).fields::<S>(), Vec::new(), None),
            }
        }
        Statement::Total(total) => {
            let fields = Grid::of_aggregate(&total.aggregate.headings).fields::<S>();
            let (row, _) = read_total(session, total).await.map_err(|error| (refusal(&error), false))?;
            (fields, vec![row], None)
        }
        Statement::Scan(scan) => (Grid::of_scan::<S>(&scan).fields::<S>(), Vec::new(), Some(Statement::Scan(scan))),
        Statement::List(list) => (Grid::of_listing().fields::<S>(), Vec::new(), Some(Statement::List(list))),
        Statement::Show(show) => (Grid::of_show::<S>(&show).fields::<S>(), Vec::new(), Some(Statement::Show(show))),
        Statement::Ordered(ordered) => {
            let fields = Grid::of_rows::<S, _>(ordered.table_name, &ordered.headers).fields::<S>();
            (fields, Vec::new(), Some(Statement::Ordered(ordered)))
        }
        Statement::Write(..) | Statement::Source(_) | Statement::Import(_) | Statement::Set(_) | Statement::Explain { .. } | Statement::Watch { .. } => return Err(("it is no read".to_owned(), false)),
    };
    let mut sink = Sink::new(shown, fields, out);
    let written = async {
        sink.rows(&held).await?;
        if let Some(statement) = pages {
            read_pages(session, statement, &mut sink).await?;
        }
        sink.end().await
    }
    .await;
    written.map_err(|why| (why, sink.closed))
}

/// Send a write and wait for what became of it, returning what it did
///
/// # Arguments
///
/// * `session` - What to send through
/// * `write` - The write
/// * `query` - The query it was bound to
///
/// # Errors
///
/// Why it did nothing, or as much as is known where it failed.
async fn send<S>(session: &Session<S>, write: &ParsedWrite, query: S::QueryKinds) -> Result<String, String>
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
    let (kind, table) = (WriteKind::of(write), &write.table().name);
    match session.write(query).await {
        Ok(_) => Ok(outcome(kind, table)),
        Err(error) => Err(write_failure(kind, table, &error)),
    }
}

/// Wait until a script is asked to stop, which is for good where nothing can ask
///
/// # Arguments
///
/// * `stop` - Whether it was
pub(crate) async fn asked(stop: &mut watch::Receiver<bool>) {
    // whoever could ask has gone, so nobody will
    if stop.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Run a script's statements in order, up to the first that fails
///
/// # Arguments
///
/// * `session` - What to run them through, which a `SET` of theirs changes for those after it and for nobody else
/// * `script` - The script
/// * `shown` - What to write the rows of its reads as
/// * `out` - Where what comes of it goes
/// * `stop` - Whether it was asked to stop
///
/// # Errors
///
/// Why it did not run to its end.
pub async fn run<S, O>(
    session: &Session<S>,
    script: &Script,
    shown: Shown,
    out: &mut O,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Halt>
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
    O: Output,
{
    let mut session = session.clone();
    for (at, piece) in script.pieces.iter().enumerate() {
        if *stop.borrow() {
            return Err(Halt::Stopped);
        }
        let failed = |why: String| Halt::Failed(piece.failed(piece.line, why));
        // it parsed when the script was read, and the schema is this program's own
        let statement = Statement::<S>::parse(&piece.text).map_err(|error| failed(error.to_string()))?;
        out.begin(piece);
        match statement {
            // a write that was sent is waited for whatever is asked meanwhile
            Statement::Write(write, query) => {
                let did = send(&session, &write, query).await.map_err(failed)?;
                out.note(&did);
            }
            // what was checked is what is sent, and its bundles that were sent are waited for too
            Statement::Import(_) => {
                let checked = script.import(at).ok_or_else(|| failed("its file was never checked".to_owned()))?;
                let progress = Arc::new(Progress::of(checked.rows));
                out.importing(progress.clone());
                let came = imports::run(session.client(), checked, &progress, stop.clone()).await;
                let said = came.said(&checked.import.table);
                // a row that was refused fails the script, and one that was skipped as asked does not
                if came.failed.is_some() || came.refused > 0 {
                    return Err(failed(said));
                }
                out.note(&said);
            }
            // nothing of it is sent, whatever it is of
            Statement::Explain { statement, query } => out.note(&explained(&session, &statement, &query)),
            Statement::Set(Set::Show) => out.note(session.listed().trim_end()),
            Statement::Set(set) => {
                // a member is connected to before anything after it is sent
                if let Some(name) = session.set(set) {
                    let connected = tokio::select! {
                        connected = session.connect(&name) => connected,
                        () = asked(&mut stop) => return Err(Halt::Stopped),
                    };
                    let pinned = connected.map_err(failed)?;
                    session.pin(Some(pinned));
                }
            }
            statement => {
                let reading = read(&session, &piece.text, statement, shown, out);
                let read = tokio::select! {
                    read = reading => read,
                    () = asked(&mut stop) => return Err(Halt::Stopped),
                };
                read.map_err(|(why, closed)| if closed { Halt::Closed } else { failed(why) })?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The statements of a text, each with its line
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    fn pieces(text: &str) -> Vec<(usize, String)> {
        split(&Arc::from("a.shql"), text).into_iter().map(|piece| (piece.line, piece.text)).collect()
    }

    /// A statement ends at a `;` that is in no string, and is on the line it begins on
    #[test]
    fn statements_are_split_outside_strings() {
        let text = "\u{feff}\n SELECT 1;\n\nINSERT 'a;b''c;\nd' ; ;;SCAN x\n  LIMIT 2\n";
        let expected = [(2, "SELECT 1"), (4, "INSERT 'a;b''c;\nd'"), (5, "SCAN x\n  LIMIT 2")];
        assert_eq!(pieces(text), expected.map(|(line, text)| (line, text.to_owned())));
        for nothing in ["", " \n", ";;", "-- only this", "-- one\n;-- two\n"] {
            assert_eq!(pieces(nothing), [], "{nothing:?}");
        }
    }

    /// A comment is blanked out in place, one in a string is no comment, and a quote in one opens no string
    #[test]
    fn comments_are_blanked_out() {
        let text = "-- it's; é\nSCAN x -- é's;\nWHERE a = '--b' AND c = -1;--end\nSCAN y";
        let expected = [(2, "SCAN x         \nWHERE a = '--b' AND c = -1"), (4, "SCAN y")];
        assert_eq!(pieces(text), expected.map(|(line, text)| (line, text.to_owned())));
    }

    /// A string that is never closed is one statement to the text's end, for its parser to refuse
    #[test]
    fn an_open_string_runs_to_the_end() {
        assert_eq!(pieces("SCAN x; SCAN 'y; SCAN z;\n"), [(1, "SCAN x".to_owned()), (1, "SCAN 'y; SCAN z;".to_owned())]);
    }

    /// A failure names its place and its line, and its statement in one line that is not too long
    #[test]
    fn a_failure_is_said_in_two_lines() {
        let text = format!("SELECT\n  *   FROM {}", "x".repeat(SAID));
        let piece = Piece { place: Arc::from("a.shql"), line: 3, text };
        let said = piece.failed(4, "it is wrong".to_owned()).to_string();
        let (first, second) = said.split_once('\n').expect("two lines");
        assert_eq!(first, "a.shql:4: it is wrong");
        assert!(second.starts_with("    SELECT * FROM xxx") && second.ends_with("x…"), "{second}");
        assert_eq!(second.trim_start().chars().count(), SAID + 1);
    }

    /// A transcript keeps its latest lines, says how many it let go of, and is taken once a change
    #[test]
    fn a_transcript_keeps_its_latest_lines() {
        let transcript = Transcript::default();
        assert!(transcript.take().is_none());
        for at in 0..TRANSCRIPT_LINES + 5 {
            transcript.add(&at.to_string());
        }
        let (text, dropped) = transcript.take().expect("it changed");
        assert_eq!((text.lines().count(), text.lines().next(), dropped), (TRANSCRIPT_LINES, Some("5"), 5));
        assert!(transcript.take().is_none());
        transcript.add("a\nb");
        assert_eq!(transcript.take().map(|(_, dropped)| dropped), Some(2));
    }
}
