//! The UI's log: the client's events in a file under the state directory, and the latest of them for the log tab
//!
//! The client says why a connection died, or which frame was refused, as `tracing` events and nowhere else. This
//! installs the subscriber that hears them ([item 69](../../docs/src/appendix/resolved/benchmark-tracing.md)).
//!
//! **Nothing here may print**, since the UI is drawn on the terminal stdout and stderr both reach. So the file is
//! a [`CappedFile`] and not `tracing-appender`'s rolling one, which prints when it cannot rotate, and a failure to
//! write is dropped rather than reported. It is written on a thread of its own, so no event waits on a disk.
//!
//! A log that cannot be opened is no reason to refuse a query: the UI runs without the file, and the log tab says
//! why there is none.

use serde::Deserialize;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tracing::Dispatch;
use tracing::level_filters::LevelFilter;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::fmt::writer::{BoxMakeWriter, MakeWriterExt};
use tracing_subscriber::layer::SubscriberExt;

/// The name of the log's file in the state directory
pub const LOG_FILE: &str = "shoalctl.log";

/// The size a log's file is put aside at, the one put aside before it replaced
pub const LOG_CAP: u64 = 8 * 1024 * 1024;

/// The most lines kept for the log tab, the earliest let go of first
pub const KEPT_LINES: usize = 5_000;

/// How the target of each event of ours begins, the client's (`shoal_client`) and the UI's (`shoalctl`) among them
const OURS: &str = "shoal";

/// How much is logged
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct LogLevel(LevelFilter);

impl Default for LogLevel {
    /// Errors, warnings, and what the client did about them
    fn default() -> Self {
        Self(LevelFilter::INFO)
    }
}

impl TryFrom<String> for LogLevel {
    /// Why a level was refused
    type Error = String;

    /// Read a level as a config writes it
    ///
    /// # Arguments
    ///
    /// * `written` - The level's name
    fn try_from(written: String) -> Result<Self, Self::Error> {
        // by name alone, since `tracing`'s own reading takes numbers as well
        let level = match written.as_str() {
            "off" => LevelFilter::OFF,
            "error" => LevelFilter::ERROR,
            "warn" => LevelFilter::WARN,
            "info" => LevelFilter::INFO,
            "debug" => LevelFilter::DEBUG,
            "trace" => LevelFilter::TRACE,
            _ => {
                return Err(format!(
                    "`{written}` is not a level: it is off, error, warn, info, debug or trace"
                ));
            }
        };
        Ok(Self(level))
    }
}

impl LogLevel {
    /// Which events are logged: ours at this level, and any other crate's only where it warns
    fn targets(self) -> Targets {
        Targets::new()
            .with_target(OURS, self.0)
            .with_default(self.0.min(LevelFilter::WARN))
    }
}

/// The latest lines logged, and how many went before them
#[derive(Debug)]
struct Kept {
    /// The lines, the newest last
    lines: VecDeque<String>,
    /// How many lines were let go of, which is the number of the first one kept
    gone: u64,
    /// Where the lines are written, or why they are written nowhere
    place: Result<PathBuf, String>,
}

/// The latest lines logged, shared by the subscriber that adds to them and the tab that shows them
///
/// A line goes by its number, counted from the first ever logged, so a view of them stays where it is as the
/// earliest are let go of.
#[derive(Debug, Clone)]
pub struct LogLines(Arc<Mutex<Kept>>);

impl Default for LogLines {
    /// No lines, as of a UI that nothing is logged for
    fn default() -> Self {
        Self::of(Err("nothing is logged".to_owned()))
    }
}

/// The lines a view has room for
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shown {
    /// The lines, the newest last
    pub lines: Vec<String>,
    /// How many lines there are after these
    pub below: u64,
}

impl LogLines {
    /// No lines yet
    ///
    /// # Arguments
    ///
    /// * `place` - Where they are written, or why they are written nowhere
    fn of(place: Result<PathBuf, String>) -> Self {
        Self(Arc::new(Mutex::new(Kept {
            lines: VecDeque::new(),
            gone: 0,
            place,
        })))
    }

    /// Take the lock on the lines, which no panic can leave half written
    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Where the lines are written, or why they are written nowhere
    pub fn place(&self) -> Result<PathBuf, String> {
        self.kept().place.clone()
    }

    /// Add lines, letting go of the earliest past [`KEPT_LINES`]
    ///
    /// # Arguments
    ///
    /// * `text` - The lines, each ended by a newline
    fn push(&self, text: &str) {
        let mut kept = self.kept();
        for line in text.lines() {
            if kept.lines.len() == KEPT_LINES {
                kept.lines.pop_front();
                kept.gone += 1;
            }
            kept.lines.push_back(line.to_owned());
        }
    }

    /// The number of the line at the top of a view, held to the lines there are
    ///
    /// # Arguments
    ///
    /// * `top` - The line asked for, or none for whichever leaves the newest at the bottom
    /// * `height` - The lines the view has room for
    fn held(kept: &Kept, top: Option<u64>, height: usize) -> (u64, u64) {
        // the last line a view can start at with no room left empty under it
        let last = kept.gone + kept.lines.len().saturating_sub(height) as u64;
        (top.unwrap_or(last).clamp(kept.gone, last), last)
    }

    /// The lines of a view
    ///
    /// # Arguments
    ///
    /// * `top` - The number of the line at its top, or none to show the newest
    /// * `height` - The lines it has room for
    pub fn shown(&self, top: Option<u64>, height: usize) -> Shown {
        let kept = self.kept();
        let (top, last) = Self::held(&kept, top, height);
        // only the lines on screen are copied, however many are kept
        let skipped = usize::try_from(top - kept.gone).unwrap_or(usize::MAX);
        Shown {
            lines: kept.lines.iter().skip(skipped).take(height).cloned().collect(),
            below: last - top,
        }
    }

    /// Where the top of a view is once it is scrolled, or none once it shows the newest line
    ///
    /// # Arguments
    ///
    /// * `top` - The number of the line at its top, or none if it shows the newest
    /// * `height` - The lines it has room for
    /// * `down` - The lines to scroll down by, or up if negative
    pub fn scrolled(&self, top: Option<u64>, height: usize, down: i64) -> Option<u64> {
        let kept = self.kept();
        let (top, last) = Self::held(&kept, top, height);
        let moved = top.saturating_add_signed(down).max(kept.gone);
        (moved < last).then_some(moved)
    }
}

impl Write for LogLines {
    /// Keep an event's lines
    ///
    /// # Arguments
    ///
    /// * `buf` - The event as it was formatted, which the subscriber writes whole
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.push(&String::from_utf8_lossy(buf));
        Ok(buf.len())
    }

    /// There is nothing to flush
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for LogLines {
    /// The lines themselves, by another handle
    type Writer = LogLines;

    /// Hand the subscriber somewhere to write an event
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// A file every session appends to, put aside as `<name>.1` once it is full
///
/// Each write is an event of its own, and goes in as one with the process that logged it, so the events of two
/// sessions are told apart and never cut into each other.
#[derive(Debug)]
pub struct CappedFile {
    /// Where the file is
    path: PathBuf,
    /// Where a full one is put
    aside: PathBuf,
    /// The size it is put aside at
    cap: u64,
    /// The file, which another session may have put aside since it was opened
    file: File,
}

impl CappedFile {
    /// Open a file to add to, making it and its directory if they are not there
    ///
    /// # Arguments
    ///
    /// * `path` - Where the file is
    /// * `cap` - The size it is put aside at
    ///
    /// # Errors
    ///
    /// When the directory cannot be made or the file cannot be opened.
    pub fn open(path: PathBuf, cap: u64) -> io::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = Self::append(&path)?;
        // the name with `.1` after all of it, extension too
        let mut aside = path.clone().into_os_string();
        aside.push(".1");
        Ok(Self {
            path,
            aside: aside.into(),
            cap,
            file,
        })
    }

    /// Open a file to add to, private to the operator, since an error can quote a query
    ///
    /// # Arguments
    ///
    /// * `path` - Where the file is
    fn append(path: &Path) -> io::Result<File> {
        File::options().append(true).create(true).mode(0o600).open(path)
    }

    /// Go on in a new file, putting the full one aside unless another session already has
    fn turn(&mut self) -> io::Result<()> {
        let ours = self.file.metadata()?;
        // the path names another file, or none, once another session put this one aside
        let named = std::fs::metadata(&self.path);
        if named.is_ok_and(|named| (named.dev(), named.ino()) == (ours.dev(), ours.ino())) {
            std::fs::rename(&self.path, &self.aside)?;
        }
        self.file = Self::append(&self.path)?;
        Ok(())
    }
}

impl Write for CappedFile {
    /// Add an event to the file
    ///
    /// # Arguments
    ///
    /// * `buf` - The event as it was formatted
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // the file's own size, since other sessions add to it too
        if self.file.metadata()?.len() >= self.cap {
            // a file that cannot be put aside is added to past its cap, rather than the event lost
            let _ = self.turn();
        }
        // one write, so two sessions' events never cut into each other
        let mut line = format!("[{}] ", std::process::id()).into_bytes();
        line.extend_from_slice(buf);
        self.file.write_all(&line)?;
        Ok(buf.len())
    }

    /// Say that all is written, as it is: a failure here is one `tracing-appender` prints
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A log being kept, whose file has all of it once this is dropped
#[derive(Debug, Default)]
pub struct Log {
    /// The latest lines
    lines: LogLines,
    /// The thread that writes the file, which writes what it was handed as this is dropped
    _writer: Option<WorkerGuard>,
}

impl Log {
    /// The latest lines logged, which go on being added to
    pub fn lines(&self) -> LogLines {
        self.lines.clone()
    }
}

/// Start logging this process's events to the state directory
///
/// This never fails: what keeps the file from being written is what the log tab says in its place.
///
/// # Arguments
///
/// * `level` - How much to log
pub fn start(level: LogLevel) -> Log {
    match shoaladm::config::state_dir() {
        Ok(dir) => start_in(&dir, level),
        // with nowhere to keep a file, the lines are still kept for the tab
        Err(error) => install(open(Err(error.to_string()), level)),
    }
}

/// Start logging this process's events to a directory
///
/// # Arguments
///
/// * `dir` - The directory, which is made if it is not there
/// * `level` - How much to log
pub fn start_in(dir: &Path, level: LogLevel) -> Log {
    // there is one subscriber a process, and a program that installed its own keeps it
    if tracing::dispatcher::has_been_set() {
        return Log {
            lines: LogLines::of(Err("the program this UI is part of keeps a log of its own".to_owned())),
            _writer: None,
        };
    }
    install(open(Ok(dir), level))
}

/// Have a subscriber hear the whole process, handing back its log
///
/// # Arguments
///
/// * `opened` - The subscriber and its log
fn install((subscriber, log): (Dispatch, Log)) -> Log {
    match tracing::dispatcher::set_global_default(subscriber) {
        Ok(()) => log,
        Err(error) => Log {
            lines: LogLines::of(Err(error.to_string())),
            _writer: None,
        },
    }
}

/// Build the subscriber that writes a log, and the log, without having it hear anything yet
///
/// # Arguments
///
/// * `dir` - The directory to keep the file in, or why there is none
/// * `level` - How much to log
pub fn open(dir: Result<&Path, String>, level: LogLevel) -> (Dispatch, Log) {
    // nothing is made for a log nothing would be written to
    let file = match dir {
        _ if level.0 == LevelFilter::OFF => Err("`log_level` is off".to_owned()),
        Ok(dir) => {
            let path = dir.join(LOG_FILE);
            CappedFile::open(path.clone(), LOG_CAP).map_err(|error| format!("{}: {error}", path.display()))
        }
        Err(why) => Err(why),
    };
    let lines = LogLines::of(file.as_ref().map(|file| file.path.clone()).map_err(String::clone));
    // the file is written on a thread of its own, which drops events rather than hold up whoever logs them
    let (writer, guard) = match file {
        Ok(file) => {
            let (writer, guard) = tracing_appender::non_blocking(file);
            (BoxMakeWriter::new(writer), Some(guard))
        }
        Err(_) => (BoxMakeWriter::new(io::sink), None),
    };
    // one layer writes both, so the tab shows what the file holds; what it cannot write it must not print
    let layer = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .log_internal_errors(false)
        .with_writer(writer.and(lines.clone()))
        .with_filter(level.targets());
    let subscriber = Dispatch::new(tracing_subscriber::registry().with(layer));
    (
        subscriber,
        Log {
            lines,
            _writer: guard,
        },
    )
}
