//! The queries run, kept for each inventory with when each ran and how it ended
//!
//! Each inventory has a file of its own under the state directory: `history/clusters/<name>.jsonl` for a deployed cluster,
//! and `history/addresses/<address>.jsonl` for a node that was named by its address. A query is a line of it as it starts,
//! and another with the same id as it ends, so a session that is killed still leaves what it ran.
//!
//! **The event loop never waits for the disk**: the file is written on a thread of its own, which has written all it was
//! handed once the [`History`] is dropped. Several sessions may share a file, so each write takes its lock and then checks
//! that the path still names the file it locked, since a session that opens may have put a shorter one in its place.
//!
//! What keeps a file from being read or written stops no UI: the session's own queries are kept all the same, and
//! [`History::place`] says why they are kept nowhere else.

use nucleo_matcher::pattern::{AtomKind, CaseMatching, Normalization, Pattern};
use nucleo_matcher::{Config, Matcher, Utf32Str};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{File, Permissions};
use std::io::{self, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

use crate::files;

/// Who may read and write a history's file: the operator alone
const MODE: u32 = 0o600;

/// How many of an inventory's queries are kept, the oldest let go of first
///
/// None at all keeps nothing on disk, and the session's own are still kept for as long as it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct HistoryCap(pub usize);

impl Default for HistoryCap {
    /// Enough for years of an operator's queries, and few enough to search on every key
    fn default() -> Self {
        Self(10_000)
    }
}

/// What a history is of
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place<'a> {
    /// A deployed cluster, by the name its inventory gives it
    Cluster(&'a str),
    /// A node connected to by its address
    Address(&'a str),
}

impl Place<'_> {
    /// Where its file is, under the state directory
    ///
    /// # Arguments
    ///
    /// * `state` - The state directory
    #[must_use]
    pub fn file(self, state: &Path) -> PathBuf {
        self.under(&state.join("history"), "jsonl")
    }

    /// Where a file kept for it is, under a directory of such files
    ///
    /// # Arguments
    ///
    /// * `kept` - The directory
    /// * `extension` - The file's extension, without its dot
    pub(crate) fn under(self, kept: &Path, extension: &str) -> PathBuf {
        // a directory each, so a cluster that is named as an address is has a file of its own
        let (kind, name) = match self {
            Place::Cluster(name) => ("clusters", name),
            Place::Address(address) => ("addresses", address),
        };
        // anything a path could read as more than a name is written as its bytes
        let mut file = String::with_capacity(name.len());
        for byte in name.bytes() {
            match byte {
                b'.' | b'_' | b':' | b'-' => file.push(char::from(byte)),
                _ if byte.is_ascii_alphanumeric() => file.push(char::from(byte)),
                _ => file.push_str(&format!("%{byte:02X}")),
            }
        }
        kept.join(kind).join(format!("{file}.{extension}"))
    }
}

/// How a query ended
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum How {
    /// It was answered whole
    Done,
    /// It was refused or could not be sent, and this is the first line of why
    Failed(String),
    /// It was cancelled, or its tab ran something else or was closed
    Stopped,
    /// It was a write that was no longer waited for, which may have been applied
    Unknown,
}

/// What came of a query
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ended {
    /// How it ended
    pub how: How,
    /// The rows or objects it handed out, or those a total counted, where it had any to
    pub rows: Option<u64>,
    /// How long it was waited for, in milliseconds
    pub ms: u64,
}

/// A query that was run
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ran {
    /// What tells it from every other
    pub id: Uuid,
    /// When it ran, in milliseconds since 1970
    pub at: u64,
    /// The query as it was typed
    pub query: String,
    /// What came of it, or none while it runs, and for one whose session ended before it did
    pub ended: Option<Ended>,
}

/// Something that happened to a query, which is a line of a history's file
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Event {
    /// It was run
    Started {
        /// What tells it from every other
        id: Uuid,
        /// When it ran, in milliseconds since 1970
        at: u64,
        /// The query as it was typed
        query: String,
    },
    /// It ended
    Ended {
        /// The query
        id: Uuid,
        /// What came of it
        #[serde(flatten)]
        ended: Ended,
    },
}

/// The time now, in milliseconds since 1970
#[must_use]
pub fn now() -> u64 {
    // a clock set before 1970 is as good as one that says 1970
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

/// The queries run, oldest first, and the file they are kept in
#[derive(Debug)]
pub struct History {
    /// The queries
    ran: Vec<Ran>,
    /// The most of them held
    held: usize,
    /// Where they are kept on disk, or why they are not
    place: Result<PathBuf, String>,
    /// What writes them there, if they are
    writer: Option<Writer>,
}

impl Default for History {
    /// No queries yet, kept for as long as the UI runs and no longer
    fn default() -> Self {
        Self::unkept("this program keeps none".to_owned())
    }
}

impl History {
    /// A history that is kept nowhere but here
    ///
    /// # Arguments
    ///
    /// * `why` - Why it is kept on no disk
    fn unkept(why: String) -> Self {
        Self {
            ran: Vec::new(),
            held: HistoryCap::default().0,
            place: Err(why),
            writer: None,
        }
    }

    /// Open an inventory's history in the state directory
    ///
    /// This never fails: what keeps the file from being used is said by [`History::place`], and logged.
    ///
    /// # Arguments
    ///
    /// * `place` - What the history is of
    /// * `cap` - How many queries to keep
    #[must_use]
    pub fn open(place: Place<'_>, cap: HistoryCap) -> Self {
        match shoaladm::config::state_dir() {
            Ok(state) => Self::open_in(&state, place, cap),
            Err(error) => Self::unkept(error.to_string()),
        }
    }

    /// Open an inventory's history in a directory
    ///
    /// # Arguments
    ///
    /// * `state` - The directory, which is made if it is not there
    /// * `place` - What the history is of
    /// * `cap` - How many queries to keep
    #[must_use]
    pub fn open_in(state: &Path, place: Place<'_>, cap: HistoryCap) -> Self {
        // nothing is made for a history nothing would be written to
        if cap.0 == 0 {
            return Self::unkept("`history` is 0".to_owned());
        }
        let path = place.file(state);
        match read(&path, cap.0) {
            Ok(ran) => Self {
                ran,
                held: cap.0,
                writer: Some(Writer::start(path.clone())),
                place: Ok(path),
            },
            Err(error) => {
                let why = format!("{}: {error}", path.display());
                tracing::warn!(why, "the queries run are kept on no disk");
                Self::unkept(why)
            }
        }
    }

    /// Where the queries are kept, or why they are kept on no disk
    ///
    /// # Errors
    ///
    /// When they are kept only while the UI runs, saying why.
    pub fn place(&self) -> Result<&Path, &str> {
        self.place.as_deref().map_err(String::as_str)
    }

    /// Every query held, oldest first
    #[must_use]
    pub fn ran(&self) -> &[Ran] {
        &self.ran
    }

    /// Keep something that happened to a query
    ///
    /// # Arguments
    ///
    /// * `event` - What happened
    pub fn keep(&mut self, event: Event) {
        if let Some(writer) = &self.writer {
            writer.write(&event);
        }
        apply(&mut self.ran, event);
        // the oldest are let go of a tenth at a time, so that few of the queries run move the rest
        if self.ran.len() > self.held + self.held / 10 {
            self.ran.drain(..self.ran.len() - self.held);
        }
    }

    /// The query run before another, passing over any that reads the same as what is shown
    ///
    /// # Arguments
    ///
    /// * `than` - The query to look before, or none for the newest there is
    /// * `shown` - What is shown now
    #[must_use]
    pub fn older(&self, than: Option<Uuid>, shown: &str) -> Option<&Ran> {
        let end = match than {
            // one that was let go of was before every one that is left
            Some(id) => self.ran.iter().rposition(|ran| ran.id == id).unwrap_or(0),
            None => self.ran.len(),
        };
        self.ran[..end].iter().rev().find(|ran| ran.query != shown)
    }

    /// The query run after another, passing over any that reads the same as what is shown
    ///
    /// # Arguments
    ///
    /// * `than` - The query to look after
    /// * `shown` - What is shown now
    #[must_use]
    pub fn newer(&self, than: Uuid, shown: &str) -> Option<&Ran> {
        let start = self.ran.iter().rposition(|ran| ran.id == than).map_or(0, |at| at + 1);
        self.ran[start..].iter().find(|ran| ran.query != shown)
    }

    /// The queries that have what was typed in them, its characters in order but not together, the best match first
    ///
    /// Each is there once however often it ran, as it ran last, and those that match as well are newest first. With nothing
    /// typed every query matches.
    ///
    /// # Arguments
    ///
    /// * `typed` - What was typed
    #[must_use]
    pub fn search(&self, typed: &str) -> Vec<Ran> {
        let mut seen = HashSet::new();
        let newest = self.ran.iter().rev().filter(|ran| seen.insert(ran.query.as_str()));
        ranked(typed, newest, |ran| &ran.query).into_iter().cloned().collect()
    }
}

/// What has what was typed in it, its characters in order but not together, the best match first
///
/// Those that match as well stay in the order they came in. With nothing typed everything matches.
///
/// # Arguments
///
/// * `typed` - What was typed
/// * `all` - What to search
/// * `text` - The text of each that is matched
pub(crate) fn ranked<T>(typed: &str, all: impl Iterator<Item = T>, text: impl Fn(&T) -> &str) -> Vec<T> {
    if typed.trim().is_empty() {
        return all.collect();
    }
    let pattern = pattern(typed);
    let mut matcher = Matcher::new(Config::DEFAULT);
    let mut buffer = Vec::new();
    let mut found: Vec<(u32, T)> = all
        .filter_map(|one| Some((pattern.score(Utf32Str::new(text(&one), &mut buffer), &mut matcher)?, one)))
        .collect();
    // a stable sort, so those that match as well stay as they came
    found.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
    found.into_iter().map(|(_, one)| one).collect()
}

/// The places in a query of the characters that match what was typed, counted in characters
///
/// # Arguments
///
/// * `typed` - What was typed
/// * `query` - The query
#[must_use]
pub fn matched(typed: &str, query: &str) -> HashSet<u32> {
    let mut places = Vec::new();
    // a character at a time, as the query is drawn, where the matcher would otherwise count what is drawn as one as one
    let characters: Vec<char> = query.chars().collect();
    // a query that does not match has none
    let _ = pattern(typed).indices(Utf32Str::Unicode(&characters), &mut Matcher::new(Config::DEFAULT), &mut places);
    places.into_iter().collect()
}

/// What to match queries against: each word typed, a lowercase one in either case
///
/// Nothing typed is an operator, since the characters that would be are ones SHQL is written with.
///
/// # Arguments
///
/// * `typed` - What was typed
fn pattern(typed: &str) -> Pattern {
    Pattern::new(typed, CaseMatching::Smart, Normalization::Smart, AtomKind::Fuzzy)
}

/// Take something that happened to a query into the queries held
///
/// # Arguments
///
/// * `held` - The queries, oldest first
/// * `event` - What happened
fn apply(held: &mut Vec<Ran>, event: Event) {
    match event {
        Event::Started { id, at, query } => held.push(Ran { id, at, query, ended: None }),
        // what ended was run lately, and one let go of since has nowhere to say how
        Event::Ended { id, ended } => {
            if let Some(ran) = held.iter_mut().rev().find(|ran| ran.id == id) {
                ran.ended = Some(ended);
            }
        }
    }
}

/// Write an event as its line of a file
///
/// # Arguments
///
/// * `event` - The event
fn line(event: &Event) -> io::Result<Vec<u8>> {
    let mut line = serde_json::to_vec(event)?;
    line.push(b'\n');
    Ok(line)
}

/// Open a history's file and lock it, making it and its directory if they are not there
///
/// It is readable by the operator alone, since a query holds the values it writes.
///
/// # Arguments
///
/// * `path` - Where the file is
fn locked(path: &Path) -> io::Result<File> {
    files::locked(path, MODE)
}

/// Read a history's file, leaving the newest queries alone in it if it has more than are kept
///
/// # Arguments
///
/// * `path` - Where the file is
/// * `cap` - How many queries to keep
fn read(path: &Path, cap: usize) -> io::Result<Vec<Ran>> {
    let mut file = locked(path)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let mut ran: Vec<Ran> = Vec::new();
    let mut places = HashMap::new();
    // a line cut short, or written by a later version, is passed over
    for event in bytes.split(|byte| *byte == b'\n').filter_map(|line| serde_json::from_slice(line).ok()) {
        match event {
            Event::Started { id, .. } => {
                places.insert(id, ran.len());
                apply(&mut ran, event);
            }
            Event::Ended { id, ended } => {
                if let Some(place) = places.get(&id) {
                    ran[*place].ended = Some(ended);
                }
            }
        }
    }
    if ran.len() > cap {
        ran.drain(..ran.len() - cap);
        replace(path, &ran)?;
    } else if bytes.last().is_some_and(|last| *last != b'\n') {
        // the next line would go on from one that was cut short
        file.write_all(b"\n")?;
    }
    Ok(ran)
}

/// Put a file of these queries alone in the place of a history's, which is locked by whoever calls this
///
/// # Arguments
///
/// * `path` - Where the file is
/// * `ran` - The queries
fn replace(path: &Path, ran: &[Ran]) -> io::Result<()> {
    let mut lines = Vec::new();
    for ran in ran {
        let started = Event::Started { id: ran.id, at: ran.at, query: ran.query.clone() };
        lines.extend(line(&started)?);
        if let Some(ended) = &ran.ended {
            lines.extend(line(&Event::Ended { id: ran.id, ended: ended.clone() })?);
        }
    }
    files::replace(path, &lines, Permissions::from_mode(MODE))
}

/// The thread that writes a history's file
#[derive(Debug)]
struct Writer {
    /// Where its lines go, until it is to end
    lines: Option<Sender<Vec<u8>>>,
    /// The thread, until it is waited for
    thread: Option<JoinHandle<()>>,
}

impl Writer {
    /// Start writing to a file
    ///
    /// # Arguments
    ///
    /// * `path` - Where the file is
    fn start(path: PathBuf) -> Self {
        let (lines, written) = channel();
        let thread = std::thread::spawn(move || write(&path, &written));
        Self {
            lines: Some(lines),
            thread: Some(thread),
        }
    }

    /// Have an event written
    ///
    /// # Arguments
    ///
    /// * `event` - The event
    fn write(&self, event: &Event) {
        // the thread takes lines until this is dropped, and an event always has one
        if let (Some(lines), Ok(line)) = (&self.lines, line(event)) {
            let _ = lines.send(line);
        }
    }
}

impl Drop for Writer {
    /// Wait for everything it was handed to be written
    fn drop(&mut self) {
        // with nothing left that could hand it a line, it ends once it has written those it has
        self.lines = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Write lines to a file as they come, until there are none to come
///
/// # Arguments
///
/// * `path` - Where the file is
/// * `lines` - The lines
fn write(path: &Path, lines: &Receiver<Vec<u8>>) {
    let mut failed = false;
    for line in lines {
        // one write under the lock, so no two sessions' lines are cut into each other
        let written = locked(path).and_then(|mut file| file.write_all(&line));
        // said once, since what stops one line mostly stops them all
        if let Err(error) = written
            && !std::mem::replace(&mut failed, true)
        {
            tracing::warn!(path = %path.display(), %error, "a query run could not be kept");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A name is one part of a path whatever is in it, and no two names have one file
    #[test]
    fn a_name_is_one_file_of_its_own() {
        let state = Path::new("/state");
        let file = |place: Place<'_>| place.file(state).display().to_string();
        assert_eq!(file(Place::Cluster("prod")), "/state/history/clusters/prod.jsonl");
        assert_eq!(file(Place::Address("127.0.0.1:12000")), "/state/history/addresses/127.0.0.1:12000.jsonl");
        assert_eq!(file(Place::Cluster("127.0.0.1:12000")), "/state/history/clusters/127.0.0.1:12000.jsonl");
        // nothing climbs out of the directory, and what stands for a byte is written as one too
        assert_eq!(file(Place::Cluster("../a b")), "/state/history/clusters/..%2Fa%20b.jsonl");
        assert_eq!(file(Place::Cluster("a%20b")), "/state/history/clusters/a%2520b.jsonl");
    }

    /// The two lines of a query read back as they were written, which files on disk already hold
    #[test]
    fn a_line_is_read_as_it_was_written() {
        let id = Uuid::nil();
        let started = Event::Started { id, at: 5, query: "SCAN Film".to_owned() };
        let failed = Ended { how: How::Failed("no".to_owned()), rows: Some(2), ms: 7 };
        let written = [
            (started, r#"{"started":{"id":"00000000-0000-0000-0000-000000000000","at":5,"query":"SCAN Film"}}"#),
            (
                Event::Ended { id, ended: failed },
                r#"{"ended":{"id":"00000000-0000-0000-0000-000000000000","how":{"failed":"no"},"rows":2,"ms":7}}"#,
            ),
        ];
        for (event, text) in written {
            assert_eq!(String::from_utf8(line(&event).unwrap()).unwrap(), format!("{text}\n"));
            assert_eq!(serde_json::from_str::<Event>(text).unwrap(), event);
        }
    }
}
