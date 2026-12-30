//! The sessions kept for each inventory: the tabs each had, the query in each and how they were laid out, to be resumed
//!
//! A session is a file of its own under the state directory, `sessions/clusters/<name>.d/<id>.json` for a deployed cluster, and
//! `sessions/addresses/<address>.d/<id>.json` for a node that was named by its address. It is written as its tabs change, so one that is
//! killed is kept too, and nothing in it is ever run by resuming it.
//!
//! **The event loop never waits for the disk**: a [`Keeper`] hands what changed to a thread, which writes the newest a moment later and
//! has written it once the keeper is dropped. Reading, claiming and changing a session wait for the disk, so the UI does them on
//! another thread.
//!
//! **One process writes a session.** It holds the lock of `<id>.lock` for as long as it has the session open, which the kernel lets go of
//! however it ends. A session that is open somewhere is resumed as a copy, under an id of its own.

use serde::{Deserialize, Serialize};
use std::fs::{File, Permissions};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use uuid::Uuid;

use crate::components::{RowsAs, TabKind, count};
use crate::files;
use crate::history::{Place, now};

/// Who may read and write a session's file: the operator alone, since a query holds the values it writes
const MODE: u32 = 0o600;

/// The version of a session's file, which moves with any change that an older shoalctl would read wrongly
const VERSION: u32 = 1;

/// How long after the first change that is not written yet the newest is
const SETTLES: Duration = Duration::from_millis(500);

/// How many characters of a session's id are shown, which is enough to name it by
const SHORT: usize = 8;

/// How many of an inventory's sessions are kept, and for how long
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionCap {
    /// The most sessions kept, the one changed longest ago let go of first; none at all keeps nothing
    pub keep: usize,
    /// How long a session is kept after it changed last, or for as long as there is room if not said
    pub max_age: Option<Duration>,
}

impl Default for SessionCap {
    /// The newest hundred, however old
    fn default() -> Self {
        Self { keep: 100, max_age: None }
    }
}

/// How the panes of a session were laid out, each by the place of its tab
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Layout {
    /// A pane that shows this tab
    Pane(usize),
    /// Two halves
    Split {
        /// Whether they are beside each other, rather than one under the other
        beside: bool,
        /// The share the first has
        ratio: f32,
        /// The left or the upper one
        first: Box<Layout>,
        /// The other
        second: Box<Layout>,
    },
}

impl Layout {
    /// The tabs that are shown, in the order their panes are laid out in
    #[must_use]
    pub fn tabs(&self) -> Vec<usize> {
        match self {
            Layout::Pane(tab) => vec![*tab],
            Layout::Split { first, second, .. } => [first.tabs(), second.tabs()].concat(),
        }
    }

    /// Whether every pane shows a tab of its own, one of them the active one, and every half has a share
    ///
    /// # Arguments
    ///
    /// * `tabs` - How many tabs there are
    /// * `active` - The place of the active one
    #[must_use]
    pub fn fits(&self, tabs: usize, active: usize) -> bool {
        let mut shown = self.tabs();
        let held = shown.iter().all(|tab| *tab < tabs) && shown.contains(&active);
        let panes = shown.len();
        shown.sort_unstable();
        shown.dedup();
        held && shown.len() == panes && self.shared()
    }

    /// Whether every split leaves both of its halves some room
    fn shared(&self) -> bool {
        match self {
            Layout::Pane(_) => true,
            Layout::Split { ratio, first, second, .. } => *ratio > 0.0 && *ratio < 1.0 && first.shared() && second.shared(),
        }
    }
}

/// What is kept of a tab
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeptTab {
    /// What it is for
    pub kind: TabKind,
    /// What it was called, which is all that a shoalctl older than the names below reads
    pub label: String,
    /// The name the user gave it, if they did
    #[serde(default)]
    pub given: Option<String>,
    /// What it was called without that name, none where it was kept before tabs were named by their queries
    #[serde(default)]
    pub default: Option<String>,
    /// The emoji it had, if it had one
    #[serde(default)]
    pub emoji: Option<char>,
    /// What a session's description calls it, if there is anything to call it by
    #[serde(default)]
    pub about: Option<String>,
    /// What its query box holds
    pub query: String,
    /// Where the cursor is in that, in bytes
    pub cursor: usize,
    /// How it shows its rows
    #[serde(default)]
    pub rows_as: RowsAs,
}

/// What a session had open
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Open {
    /// The query that was open last, which the session is named by
    pub name: String,
    /// The tabs, in their order
    pub tabs: Vec<KeptTab>,
    /// The place of the active one
    pub active: usize,
    /// How the panes were laid out
    pub layout: Layout,
    /// The share of the width the schema's sidebar had, if it was shown
    #[serde(default)]
    pub sidebar: Option<f32>,
}

impl Open {
    /// Whether nothing is typed in any tab, so there is nothing to keep
    #[must_use]
    pub fn blank(&self) -> bool {
        self.tabs.iter().all(|tab| tab.query.trim().is_empty())
    }
}

/// A session, as its file holds it
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeptSession {
    /// The version of the file
    version: u32,
    /// What tells it from every other
    pub id: Uuid,
    /// When it began, in milliseconds since 1970
    pub created: u64,
    /// When what it had open changed last
    pub updated: u64,
    /// What the user says it is for, if they did
    #[serde(default)]
    pub description: Option<String>,
    /// What it had open
    pub open: Open,
}

impl KeptSession {
    /// What it is named by: the query that was open last, on one line
    #[must_use]
    pub fn name(&self) -> String {
        self.open.name.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    /// What it is for, as the user said it or as its tabs tell it
    #[must_use]
    pub fn told(&self) -> String {
        if let Some(description) = &self.description {
            return description.clone();
        }
        let mut told = count(self.open.tabs.len() as u64, "tab");
        let panes = self.open.layout.tabs().len();
        if panes > 1 {
            told.push_str(&format!(" in {panes} panes"));
        }
        // two tabs of one table are called what one is
        let mut about: Vec<&str> = Vec::new();
        for tab in self.open.tabs.iter().filter_map(|tab| tab.about.as_deref()) {
            if !about.contains(&tab) {
                about.push(tab);
            }
        }
        if !about.is_empty() {
            told.push_str(&format!(": {}", about.join(", ")));
        }
        told
    }

    /// The start of its id, which it is named by on a command line
    #[must_use]
    pub fn short(&self) -> String {
        short(self.id)
    }
}

/// The start of a session's id
///
/// # Arguments
///
/// * `id` - The id
#[must_use]
pub fn short(id: Uuid) -> String {
    id.simple().to_string()[..SHORT].to_owned()
}

/// A session, as it is listed
#[derive(Debug, Clone, PartialEq)]
pub struct Listed {
    /// The session
    pub session: KeptSession,
    /// Whether a shoalctl has it open
    pub open: bool,
}

/// What was read of an inventory's sessions
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Read {
    /// The sessions, the one changed last first
    pub sessions: Vec<Listed>,
    /// Why some could not be read or changed
    pub problems: Vec<String>,
}

/// A session that is this process's to go on with
#[derive(Debug)]
pub struct Claimed {
    /// The session, under an id of its own if it is a copy
    pub session: KeptSession,
    /// What keeps it this process's, which a copy has none of until it is written
    lock: Option<Lock>,
}

impl Claimed {
    /// Whether it is a copy of a session that is open somewhere
    #[must_use]
    pub fn copied(&self) -> bool {
        self.lock.is_none()
    }
}

/// What a UI is to resume as it opens
#[derive(Debug)]
pub enum Resume {
    /// One of those kept, picked from their list
    Pick,
    /// This one
    One(Box<Claimed>),
}

/// The lock of a session, held until this is dropped
#[derive(Debug)]
struct Lock {
    /// Where its file is
    path: PathBuf,
    /// The file, which is locked for as long as it is open
    _file: File,
}

impl Lock {
    /// Take a session's lock, unless it is held already
    ///
    /// # Arguments
    ///
    /// * `path` - Where its file is
    fn take(path: &Path) -> io::Result<Option<Self>> {
        let file = files::try_locked(path, MODE)?;
        Ok(file.map(|file| Lock { path: path.to_path_buf(), _file: file }))
    }
}

impl Drop for Lock {
    /// Leave no file behind, while nobody else can hold it yet
    fn drop(&mut self) {
        // one that cannot be removed is as good as none, since nobody holds it
        let _ = std::fs::remove_file(&self.path);
    }
}

/// The sessions of an inventory, or why none is kept
#[derive(Debug, Clone)]
pub struct Sessions {
    /// The directory they are in
    dir: Result<PathBuf, String>,
    /// How many are kept, and for how long
    cap: SessionCap,
}

impl Default for Sessions {
    /// No sessions, as for a program that keeps nothing of the user's
    fn default() -> Self {
        Self::none("this program keeps none")
    }
}

impl Sessions {
    /// Sessions that are not kept
    ///
    /// # Arguments
    ///
    /// * `why` - Why not
    #[must_use]
    pub fn none(why: &str) -> Self {
        Sessions { dir: Err(why.to_owned()), cap: SessionCap::default() }
    }

    /// Find an inventory's sessions in the state directory, reading none
    ///
    /// # Arguments
    ///
    /// * `place` - What they are of
    /// * `cap` - How many to keep, and for how long
    #[must_use]
    pub fn open(place: Place<'_>, cap: SessionCap) -> Self {
        match shoaladm::config::state_dir() {
            Ok(state) => Self::open_in(&state, place, cap),
            Err(error) => Self::none(&error.to_string()),
        }
    }

    /// Find an inventory's sessions in a directory, reading none
    ///
    /// # Arguments
    ///
    /// * `state` - The directory
    /// * `place` - What they are of
    /// * `cap` - How many to keep, and for how long
    #[must_use]
    pub fn open_in(state: &Path, place: Place<'_>, cap: SessionCap) -> Self {
        if cap.keep == 0 {
            return Self::none("`sessions` keeps none");
        }
        Sessions { dir: Ok(place.under(&state.join("sessions"), "d")), cap }
    }

    /// The directory they are in
    ///
    /// # Errors
    ///
    /// When none is kept, saying why.
    pub fn place(&self) -> Result<&Path, &str> {
        self.dir.as_deref().map_err(String::as_str)
    }

    /// Where a session's file is
    ///
    /// # Arguments
    ///
    /// * `id` - The session
    /// * `extension` - `json` for what it had open, and `lock` for its lock
    fn file(&self, id: Uuid, extension: &str) -> Result<PathBuf, String> {
        Ok(self.place()?.join(format!("{id}.{extension}")))
    }

    /// Read every session, the one changed last first
    #[must_use]
    pub fn read(&self) -> Read {
        let mut read = Read::default();
        let dir = match self.place() {
            Ok(dir) => dir,
            Err(why) => {
                read.problems.push(why.to_owned());
                return read;
            }
        };
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            // nothing was kept yet
            Err(error) if error.kind() == io::ErrorKind::NotFound => return read,
            Err(error) => {
                read.problems.push(format!("{}: {error}", dir.display()));
                return read;
            }
        };
        for path in entries.flatten().map(|entry| entry.path()).filter(|path| path.extension().is_some_and(|it| it == "json")) {
            // one cut short, or of a later version, is passed over and left as it is
            match load(&path) {
                Ok(session) => {
                    let open = self.is_open(session.id);
                    read.sessions.push(Listed { session, open });
                }
                Err(why) => tracing::warn!(path = %path.display(), why, "a session could not be read"),
            }
        }
        read.sessions.sort_by_key(|listed| (std::cmp::Reverse(listed.session.updated), listed.session.id));
        read
    }

    /// Whether a shoalctl has a session open
    ///
    /// # Arguments
    ///
    /// * `id` - The session
    fn is_open(&self, id: Uuid) -> bool {
        // one with no lock file is held by nobody, and none is made to find that out
        let Ok(path) = self.file(id, "lock") else { return false };
        File::open(path).is_ok_and(|file| matches!(file.try_lock_shared(), Err(std::fs::TryLockError::WouldBlock)))
    }

    /// Find the one session whose id begins with what was typed
    ///
    /// # Arguments
    ///
    /// * `typed` - The start of an id
    ///
    /// # Errors
    ///
    /// When none does or several do, or none is kept.
    pub fn named(&self, typed: &str) -> Result<Uuid, String> {
        self.place()?;
        let wanted = typed.trim().replace('-', "").to_ascii_lowercase();
        let read = self.read();
        if let Some(problem) = read.problems.first() {
            return Err(problem.clone());
        }
        let begins = |listed: &&Listed| !wanted.is_empty() && listed.session.id.simple().to_string().starts_with(&wanted);
        let found: Vec<&Listed> = read.sessions.iter().filter(begins).collect();
        match found[..] {
            [one] => Ok(one.session.id),
            [] => Err(format!("no session kept here has an id that begins with `{typed}`")),
            _ => Err(format!("{} sessions have an id that begins with `{typed}`: give more of it", found.len())),
        }
    }

    /// Take a session up, or a copy of it if it is open somewhere
    ///
    /// # Arguments
    ///
    /// * `id` - The session
    ///
    /// # Errors
    ///
    /// When it cannot be read or its lock cannot be asked for.
    pub fn claim(&self, id: Uuid) -> Result<Claimed, String> {
        let (path, locked) = (self.file(id, "json")?, self.file(id, "lock")?);
        // it is read under the lock, so that what is gone on with is the last that was written
        let lock = Lock::take(&locked).map_err(|error| format!("{}: {error}", locked.display()))?;
        let mut session = load(&path).map_err(|why| format!("{}: {why}", path.display()))?;
        if lock.is_none() {
            session.id = Uuid::new_v4();
            session.created = now();
        }
        Ok(Claimed { session, lock })
    }

    /// Delete a session that no shoalctl has open
    ///
    /// # Arguments
    ///
    /// * `id` - The session
    ///
    /// # Errors
    ///
    /// When it is open, or its file cannot be deleted.
    pub fn remove(&self, id: Uuid) -> Result<(), String> {
        self.alone(id, |path| match std::fs::remove_file(path) {
            // one that is gone already is as it was to be
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error.to_string()),
            _ => Ok(()),
        })
    }

    /// Say what a session that no shoalctl has open is for
    ///
    /// # Arguments
    ///
    /// * `id` - The session
    /// * `description` - What it is for, or none for what its tabs tell
    ///
    /// # Errors
    ///
    /// When it is open, or its file cannot be read or written.
    pub fn describe(&self, id: Uuid, description: Option<String>) -> Result<(), String> {
        self.alone(id, |path| {
            let mut session = load(path)?;
            session.description = description;
            save(path, &session).map_err(|error| error.to_string())
        })
    }

    /// Do something to a session's file while nobody has it open
    ///
    /// # Arguments
    ///
    /// * `id` - The session
    /// * `change` - What to do to its file
    fn alone(&self, id: Uuid, change: impl FnOnce(&Path) -> Result<(), String>) -> Result<(), String> {
        let (path, locked) = (self.file(id, "json")?, self.file(id, "lock")?);
        let held = Lock::take(&locked).map_err(|error| format!("{}: {error}", locked.display()))?;
        let _held = held.ok_or_else(|| format!("{} is open in another shoalctl, and was left as it is", short(id)))?;
        change(&path).map_err(|why| format!("{}: {why}", path.display()))
    }

    /// Let go of the sessions there is no room for, or that changed too long ago, but for any that is open
    ///
    /// # Arguments
    ///
    /// * `now` - The time now, in milliseconds since 1970
    pub fn prune(&self, now: u64) {
        let oldest = self.cap.max_age.map(|age| now.saturating_sub(u64::try_from(age.as_millis()).unwrap_or(u64::MAX)));
        for (at, listed) in self.read().sessions.iter().enumerate() {
            let old = oldest.is_some_and(|oldest| listed.session.updated < oldest);
            // one that is opened meanwhile keeps its file, since its lock is then held
            if (at >= self.cap.keep || old)
                && !listed.open
                && let Err(why) = self.remove(listed.session.id)
            {
                tracing::warn!(why, "a session that is no longer kept could not be deleted");
            }
        }
    }
}

/// Read a session's file
///
/// # Arguments
///
/// * `path` - Where it is
///
/// # Errors
///
/// When it cannot be read, or is not one this version wrote.
fn load(path: &Path) -> Result<KeptSession, String> {
    let bytes = std::fs::read(path).map_err(|error| error.to_string())?;
    let session: KeptSession = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
    if session.version != VERSION {
        return Err(format!("it is of version {}, and this shoalctl reads {VERSION}", session.version));
    }
    Ok(session)
}

/// Write a session's file in the place of the one there was
///
/// # Arguments
///
/// * `path` - Where it is
/// * `session` - The session
fn save(path: &Path, session: &KeptSession) -> io::Result<()> {
    files::replace(path, &serde_json::to_vec(session)?, Permissions::from_mode(MODE))
}

/// Keeps the session a UI is, as it changes
#[derive(Debug)]
pub struct Keeper {
    /// The inventory's sessions
    sessions: Sessions,
    /// What tells this one from every other
    id: Uuid,
    /// When it began
    created: u64,
    /// What the user says it is for, if they did
    description: Option<String>,
    /// What it had open when that was last looked at, if anything was typed by then
    last: Option<Open>,
    /// The lock it was claimed with, until something is written
    lock: Option<Lock>,
    /// What writes it, once something is to be
    writer: Option<Writer>,
}

impl Default for Keeper {
    /// Keeps nothing
    fn default() -> Self {
        Self::new(Sessions::default())
    }
}

impl Keeper {
    /// Keep a session that begins now, once something is typed in it
    ///
    /// # Arguments
    ///
    /// * `sessions` - The inventory's sessions
    #[must_use]
    pub fn new(sessions: Sessions) -> Self {
        Keeper { sessions, id: Uuid::new_v4(), created: now(), description: None, last: None, lock: None, writer: None }
    }

    /// Go on keeping a session that was claimed, handing back what it had open
    ///
    /// # Arguments
    ///
    /// * `claimed` - The session
    pub fn take_up(&mut self, claimed: Claimed) -> Open {
        let Claimed { session, lock } = claimed;
        *self = Keeper {
            sessions: self.sessions.clone(),
            id: session.id,
            created: session.created,
            description: session.description,
            last: Some(session.open.clone()),
            lock,
            writer: None,
        };
        session.open
    }

    /// The inventory's sessions
    #[must_use]
    pub fn sessions(&self) -> &Sessions {
        &self.sessions
    }

    /// What tells this session from every other
    #[must_use]
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// The query this session was named by last, if it had one
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.last.as_ref().map(|open| open.name.as_str())
    }

    /// Whether this session has anything of its own yet, to be written or resumed
    #[must_use]
    pub fn begun(&self) -> bool {
        self.last.is_some()
    }

    /// Have what is open now written, if anything is typed and it is not what was open before
    ///
    /// # Arguments
    ///
    /// * `open` - What is open
    pub fn keep(&mut self, open: Open) {
        // the last tabs closed on the way out leave the session as it was before
        if self.sessions.place().is_err() || open.blank() || self.last.as_ref() == Some(&open) {
            return;
        }
        self.last = Some(open);
        self.write();
    }

    /// Say what this session is for
    ///
    /// # Arguments
    ///
    /// * `description` - What it is for, or none for what its tabs tell
    pub fn describe(&mut self, description: Option<String>) {
        self.description = description;
        self.write();
    }

    /// Hand the session as it is now to what writes it, starting that if this is the first time
    fn write(&mut self) {
        let Some(open) = self.last.clone() else { return };
        let session = KeptSession {
            version: VERSION,
            id: self.id,
            created: self.created,
            updated: now(),
            description: self.description.clone(),
            open,
        };
        let (sessions, lock) = (&self.sessions, &mut self.lock);
        let writer = self.writer.get_or_insert_with(|| Writer::start(sessions.clone(), lock.take()));
        writer.write(session);
    }

    /// Write what is left to be, and hand back the session's id if it can be resumed
    pub fn finish(&mut self) -> Option<Uuid> {
        // one that was resumed and never changed is there as it was, unless it is a copy
        let there = self.lock.is_some();
        let written = self.writer.take().map(Writer::finish);
        self.lock = None;
        written.unwrap_or(there).then_some(self.id)
    }
}

/// The thread that writes a session's file
#[derive(Debug)]
struct Writer {
    /// Where the session goes each time it changed, until the thread is to end
    changed: Option<Sender<KeptSession>>,
    /// The thread, which says whether the last it was handed was written, until it is waited for
    thread: Option<JoinHandle<bool>>,
}

impl Writer {
    /// Start writing a session
    ///
    /// # Arguments
    ///
    /// * `sessions` - The inventory's sessions
    /// * `lock` - The session's lock, if it is held already
    fn start(sessions: Sessions, lock: Option<Lock>) -> Self {
        let (changed, changes) = channel();
        let thread = std::thread::spawn(move || write(&sessions, lock, &changes));
        Writer { changed: Some(changed), thread: Some(thread) }
    }

    /// Have the session written as it is now
    ///
    /// # Arguments
    ///
    /// * `session` - The session
    fn write(&self, session: KeptSession) {
        if let Some(changed) = &self.changed {
            let _ = changed.send(session);
        }
    }

    /// Wait for the last it was handed to be written, and say whether it was
    fn finish(mut self) -> bool {
        self.wait()
    }

    /// Have the thread end, and wait for it
    fn wait(&mut self) -> bool {
        self.changed = None;
        self.thread.take().is_some_and(|thread| thread.join().unwrap_or(false))
    }
}

impl Drop for Writer {
    /// Wait for the last it was handed to be written
    fn drop(&mut self) {
        self.wait();
    }
}

/// Write a session a moment after it changed, the newest of what came meanwhile, until there is none to come
///
/// Returns whether the last was written.
///
/// # Arguments
///
/// * `sessions` - The inventory's sessions
/// * `lock` - The session's lock, if it is held already
/// * `changes` - The session, each time it changed
fn write(sessions: &Sessions, mut lock: Option<Lock>, changes: &Receiver<KeptSession>) -> bool {
    let (mut written, mut failed, mut pruned) = (false, false, false);
    while let Ok(mut session) = changes.recv() {
        // what is typed is many changes, of which the last is worth a write
        let due = Instant::now() + SETTLES;
        loop {
            match changes.recv_timeout(due.saturating_duration_since(Instant::now())) {
                Ok(newer) => session = newer,
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
            }
        }
        let kept = keep(sessions, &mut lock, &session);
        written = kept.is_ok();
        // said once, since what stops one write mostly stops them all
        if let Err(why) = kept
            && !std::mem::replace(&mut failed, true)
        {
            tracing::warn!(why, "this session could not be kept");
        }
        // room is made for this one as it is first written
        if written && !std::mem::replace(&mut pruned, true) {
            sessions.prune(now());
        }
    }
    written
}

/// Write a session's file, taking its lock first if it is not held yet
///
/// # Arguments
///
/// * `sessions` - The inventory's sessions
/// * `lock` - The session's lock
/// * `session` - The session
fn keep(sessions: &Sessions, lock: &mut Option<Lock>, session: &KeptSession) -> Result<(), String> {
    let path = sessions.file(session.id, "json")?;
    if lock.is_none() {
        // this makes the directory too, and nobody else has an id that was made here
        *lock = Lock::take(&sessions.file(session.id, "lock")?).map_err(|error| format!("{}: {error}", path.display()))?;
    }
    save(&path, session).map_err(|error| format!("{}: {error}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A session of some queries, one pane showing the first
    ///
    /// # Arguments
    ///
    /// * `id` - Its id
    /// * `updated` - When it changed last
    /// * `queries` - The queries
    fn session(id: u128, updated: u64, queries: &[&str]) -> KeptSession {
        let tab = |query: &&str| KeptTab {
            kind: TabKind::Query,
            label: "New query".to_owned(),
            given: None,
            default: Some("New query".to_owned()),
            emoji: None,
            about: query.split_whitespace().nth(1).map(str::to_owned),
            query: (*query).to_owned(),
            cursor: 0,
            rows_as: RowsAs::Grid,
        };
        let open = Open {
            name: queries[0].to_owned(),
            tabs: queries.iter().map(tab).collect(),
            active: 0,
            layout: Layout::Pane(0),
            sidebar: None,
        };
        KeptSession { version: VERSION, id: Uuid::from_u128(id), created: 1, updated, description: None, open }
    }

    /// Put sessions in a directory, as those that wrote them did
    ///
    /// # Arguments
    ///
    /// * `dir` - The state directory
    /// * `cap` - How many are kept
    /// * `all` - The sessions
    fn put(dir: &Path, cap: SessionCap, all: &[KeptSession]) -> Sessions {
        let sessions = Sessions::open_in(dir, Place::Cluster("prod"), cap);
        for session in all {
            keep(&sessions, &mut None, session).expect("it is written");
        }
        sessions
    }

    /// The ids of the sessions there are, the one changed last first
    ///
    /// # Arguments
    ///
    /// * `sessions` - The sessions
    fn ids(sessions: &Sessions) -> Vec<u128> {
        sessions.read().sessions.iter().map(|listed| listed.session.id.as_u128()).collect()
    }

    /// The newest are kept, and of those the ones that changed lately, but one that is open is kept whatever its age
    #[test]
    fn the_newest_are_kept_and_any_that_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let day = 24 * 60 * 60 * 1_000;
        let all: Vec<KeptSession> = (1..=5).map(|at| session(at, u64::try_from(at).unwrap() * day, &["SCAN Film"])).collect();
        let sessions = put(dir.path(), SessionCap { keep: 3, max_age: None }, &all);
        let held = sessions.claim(Uuid::from_u128(1)).unwrap();
        assert!(!held.copied());
        sessions.prune(5 * day);
        assert_eq!(ids(&sessions), [5, 4, 3, 1]);
        // by age, those within the count go too
        let aged = Sessions { cap: SessionCap { keep: 3, max_age: Some(Duration::from_millis(day)) }, ..sessions.clone() };
        aged.prune(5 * day);
        assert_eq!(ids(&aged), [5, 4, 1]);
        // and the one that was open goes once it is not
        drop(held);
        aged.prune(5 * day);
        assert_eq!(ids(&aged), [5, 4]);
    }

    /// A session is named by the start of its id, as long as that is one session's
    #[test]
    fn a_session_is_named_by_the_start_of_its_id() {
        let dir = tempfile::tempdir().unwrap();
        let of = |high: u128| session(high << 96, 1, &["SCAN Film"]);
        let sessions = put(dir.path(), SessionCap::default(), &[of(0x3f2a_9c1e), of(0x3f2a_0000)]);
        let wanted = Uuid::from_u128(0x3f2a_9c1e << 96);
        assert_eq!(sessions.named("3F2A9"), Ok(wanted));
        assert_eq!(sessions.named(&wanted.to_string()), Ok(wanted));
        assert!(sessions.named("3f2a").unwrap_err().contains("2 sessions"));
        for none in ["ffff", "", "zz"] {
            assert!(sessions.named(none).unwrap_err().contains("no session"), "{none}");
        }
    }

    /// One cut short, or of a later version, is passed over and the others are listed
    #[test]
    fn what_cannot_be_read_is_passed_over() {
        let dir = tempfile::tempdir().unwrap();
        let mut later = session(2, 2, &["SCAN Film"]);
        later.version = VERSION + 1;
        let sessions = put(dir.path(), SessionCap::default(), &[session(1, 1, &["SCAN Film"]), later]);
        std::fs::write(sessions.place().unwrap().join("cut.json"), b"{\"version\":1,").unwrap();
        assert_eq!(ids(&sessions), [1]);
        assert_eq!(sessions.read().problems, Vec::<String>::new());
        // and is left where it is
        assert_eq!(std::fs::read_dir(sessions.place().unwrap()).unwrap().count(), 3);
    }

    /// A session tells what it has open until the user says what it is for
    #[test]
    fn a_session_tells_what_it_has_open() {
        let mut kept = session(1, 1, &["SCAN Film\n  LIMIT 5", "SCAN Cast", "SCAN Film", "help"]);
        assert_eq!(kept.name(), "SCAN Film LIMIT 5");
        assert_eq!(kept.told(), "4 tabs: Film, Cast");
        let half = |tab| Box::new(Layout::Pane(tab));
        kept.open.layout = Layout::Split { beside: true, ratio: 0.5, first: half(0), second: half(1) };
        assert_eq!(kept.told(), "4 tabs in 2 panes: Film, Cast");
        kept.description = Some("the duplicate films".to_owned());
        assert_eq!(kept.told(), "the duplicate films");
    }

    /// A layout is used only where each pane has a tab of its own, one of them the active one, and room
    #[test]
    fn a_layout_that_fits_no_tabs_is_not_used() {
        let of = |ratio, first, second| Layout::Split {
            beside: false,
            ratio,
            first: Box::new(Layout::Pane(first)),
            second: Box::new(Layout::Pane(second)),
        };
        assert!(of(0.3, 0, 2).fits(3, 2));
        assert!(!of(0.3, 0, 2).fits(3, 1));
        assert!(!of(0.3, 0, 3).fits(3, 0));
        assert!(!of(0.3, 1, 1).fits(3, 1));
        assert!(!of(0.0, 0, 1).fits(3, 1));
        // what is written reads back the same
        let text = serde_json::to_string(&of(0.3, 0, 2)).unwrap();
        assert_eq!(serde_json::from_str::<Layout>(&text).unwrap(), of(0.3, 0, 2));
    }
}
