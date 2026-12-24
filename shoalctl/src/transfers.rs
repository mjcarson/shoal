//! Objects on their way between a bucket and files, or out of it, and rows on their way to a file: the downloads, uploads,
//! deletes and exports the UI is running, whichever tab they were started from
//!
//! What a download does is in [`crate::downloads`], an upload in [`crate::uploads`], a delete in [`crate::deletes`] and
//! an export in [`crate::exports`]. This is what each is once it runs: a task, how far it has got, how it ended, and the panel that says so.
//!
//! # Invariants
//!
//! **An upload's task is never dropped to cancel it.** What it was sending may land after anything that is done next, so it is
//! asked to stop, and it stops once that is answered and what it wrote of an object is deleted. A delete's is asked too, so that
//! what it sent is known. A download's or an export's is dropped where it waits, since a file is all it leaves.
//!
//! **Quitting waits for uploads alone.** A delete leaves nothing half written, so it ends with the UI as a download and an export do.

use ratatui::{
    Frame,
    layout::Rect,
    text::Line,
    widgets::{Block, Borders, Paragraph},
};
use shoal::client::ListedObject;
use shoal::shared::identity::BucketId;
use shoaladm::wizard::view::human_bytes;
use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, watch};
use tokio::task::AbortHandle;
use tracing::{Level, event};
use uuid::Uuid;

use crate::notices::{Finished, Outcome};
use crate::components::{PickedObject, count, counted, cut_start, grouped, spinner, time_taken};
use crate::theme::{Role, Theme};
use crate::{deletes, downloads, uploads};

/// How long back a transfer's rate is measured over
const RATE_OVER: Duration = Duration::from_secs(5);

/// How long is left between two measures of how much was moved
const SAMPLE_EVERY: Duration = Duration::from_millis(200);

/// How many of the objects a transfer could not move are named under it, the log having them all
const NAMED: usize = 3;

/// How many lines the transfers are drawn in at most, their border among them
const PANEL_HEIGHT: usize = 10;

/// Which way a transfer goes
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Way {
    /// From a bucket to files
    Download,
    /// From files to a bucket
    Upload,
    /// Out of a bucket, to nowhere
    Delete,
    /// From an answer or a scan to a file, its rows and no objects
    Export,
}

impl Way {
    /// What a transfer this way is called
    fn name(self) -> &'static str {
        match self {
            Way::Download => "download",
            Way::Upload => "upload",
            Way::Delete => "delete",
            Way::Export => "export",
        }
    }

    /// What is said of the objects it is done with
    fn past(self) -> &'static str {
        match self {
            Way::Download => "downloaded",
            Way::Upload => "uploaded",
            Way::Delete => "deleted",
            Way::Export => "exported",
        }
    }

    /// What is said of the objects that needed nothing done
    fn already(self) -> &'static str {
        match self {
            Way::Download | Way::Upload | Way::Export => "there already",
            Way::Delete => "gone already",
        }
    }

    /// What is said of the bytes it moved
    fn moved(self) -> &'static str {
        match self {
            Way::Download => "read",
            Way::Upload => "sent",
            Way::Delete => "freed",
            Way::Export => "written",
        }
    }
}

/// What an upload or a delete changed of its bucket, for the trees that show it
#[derive(Debug, Clone)]
pub enum Change {
    /// An object was put, in place of any that was at its path
    Landed(ListedObject),
    /// No object is at this path any more
    Gone(String),
}

/// How far a transfer has got, which its task writes and each frame reads
#[derive(Debug)]
pub(crate) struct Progress {
    /// Which way it goes
    way: Way,
    /// How many objects it is of, of those found so far
    objects: AtomicU64,
    /// How many bytes those hold, or how many tablets an export reads if it reads every one
    bytes: AtomicU64,
    /// Whether every object it is of was found, a bucket still being listed for them if not
    whole: AtomicBool,
    /// How many objects were moved, or deleted, or how many rows were written
    pub landed: AtomicU64,
    /// How many were there already, or gone already where they were to be deleted
    pub same: AtomicU64,
    /// How many could not be moved
    refused: AtomicU64,
    /// How many bytes were moved
    moved: AtomicU64,
    /// How many bytes need no more moving: those moved, and those of every object that is there already or was refused. Of an
    /// export, how many tablets were read to their end
    pub settled: AtomicU64,
    /// The first objects that could not be moved, and why
    named: Mutex<Vec<(String, String)>>,
    /// What it changed of its bucket since it was last asked
    changes: Mutex<Vec<Change>>,
    /// The objects an upload has written a part of and no more
    partial: Mutex<BTreeSet<String>>,
}

/// Take a lock that no panic can leave what it guards half written under
///
/// # Arguments
///
/// * `lock` - The lock
fn taken<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Progress {
    /// The progress of a transfer of some objects that has moved nothing
    ///
    /// # Arguments
    ///
    /// * `way` - Which way it goes
    /// * `known` - The objects of it that are known
    /// * `whole` - Whether those are all of them
    pub fn new(way: Way, known: &[PickedObject], whole: bool) -> Self {
        let mut progress = Progress::of(way, 0, 0);
        progress.found(known);
        *progress.whole.get_mut() = whole;
        progress
    }

    /// The progress of a transfer that has moved nothing, its size known
    ///
    /// # Arguments
    ///
    /// * `way` - Which way it goes
    /// * `objects` - How many objects it is of
    /// * `bytes` - How many bytes those hold
    pub fn of(way: Way, objects: u64, bytes: u64) -> Self {
        Progress {
            way,
            objects: AtomicU64::new(objects),
            bytes: AtomicU64::new(bytes),
            whole: AtomicBool::new(true),
            landed: AtomicU64::new(0),
            same: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            moved: AtomicU64::new(0),
            settled: AtomicU64::new(0),
            named: Mutex::default(),
            changes: Mutex::default(),
            partial: Mutex::default(),
        }
    }

    /// The progress of an export that has written nothing
    ///
    /// # Arguments
    ///
    /// * `tablets` - How many tablets it reads, if it is known to read all of them
    pub fn of_rows(tablets: Option<u64>) -> Self {
        let mut progress = Progress::of(Way::Export, 0, tablets.unwrap_or(0));
        // with no end known there is nothing for what was read to be a part of
        *progress.whole.get_mut() = tablets.is_some();
        progress
    }

    /// Count bytes that were written of an export
    ///
    /// # Arguments
    ///
    /// * `bytes` - How many were
    pub fn wrote(&self, bytes: u64) {
        self.moved.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Count objects that were found to be of it
    ///
    /// # Arguments
    ///
    /// * `found` - The objects
    pub fn found(&self, found: &[PickedObject]) {
        // sizes are what a node said, so their sum is never trusted to fit
        let bytes = found.iter().fold(self.bytes.load(Ordering::Relaxed), |bytes, it| bytes.saturating_add(it.size));
        self.bytes.store(bytes, Ordering::Relaxed);
        self.objects.fetch_add(found.len() as u64, Ordering::Relaxed);
    }

    /// Note that every object of it was found
    pub fn found_all(&self) {
        self.whole.store(true, Ordering::Relaxed);
    }

    /// Count the bytes of an object that was deleted
    ///
    /// # Arguments
    ///
    /// * `bytes` - How many it held
    pub fn freed(&self, bytes: u64) {
        self.moved.fetch_add(bytes, Ordering::Relaxed);
    }

    /// How much of it is done with and how much there is: bytes, objects where it moves none, or an export's tablets
    fn share(&self) -> (u64, u64) {
        match self.way {
            Way::Delete => (self.done(), self.objects.load(Ordering::Relaxed)),
            Way::Download | Way::Upload | Way::Export => {
                let bytes = self.bytes.load(Ordering::Relaxed);
                (self.settled.load(Ordering::Relaxed).min(bytes), bytes)
            }
        }
    }

    /// How many objects are done with, whatever came of them
    fn done(&self) -> u64 {
        [&self.landed, &self.same, &self.refused].iter().map(|count| count.load(Ordering::Relaxed)).sum()
    }

    /// Count an object that could not be moved, and name it if few were
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `why` - Why it could not be moved
    pub fn refuse(&self, path: &str, why: String) {
        event!(Level::WARN, msg = "an object was not transferred", way = self.way.name(), path = path, why = why);
        self.refused.fetch_add(1, Ordering::Relaxed);
        let mut named = taken(&self.named);
        if named.len() < NAMED {
            named.push((path.to_owned(), why));
        }
    }

    /// Count bytes that were read of an object only to tell it from a file, which are none that are to be moved
    ///
    /// # Arguments
    ///
    /// * `bytes` - How many were
    pub fn read_to_tell(&self, bytes: u64) {
        self.moved.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Note what became of an object of the bucket
    ///
    /// # Arguments
    ///
    /// * `change` - What did
    pub fn changed(&self, change: Change) {
        taken(&self.changes).push(change);
    }

    /// Note that an object is written in part, or that it no longer is
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `partial` - Whether it is
    pub fn in_part(&self, path: &str, partial: bool) {
        let mut held = taken(&self.partial);
        match partial {
            true => held.insert(path.to_owned()),
            false => held.remove(path),
        };
    }
}

/// The bytes moved of an object, taken back from what is settled unless they are kept
pub(crate) struct Moving<'a> {
    /// What they are counted in
    progress: &'a Progress,
    /// How many there are
    bytes: u64,
}

impl<'a> Moving<'a> {
    /// Start moving an object
    ///
    /// # Arguments
    ///
    /// * `progress` - What to count its bytes in
    pub fn new(progress: &'a Progress) -> Self {
        Moving { progress, bytes: 0 }
    }

    /// Count more of its bytes
    ///
    /// # Arguments
    ///
    /// * `bytes` - How many more were moved
    pub fn add(&mut self, bytes: u64) {
        self.progress.moved.fetch_add(bytes, Ordering::Relaxed);
        self.progress.settled.fetch_add(bytes, Ordering::Relaxed);
        self.bytes += bytes;
    }

    /// Leave them counted, all of the object having been moved
    pub fn keep(mut self) {
        self.bytes = 0;
    }
}

impl Drop for Moving<'_> {
    /// Take them back, since the object is moved again or not at all
    fn drop(&mut self) {
        self.progress.settled.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// What stops a transfer's task
#[derive(Debug)]
pub(crate) enum Stop {
    /// It is dropped where it waits
    Drop(AbortHandle),
    /// It is asked to, and ends once it has cleaned up. The task is only dropped with the UI
    Ask(Arc<watch::Sender<bool>>, AbortHandle),
}

/// How a transfer ended
#[derive(Debug, Clone, PartialEq, Eq)]
enum Ended {
    /// Every object of it is done with
    Done,
    /// It was cancelled
    Cancelled,
    /// It could not go on
    Failed(String),
}

/// The tab a transfer was started from, which it may outlive
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Origin {
    /// The tab
    pub tab: Uuid,
    /// What it was called as the transfer was started
    pub name: String,
}

/// What a transfer is of, as it is started
pub(crate) struct Started {
    /// What tells its end from another's
    pub id: Uuid,
    /// The tab it was started from
    pub from: Origin,
    /// The bucket it reads or writes, which an export has none of
    pub bucket: Option<BucketId>,
    /// Where it goes, as it is shown
    pub target: String,
    /// How far it has got
    pub progress: Arc<Progress>,
    /// What stops its task
    pub stop: Stop,
}

/// A transfer, running or ended
struct Transfer {
    /// What it is of
    of: Started,
    /// When it was started
    since: Instant,
    /// Whether it was asked to stop
    stopping: bool,
    /// How many bytes had been moved at moments of the last few seconds, or how many objects were done with where it moves
    /// none, or how many rows were written, the earliest first
    samples: VecDeque<(Instant, u64)>,
    /// How it ended and how long it took, once it has
    ended: Option<(Ended, Duration)>,
}

impl Transfer {
    /// Whether it is running, one that is stopping among those
    fn running(&self) -> bool {
        self.ended.is_none()
    }

    /// Note how it ended, unless that is noted already
    ///
    /// # Arguments
    ///
    /// * `ended` - How it did
    fn end(&mut self, ended: Ended) {
        if self.ended.is_none() {
            self.ended = Some((ended, self.since.elapsed()));
        }
    }

    /// Cancel it, returning whether there was anything to cancel
    fn cancel(&mut self) -> bool {
        if !self.running() || self.stopping {
            return false;
        }
        match &self.of.stop {
            // its task is dropped where it waits, and with it every file it was part way through
            Stop::Drop(task) => {
                task.abort();
                self.end(Ended::Cancelled);
            }
            Stop::Ask(asked, _) => {
                asked.send_replace(true);
                self.stopping = true;
            }
        }
        true
    }

    /// Note how much has been moved by now, for the rate
    fn sample(&mut self) {
        let now = Instant::now();
        if self.ended.is_some() || self.samples.back().is_some_and(|(at, _)| now - *at < SAMPLE_EVERY) {
            return;
        }
        let progress = &self.of.progress;
        let moved = match progress.way {
            Way::Delete | Way::Export => progress.done(),
            Way::Download | Way::Upload => progress.moved.load(Ordering::Relaxed),
        };
        self.samples.push_back((now, moved));
        // one from before what the rate is of is kept, to measure it from
        while self.samples.get(1).is_some_and(|(at, _)| now - *at >= RATE_OVER) {
            self.samples.pop_front();
        }
    }

    /// How many bytes a second are being moved, objects deleted or rows written, once there is enough to tell by
    fn rate(&self) -> Option<u64> {
        let ((from, first), (to, last)) = (self.samples.front()?, self.samples.back()?);
        let millis = u64::try_from((*to - *from).as_millis()).ok().filter(|millis| *millis > 0)?;
        Some(last.saturating_sub(*first).saturating_mul(1_000) / millis)
    }

    /// How far an export that is running has got: its rows, their bytes, how much of its table was read and how fast
    fn exporting(&self) -> String {
        let progress = &self.of.progress;
        let mut said = count(progress.landed.load(Ordering::Relaxed), "row");
        said += &format!(", {}", human_bytes(progress.moved.load(Ordering::Relaxed)));
        let (read, all) = progress.share();
        if let Some(percent) = (read * 100).checked_div(all) {
            said += &format!(", {percent}% read");
        }
        if let Some(rate) = self.rate() {
            said += &format!(", {} rows/s", grouped(rate));
        }
        said
    }

    /// What came of it in one line, once it has ended: the mark it is given, what is said, and what both are drawn as
    fn result(&self) -> Option<(char, String, Role)> {
        let load = |count: &AtomicU64| count.load(Ordering::Relaxed);
        let (progress, way) = (&self.of.progress, self.of.progress.way);
        let (landed, same, refused) = (load(&progress.landed), load(&progress.same), load(&progress.refused));
        let (ended, took) = self.ended.as_ref()?;
        let done = match way {
            Way::Export => format!("{} {}", count(landed, "row"), way.past()),
            _ => format!("{} {}", counted(landed), way.past()),
        };
        let mut said = match ended {
            Ended::Done => done,
            // an export that did not end left no file, so nothing of it was exported
            Ended::Cancelled if way == Way::Export => format!("cancelled after {}, no file left", count(landed, "row")),
            Ended::Failed(why) if way == Way::Export => format!("{why}, no file written"),
            Ended::Cancelled => format!("cancelled with {done}"),
            Ended::Failed(why) => format!("{why}, with {done}"),
        };
        if same > 0 {
            said += &format!(", {same} {}", way.already());
        }
        if refused > 0 {
            said += &format!(", {refused} refused");
        }
        // of a file that is not there, how much was written of it says nothing
        if way != Way::Export || matches!(ended, Ended::Done) {
            said += &format!(", {} {} in {}", human_bytes(load(&progress.moved)), way.moved(), time_taken(*took));
        }
        Some(match ended {
            Ended::Done if refused == 0 => ('✓', said, Role::Success),
            Ended::Failed(_) => ('✗', said, Role::Error),
            Ended::Done | Ended::Cancelled => ('!', said, Role::Warning),
        })
    }

    /// The lines this is drawn as: how far it has got or what came of it, then each object named that could not be moved
    ///
    /// # Arguments
    ///
    /// * `width` - The width of each
    /// * `theme` - What it is drawn in
    fn lines(&self, width: usize, theme: &Theme) -> Vec<Line<'static>> {
        let load = |count: &AtomicU64| count.load(Ordering::Relaxed);
        let (progress, way) = (&self.of.progress, self.of.progress.way);
        let refused = load(&progress.refused);
        let (mark, said, role) = match self.result() {
            Some(result) => result,
            None if self.stopping => {
                let said = match way {
                    Way::Delete => "cancelling: the deletes that were sent are waited for",
                    Way::Download | Way::Upload | Way::Export => "cancelling: what was being sent is waited for, then deleted",
                };
                (spinner(self.since.elapsed()), said.to_owned(), Role::Warning)
            }
            None if way == Way::Export => (spinner(self.since.elapsed()), self.exporting(), Role::Text),
            None => {
                // what is still being looked for has no end to be a part of yet
                let whole = progress.whole.load(Ordering::Relaxed);
                let so_far = if whole { "" } else { " found so far" };
                let (settled, all) = progress.share();
                let mut said = format!("{} of {}{so_far}", progress.done(), counted(load(&progress.objects)));
                if way != Way::Delete {
                    said += &format!(", {} of {}", human_bytes(settled), human_bytes(all));
                }
                if let Some(rate) = self.rate() {
                    said += &match way {
                        Way::Delete => format!(", {rate}/s"),
                        _ => format!(", {}/s", human_bytes(rate)),
                    };
                    if whole && let Some(seconds) = all.saturating_sub(settled).checked_div(rate) {
                        said += &format!(", {} left", time_taken(Duration::from_secs(seconds)));
                    }
                }
                (spinner(self.since.elapsed()), said, Role::Text)
            }
        };
        // the path gives way to what is said of it
        let left = width.saturating_sub(said.chars().count() + 4).max(12);
        let line = format!("{mark} {}  {said}", cut_start(&self.of.target, left));
        let mut lines = vec![Line::styled(line, theme.fg(role))];
        let named = taken(&progress.named);
        for (path, why) in named.iter() {
            // a refusal may be of several lines, and a path of anything
            let why: String = why.split_whitespace().collect::<Vec<_>>().join(" ");
            let line = format!("    {}: {why}", cut_start(path, width / 2));
            lines.push(Line::styled(line, theme.fg(Role::Error)));
        }
        let more = refused.saturating_sub(named.len() as u64);
        if more > 0 {
            lines.push(Line::styled(format!("    and {more} more, in the log"), theme.fg(Role::Error)));
        }
        lines
    }
}

/// Every download, upload, delete and export of the UI, the latest last
pub struct Transfers {
    /// The transfers, those that ended among them until they are cleared
    all: Vec<Transfer>,
    /// A turn for each object that may be read at once
    pub(crate) reads: Arc<Semaphore>,
    /// A turn for each file that may be sent at once
    pub(crate) sends: Arc<Semaphore>,
    /// A turn for each object that may be deleted at once
    pub(crate) deletes: Arc<Semaphore>,
}

impl Default for Transfers {
    /// No transfers
    fn default() -> Self {
        Transfers {
            all: Vec::new(),
            reads: Arc::new(Semaphore::new(downloads::AT_ONCE)),
            sends: Arc::new(Semaphore::new(uploads::AT_ONCE)),
            deletes: Arc::new(Semaphore::new(deletes::AT_ONCE)),
        }
    }
}

impl Drop for Transfers {
    /// End every transfer, which removes the files the downloads were part way through
    fn drop(&mut self) {
        for transfer in &self.all {
            let (Stop::Drop(task) | Stop::Ask(_, task)) = &transfer.of.stop;
            task.abort();
        }
    }
}

impl Transfers {
    /// Take on a transfer whose task was just started, those that have ended cleared away
    ///
    /// # Arguments
    ///
    /// * `of` - What it is of
    pub(crate) fn begin(&mut self, of: Started) {
        self.clear_ended();
        self.all.push(Transfer {
            of,
            since: Instant::now(),
            stopping: false,
            samples: VecDeque::new(),
            ended: None,
        });
    }

    /// Note the end of a transfer, unless it was cancelled first, and hand back what to say of it to whoever started it
    ///
    /// There is nothing to say of one that was cancelled, which its user did.
    ///
    /// # Arguments
    ///
    /// * `id` - The transfer
    /// * `outcome` - Why it could not go on, if it could not
    pub fn settle(&mut self, id: Uuid, outcome: Result<(), String>) -> Option<(Origin, Finished)> {
        let transfer = self.all.iter_mut().find(|transfer| transfer.of.id == id && transfer.running())?;
        let ended = match outcome {
            Ok(()) if transfer.stopping => Ended::Cancelled,
            Ok(()) => Ended::Done,
            Err(why) => Ended::Failed(why),
        };
        let (cancelled, failed) = (ended == Ended::Cancelled, matches!(ended, Ended::Failed(_)));
        transfer.end(ended);
        if cancelled {
            return None;
        }
        // an object that was refused is not where it was to go, whatever became of the others
        let progress = &transfer.of.progress;
        let whole = !failed && progress.refused.load(Ordering::Relaxed) == 0;
        let (_, said, _) = transfer.result()?;
        let what = format!("{} {}", progress.way.name(), transfer.of.target);
        let outcome = if whole { Outcome::Done } else { Outcome::Failed };
        Some((transfer.of.from.clone(), Finished::new(outcome, &what, &said)))
    }

    /// Cancel the latest transfer that is running and was not asked to stop, returning whether one was
    pub fn cancel_latest(&mut self) -> bool {
        self.all.iter_mut().rev().any(Transfer::cancel)
    }

    /// Ask every upload and delete to stop, returning whether any upload has yet to
    pub fn stop_writes(&mut self) -> bool {
        self.all.iter_mut().filter(|transfer| matches!(transfer.of.stop, Stop::Ask(..))).for_each(|transfer| {
            transfer.cancel();
        });
        self.uploading() > 0
    }

    /// Whether any transfer goes this way, those that ended and were not cleared among them
    ///
    /// # Arguments
    ///
    /// * `way` - The way
    pub(crate) fn any(&self, way: Way) -> bool {
        self.all.iter().any(|transfer| transfer.of.progress.way == way)
    }

    /// Forget every transfer that ended
    pub fn clear_ended(&mut self) {
        self.all.retain(Transfer::running);
    }

    /// How many transfers are running
    #[must_use]
    pub fn running(&self) -> usize {
        self.all.iter().filter(|transfer| transfer.running()).count()
    }

    /// How many uploads are running, one that is cleaning up among them
    #[must_use]
    pub fn uploading(&self) -> usize {
        self.all.iter().filter(|transfer| transfer.running() && transfer.of.progress.way == Way::Upload).count()
    }

    /// The path of every object an upload wrote a part of and has not deleted
    #[must_use]
    pub fn left_in_part(&self) -> Vec<String> {
        self.all.iter().flat_map(|transfer| taken(&transfer.of.progress.partial).iter().cloned().collect::<Vec<_>>()).collect()
    }

    /// Take what the uploads and deletes changed since this was last asked, each with its bucket and in the order it did
    pub(crate) fn changes(&mut self) -> Vec<(BucketId, Vec<Change>)> {
        let changes = self.all.iter().filter_map(|it| Some((it.of.bucket?, std::mem::take(&mut *taken(&it.of.progress.changes)))));
        changes.filter(|(_, changes)| !changes.is_empty()).collect()
    }

    /// How many transfers are running and how much of them is done, in few words, if any is
    #[must_use]
    pub fn summary(&self) -> Option<String> {
        let mut said = Vec::new();
        for way in [Way::Download, Way::Upload, Way::Delete, Way::Export] {
            let (mut count, mut settled, mut all, mut whole) = (0u32, 0u128, 0u128, true);
            for transfer in self.all.iter().filter(|it| it.running() && it.of.progress.way == way) {
                count += 1;
                let share = transfer.of.progress.share();
                settled += u128::from(share.0);
                all += u128::from(share.1);
                whole &= transfer.of.progress.whole.load(Ordering::Relaxed);
            }
            if count > 0 {
                let many = if count == 1 { "" } else { "s" };
                // empty objects hold nothing to be a part of, nor is there a part of what is still being looked for
                let share = (settled * 100).checked_div(all).filter(|_| whole).map_or_else(String::new, |share| format!(", {share}%"));
                said.push(format!("{count} {}{many}{share}", way.name()));
            }
        }
        (!said.is_empty()).then(|| said.join("  "))
    }

    /// Note how much every transfer has moved by now, for its rate
    pub(crate) fn sample(&mut self) {
        self.all.iter_mut().for_each(Transfer::sample);
    }

    /// The lines the transfers are drawn as, the latest first
    ///
    /// # Arguments
    ///
    /// * `width` - The width of each
    /// * `theme` - What it is drawn in
    fn lines(&self, width: usize, theme: &Theme) -> Vec<Line<'static>> {
        self.all.iter().rev().flat_map(|transfer| transfer.lines(width, theme)).collect()
    }

    /// How many lines of a pane the transfers take, none where there are none
    ///
    /// # Arguments
    ///
    /// * `area` - The pane
    /// * `theme` - What it is drawn in
    #[must_use]
    pub fn height(&self, area: Rect, theme: &Theme) -> u16 {
        if self.all.is_empty() {
            return 0;
        }
        // the tree they are under keeps most of the pane
        let wanted = (self.lines(usize::from(area.width), theme).len() + 2).min(PANEL_HEIGHT);
        u16::try_from(wanted).unwrap_or(u16::MAX).min(area.height / 2)
    }

    /// Draw the transfers
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `cancel` - The key that cancels the latest, as its keymap writes it
    /// * `clear` - The key that clears those that ended
    /// * `theme` - What it is drawn in
    pub fn draw(&self, frame: &mut Frame, area: Rect, cancel: Option<&str>, clear: Option<&str>, theme: &Theme) {
        let title = match (self.running() > 0, cancel, clear) {
            (true, Some(key), _) => format!("Transfers ({key} cancels the latest)"),
            (false, _, Some(key)) => format!("Transfers ({key} clears them)"),
            _ => "Transfers".to_owned(),
        };
        let mut lines = self.lines(usize::from(area.width.saturating_sub(2)), theme);
        lines.truncate(usize::from(area.height.saturating_sub(2)));
        let block =
            Block::default().borders(Borders::ALL).title(title).border_style(theme.fg(Role::Border));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}
