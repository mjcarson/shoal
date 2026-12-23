//! Objects downloaded to files: the downloads the UI is running, whichever tab they were started from
//!
//! A download is one task that reads its objects through [`ObjectFile`](shoal::client::ObjectFile), several at once, each
//! into a temporary file beside where it goes.
//!
//! # Invariants
//!
//! **A file is at its own path only once it is whole and matches its object's CRC-64/NVME.** Until then it is a temporary
//! file, which is removed when what holds it is dropped: by a failure, or by the task's end wherever it waits.
//!
//! **Nothing is written outside the target.** A part of an object's path that is not one plain name is refused, and so is a
//! directory under the target that is a link, since either could lead out of it.
//!
//! **An object is held a range at a time.** Of the objects of every download, [`AT_ONCE`] are read at once.

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use kanal::AsyncSender;
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Style},
    text::Line,
    widgets::{Block, Borders, Paragraph},
};
use shoal::client::{ObjectInfo, Objects, Shoal};
use shoal::shared::checksum::Crc64;
use shoal::traits::QuerySupport;
use shoaladm::wizard::view::human_bytes;
use std::collections::VecDeque;
use std::io::{ErrorKind, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio::task::AbortHandle;
use tracing::{Level, event};
use uuid::Uuid;

use crate::AppEvent;
use crate::components::{Picked, PickedObject, counted, cut_start, refusal, spinner, time_taken};
use crate::tasks;

/// How many objects are read at once, of every download together, as decided with the user (2026-12-23)
pub const AT_ONCE: usize = 8;

/// The most bytes of an object asked for at a time, which is the most a node answers a read with
pub const RANGE: usize = 4 << 20;

/// How often an object that changes while it is read is read again
const TRIES: usize = 3;

/// How long back a download's rate is measured over
const RATE_OVER: Duration = Duration::from_secs(5);

/// How long is left between two measures of how much was read
const SAMPLE_EVERY: Duration = Duration::from_millis(200);

/// How many of the objects a download could not have are named under it, the log having them all
const NAMED: usize = 3;

/// How many lines the downloads are drawn in at most, their border among them
const PANEL_HEIGHT: usize = 10;

/// Whether a part of an object's path is a name a file or a directory can have here, and nothing more than a name
///
/// # Arguments
///
/// * `part` - The part of the path
pub(crate) fn is_a_name(part: &str) -> bool {
    // the platform says what a name is: `..`, `.`, an empty part and one with a separator of its own in it are none
    let mut parts = Path::new(part).components();
    let named = matches!((parts.next(), parts.next()), (Some(Component::Normal(name)), None) if name == part);
    named && !part.contains('\0')
}

/// How far a download has got, which its task writes and each frame reads
#[derive(Debug, Default)]
struct Progress {
    /// How many objects were written to their files
    landed: AtomicU64,
    /// How many were there already
    same: AtomicU64,
    /// How many could not be had
    refused: AtomicU64,
    /// How many bytes were read
    read: AtomicU64,
    /// How many bytes need no more reading: those read, and those of every object that is there already or was refused
    settled: AtomicU64,
    /// The first objects that could not be had, and why
    named: Mutex<Vec<(String, String)>>,
}

impl Progress {
    /// Take the lock on the objects named, which no panic can leave half written
    fn named(&self) -> MutexGuard<'_, Vec<(String, String)>> {
        self.named.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many objects are done with, whatever came of them
    fn done(&self) -> u64 {
        [&self.landed, &self.same, &self.refused].iter().map(|count| count.load(Ordering::Relaxed)).sum()
    }

    /// Count an object that could not be had, and name it if few were
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `why` - Why it could not be had
    fn refuse(&self, path: &str, why: String) {
        event!(Level::WARN, msg = "an object was not downloaded", path = path, why = why);
        self.refused.fetch_add(1, Ordering::Relaxed);
        let mut named = self.named();
        if named.len() < NAMED {
            named.push((path.to_owned(), why));
        }
    }
}

/// How a download ended
#[derive(Debug, Clone, PartialEq, Eq)]
enum Ended {
    /// Every object of it is done with
    Done,
    /// It was cancelled
    Cancelled,
    /// It could not go on
    Failed(String),
}

/// A download, running or ended
#[derive(Debug)]
struct Download {
    /// What tells its end from another's
    id: Uuid,
    /// Where it goes, as it was typed
    target: String,
    /// How many objects it is of
    objects: u64,
    /// How many bytes those hold, as they were listed
    bytes: u64,
    /// How far it has got
    progress: Arc<Progress>,
    /// What ends its task
    task: AbortHandle,
    /// When it was started
    since: Instant,
    /// How many bytes had been read at moments of the last few seconds, the earliest first
    samples: VecDeque<(Instant, u64)>,
    /// How it ended and how long it took, once it has
    ended: Option<(Ended, Duration)>,
}

impl Download {
    /// Note how much has been read by now, for the rate
    fn sample(&mut self) {
        let now = Instant::now();
        if self.ended.is_some() || self.samples.back().is_some_and(|(at, _)| now - *at < SAMPLE_EVERY) {
            return;
        }
        self.samples.push_back((now, self.progress.read.load(Ordering::Relaxed)));
        // one from before what the rate is of is kept, to measure it from
        while self.samples.get(1).is_some_and(|(at, _)| now - *at >= RATE_OVER) {
            self.samples.pop_front();
        }
    }

    /// How many bytes a second are being read, once there is enough to tell by
    fn rate(&self) -> Option<u64> {
        let ((from, first), (to, last)) = (self.samples.front()?, self.samples.back()?);
        let millis = u64::try_from((*to - *from).as_millis()).ok().filter(|millis| *millis > 0)?;
        Some(last.saturating_sub(*first).saturating_mul(1_000) / millis)
    }

    /// The lines this is drawn as: how far it has got or what came of it, then each object named that could not be had
    ///
    /// # Arguments
    ///
    /// * `width` - The width of each
    fn lines(&self, width: usize) -> Vec<Line<'static>> {
        let load = |count: &AtomicU64| count.load(Ordering::Relaxed);
        let (landed, same, refused) =
            (load(&self.progress.landed), load(&self.progress.same), load(&self.progress.refused));
        let read = human_bytes(load(&self.progress.read));
        let (mark, said, colour) = match &self.ended {
            None => {
                let settled = load(&self.progress.settled).min(self.bytes);
                let mut said = format!(
                    "{} of {}, {} of {}",
                    self.progress.done(),
                    counted(self.objects),
                    human_bytes(settled),
                    human_bytes(self.bytes)
                );
                if let Some(rate) = self.rate() {
                    said += &format!(", {}/s", human_bytes(rate));
                    if let Some(seconds) = (self.bytes - settled).checked_div(rate) {
                        said += &format!(", {} left", time_taken(Duration::from_secs(seconds)));
                    }
                }
                (spinner(self.since.elapsed()), said, Color::White)
            }
            Some((ended, took)) => {
                let mut said = match ended {
                    Ended::Done => format!("{} downloaded", counted(landed)),
                    Ended::Cancelled => format!("cancelled with {} downloaded", counted(landed)),
                    Ended::Failed(why) => format!("{why}, with {} downloaded", counted(landed)),
                };
                if same > 0 {
                    said += &format!(", {same} there already");
                }
                if refused > 0 {
                    said += &format!(", {refused} refused");
                }
                said += &format!(", {read} read in {}", time_taken(*took));
                match ended {
                    Ended::Done if refused == 0 => ('✓', said, Color::Green),
                    Ended::Failed(_) => ('✗', said, Color::Red),
                    Ended::Done | Ended::Cancelled => ('!', said, Color::Yellow),
                }
            }
        };
        // the path gives way to what is said of it
        let left = width.saturating_sub(said.chars().count() + 4).max(12);
        let line = format!("{mark} {}  {said}", cut_start(&self.target, left));
        let mut lines = vec![Line::styled(line, Style::default().fg(colour))];
        let named = self.progress.named();
        for (path, why) in named.iter() {
            // a refusal may be of several lines, and a path of anything
            let why: String = why.split_whitespace().collect::<Vec<_>>().join(" ");
            let line = format!("    {}: {why}", cut_start(path, width / 2));
            lines.push(Line::styled(line, Style::default().fg(Color::Red)));
        }
        let more = refused.saturating_sub(named.len() as u64);
        if more > 0 {
            lines.push(Line::styled(format!("    and {more} more, in the log"), Style::default().fg(Color::Red)));
        }
        lines
    }
}

/// Every download of the UI, the latest last
#[derive(Debug)]
pub struct Downloads {
    /// The downloads, those that ended among them until they are cleared
    all: Vec<Download>,
    /// A turn for each object that may be read at once
    turns: Arc<Semaphore>,
}

impl Default for Downloads {
    /// No downloads
    fn default() -> Self {
        Downloads { all: Vec::new(), turns: Arc::new(Semaphore::new(AT_ONCE)) }
    }
}

impl Drop for Downloads {
    /// End every download, which removes the files they were part way through
    fn drop(&mut self) {
        self.all.iter().for_each(|download| download.task.abort());
    }
}

impl Downloads {
    /// Start a download, those that have ended cleared away
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to read through
    /// * `app_tx` - Where its end goes
    /// * `picked` - What to download
    /// * `target` - Where to
    /// * `replace` - Whether a file that is there already and differs is replaced
    pub fn start<S>(
        &mut self,
        shoal: &Arc<Shoal<S>>,
        app_tx: &AsyncSender<AppEvent<S>>,
        picked: Picked,
        target: PathBuf,
        replace: bool,
    ) where
        S: QuerySupport + Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        self.clear_ended();
        let (id, progress) = (Uuid::new_v4(), Arc::new(Progress::default()));
        let (objects, bytes, shown) = (picked.objects.len() as u64, picked.bytes(), target.display().to_string());
        let app_tx = app_tx.clone();
        let post = move |outcome| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::Downloaded { id, outcome }).await;
        };
        let running = run(shoal.clone(), picked, target, replace, progress.clone(), self.turns.clone());
        let answered = post.clone();
        let task = tasks::spawn(async move { answered(running.await).await }, move |said| post(Err(said)));
        self.all.push(Download {
            id,
            target: shown,
            objects,
            bytes,
            progress,
            task,
            since: Instant::now(),
            samples: VecDeque::new(),
            ended: None,
        });
    }

    /// Note the end of a download, unless it was cancelled first
    ///
    /// # Arguments
    ///
    /// * `id` - The download
    /// * `outcome` - Why it could not go on, if it could not
    pub fn settle(&mut self, id: Uuid, outcome: Result<(), String>) {
        if let Some(download) = self.all.iter_mut().find(|download| download.id == id && download.ended.is_none()) {
            let ended = match outcome {
                Ok(()) => Ended::Done,
                Err(why) => Ended::Failed(why),
            };
            download.ended = Some((ended, download.since.elapsed()));
        }
    }

    /// Cancel the latest download that is running, returning whether one was
    pub fn cancel_latest(&mut self) -> bool {
        let Some(download) = self.all.iter_mut().rev().find(|download| download.ended.is_none()) else {
            return false;
        };
        // its task is dropped where it waits, and with it every file it was part way through
        download.task.abort();
        download.ended = Some((Ended::Cancelled, download.since.elapsed()));
        true
    }

    /// Forget every download that ended
    pub fn clear_ended(&mut self) {
        self.all.retain(|download| download.ended.is_none());
    }

    /// How many downloads are running
    #[must_use]
    pub fn running(&self) -> usize {
        self.all.iter().filter(|download| download.ended.is_none()).count()
    }

    /// How many downloads are running and how much of them is done, in few words, if any is
    #[must_use]
    pub fn summary(&self) -> Option<String> {
        let running = self.all.iter().filter(|download| download.ended.is_none());
        let (mut count, mut settled, mut bytes) = (0u32, 0u128, 0u128);
        for download in running {
            count += 1;
            settled += u128::from(download.progress.settled.load(Ordering::Relaxed).min(download.bytes));
            bytes += u128::from(download.bytes);
        }
        let downloads = if count == 1 { "download" } else { "downloads" };
        // empty objects hold nothing to be a part of
        let share = (settled * 100).checked_div(bytes).map_or_else(String::new, |share| format!(", {share}%"));
        (count > 0).then(|| format!("{count} {downloads}{share}"))
    }

    /// Note how much every download has read by now, for its rate
    pub(crate) fn sample(&mut self) {
        self.all.iter_mut().for_each(Download::sample);
    }

    /// The lines the downloads are drawn as, the latest download first
    ///
    /// # Arguments
    ///
    /// * `width` - The width of each
    fn lines(&self, width: usize) -> Vec<Line<'static>> {
        self.all.iter().rev().flat_map(|download| download.lines(width)).collect()
    }

    /// How many lines of a pane the downloads take, none where there are none
    ///
    /// # Arguments
    ///
    /// * `area` - The pane
    #[must_use]
    pub fn height(&self, area: Rect) -> u16 {
        if self.all.is_empty() {
            return 0;
        }
        // the tree they are under keeps most of the pane
        let wanted = (self.lines(usize::from(area.width)).len() + 2).min(PANEL_HEIGHT);
        u16::try_from(wanted).unwrap_or(u16::MAX).min(area.height / 2)
    }

    /// Draw the downloads
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `cancel` - The key that cancels the latest, as its keymap writes it
    /// * `clear` - The key that clears those that ended
    pub fn draw(&self, frame: &mut Frame, area: Rect, cancel: Option<&str>, clear: Option<&str>) {
        let title = match (self.running() > 0, cancel, clear) {
            (true, Some(key), _) => format!("Downloads ({key} cancels the latest)"),
            (false, _, Some(key)) => format!("Downloads ({key} clears them)"),
            _ => "Downloads".to_owned(),
        };
        let mut lines = self.lines(usize::from(area.width.saturating_sub(2)));
        lines.truncate(usize::from(area.height.saturating_sub(2)));
        let block =
            Block::default().borders(Borders::ALL).title(title).border_style(Style::default().fg(Color::DarkGray));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}

/// Where the objects of a download go
#[derive(Debug)]
enum Place {
    /// The one object there is, to this file
    File(PathBuf),
    /// Each under this directory, by what is left of its path
    Under(PathBuf),
}

/// Why an object was not downloaded
#[derive(Debug)]
enum Refused {
    /// This object cannot be had, and the others may be
    Object(String),
    /// Nothing more can be written
    Download(String),
}

/// What came of an object that was not refused
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fetched {
    /// It was written to its file
    Landed,
    /// Its file was there already
    Same,
}

/// Say why a file could not be written, a full disk being the end of the download
///
/// # Arguments
///
/// * `path` - The file or the directory
/// * `error` - What went wrong
fn unwritten(path: &Path, error: &std::io::Error) -> Refused {
    let said = format!("{}: {error}", path.display());
    match error.kind() {
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded => Refused::Download(said),
        _ => Refused::Object(said),
    }
}

/// Make a directory if nothing is there, its parent having to be
///
/// # Arguments
///
/// * `path` - The directory
async fn make_directory(path: &Path) -> std::io::Result<()> {
    match tokio::fs::create_dir(path).await {
        // another object of the same directory may have made it just now
        Err(error) if error.kind() == ErrorKind::AlreadyExists => Ok(()),
        made => made,
    }
}

/// Decide where a download's objects go, making its directory if it is to have one
///
/// # Arguments
///
/// * `picked` - What is downloaded
/// * `target` - The path the user typed
async fn place(picked: &Picked, target: PathBuf) -> Result<Place, String> {
    let said = |path: &Path, error: std::io::Error| format!("{}: {error}", path.display());
    let there = match tokio::fs::metadata(&target).await {
        Ok(there) => Some(there),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => return Err(said(&target, error)),
    };
    let is_directory = there.as_ref().is_some_and(std::fs::Metadata::is_dir);
    // a path that ends in a separator names a directory, whether or not it is there
    let named_so = target.as_os_str().to_string_lossy().ends_with(std::path::is_separator);
    if picked.one && !is_directory && !named_so {
        return Ok(Place::File(target));
    }
    match there {
        Some(_) if !is_directory => return Err(format!("{} is not a directory", target.display())),
        Some(_) => {}
        // only this one is made, so a path mistyped higher up is told rather than made
        None => make_directory(&target).await.map_err(|error| said(&target, error))?,
    }
    Ok(Place::Under(target))
}

/// Where an object goes under a directory, each directory of its path made on the way
///
/// # Arguments
///
/// * `root` - The directory, which the user named and so may be a link
/// * `under` - The object's path from it
async fn file_under(root: &Path, under: &str) -> Result<PathBuf, Refused> {
    let parts: Vec<&str> = under.split('/').collect();
    // every part is judged before anything is made of any
    if let Some(part) = parts.iter().find(|part| !is_a_name(part)) {
        return Err(Refused::Object(format!("'{part}' in its path is no file's name, so it could leave {}", root.display())));
    }
    let mut path = root.to_owned();
    let (name, directories) = parts.split_last().expect("a split gives a part at least");
    for directory in directories {
        path.push(directory);
        make_directory(&path).await.map_err(|error| unwritten(&path, &error))?;
        // what is there is looked at after, so a link that was there first is seen whoever made it
        let there = tokio::fs::symlink_metadata(&path).await.map_err(|error| unwritten(&path, &error))?;
        if there.is_symlink() {
            return Err(Refused::Object(format!("{} is a link, which could leave {}", path.display(), root.display())));
        }
        if !there.is_dir() {
            return Err(Refused::Object(format!("{} is a file, where a directory of its path goes", path.display())));
        }
    }
    path.push(name);
    Ok(path)
}

/// The CRC-64/NVME of a file, read a piece at a time
///
/// # Arguments
///
/// * `path` - The file
async fn checksum_of(path: PathBuf) -> std::io::Result<u64> {
    let read = move || {
        let mut file = std::fs::File::open(path)?;
        let (mut crc, mut buf) = (Crc64::new(), vec![0; 1 << 20]);
        loop {
            match file.read(&mut buf)? {
                0 => return Ok(crc.finish()),
                read => crc.update(&buf[..read]),
            }
        }
    };
    tokio::task::spawn_blocking(read).await.map_err(std::io::Error::other)?
}

/// Whether an object's file is there already, refusing one that is there and is not to be replaced
///
/// # Arguments
///
/// * `path` - Where the object goes
/// * `info` - What the object is
/// * `replace` - Whether a file that differs is replaced
async fn already_there(path: &Path, info: &ObjectInfo, replace: bool) -> Result<bool, Refused> {
    // a link is never followed, so what it leads to is neither read nor written
    let there = match tokio::fs::symlink_metadata(path).await {
        Ok(there) => there,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(unwritten(path, &error)),
    };
    if there.is_dir() {
        return Err(Refused::Object(format!("{} is a directory", path.display())));
    }
    // a length that differs saves reading the file
    if there.is_file() && there.len() == info.size {
        let checksum = checksum_of(path.to_owned()).await.map_err(|error| unwritten(path, &error))?;
        if checksum == info.checksum {
            return Ok(true);
        }
    }
    match replace {
        true => Ok(false),
        false => Err(Refused::Object(format!("{} is there and differs", path.display()))),
    }
}

/// The bytes read of an object, taken back from what is settled unless they are kept
struct Reading<'a> {
    /// What they are counted in
    progress: &'a Progress,
    /// How many there are
    bytes: u64,
}

impl Reading<'_> {
    /// Count more of them
    ///
    /// # Arguments
    ///
    /// * `bytes` - How many more were read
    fn add(&mut self, bytes: u64) {
        self.progress.read.fetch_add(bytes, Ordering::Relaxed);
        self.progress.settled.fetch_add(bytes, Ordering::Relaxed);
        self.bytes += bytes;
    }

    /// Leave them counted, the object being in its file
    fn keep(mut self) {
        self.bytes = 0;
    }
}

impl Drop for Reading<'_> {
    /// Take them back, since the object is read again or not had at all
    fn drop(&mut self) {
        self.progress.settled.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// Start a temporary file in a directory, which is removed once what this returns is dropped
///
/// # Arguments
///
/// * `directory` - The directory
fn temporary(directory: &Path) -> std::io::Result<tempfile::NamedTempFile> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(".shoalctl-").suffix(".part");
    // it becomes the user's own file, so it is as open as any other they make, and not to them alone
    #[cfg(unix)]
    builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
    builder.tempfile_in(directory)
}

/// Download one object to a file
///
/// # Arguments
///
/// * `objects` - The bucket it is in
/// * `object` - The object
/// * `path` - The file
/// * `replace` - Whether a file that is there and differs is replaced
/// * `progress` - What to count its bytes in
async fn fetch<S>(
    objects: Objects<'_, S>,
    object: &PickedObject,
    path: &Path,
    replace: bool,
    progress: &Progress,
) -> Result<Fetched, Refused>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    let refuse = |error| Refused::Object(refusal(&error));
    // a bare name is in the working directory, whose own path is written `.`
    let directory = path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
    for _ in 0..TRIES {
        let mut file = objects.open(&object.path).await.map_err(refuse)?;
        let info = file.info().clone();
        if already_there(path, &info, replace).await? {
            return Ok(Fetched::Same);
        }
        let (written, temporary) = temporary(directory).map_err(|error| unwritten(directory, &error))?.into_parts();
        let mut written = tokio::fs::File::from_std(written);
        // no larger than the object, as most of them are small
        let mut buf = vec![0; usize::try_from(info.size).unwrap_or(RANGE).clamp(1, RANGE)];
        let mut crc = Crc64::new();
        let mut reading = Reading { progress, bytes: 0 };
        loop {
            let read = file.read(&mut buf).await.map_err(|error| Refused::Object(error.to_string()))?;
            if read == 0 {
                break;
            }
            crc.update(&buf[..read]);
            written.write_all(&buf[..read]).await.map_err(|error| unwritten(path, &error))?;
            reading.add(read as u64);
        }
        // a write that failed after it was taken is only told of here
        written.flush().await.map_err(|error| unwritten(path, &error))?;
        drop(written);
        if (crc.len(), crc.finish()) == (info.size, info.checksum) {
            // nothing is waited for from here, so a cancel comes before the file is in its place or after
            let kept = match replace {
                true => temporary.persist(path),
                false => temporary.persist_noclobber(path),
            };
            kept.map_err(|error| unwritten(path, &error.error))?;
            reading.keep();
            return Ok(Fetched::Landed);
        }
        drop(reading);
        // it is only read again if it is another object or another version by now
        let now = objects.stat(&object.path).await.map_err(refuse)?;
        if (now.object, now.content_version) == (info.object, info.content_version) {
            return Err(Refused::Object("the bytes read do not match its checksum".to_owned()));
        }
    }
    Err(Refused::Object(format!("it changed under each of {TRIES} reads of it")))
}

/// Download each object to its file, several at once, counting what came of each
///
/// # Arguments
///
/// * `shoal` - The client to read through
/// * `picked` - What to download
/// * `target` - Where to
/// * `replace` - Whether a file that is there already and differs is replaced
/// * `progress` - Where what came of each is counted
/// * `turns` - A turn for each object that may be read at once
async fn run<S>(
    shoal: Arc<Shoal<S>>,
    picked: Picked,
    target: PathBuf,
    replace: bool,
    progress: Arc<Progress>,
    turns: Arc<Semaphore>,
) -> Result<(), String>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    let place = place(&picked, target).await?;
    let objects = shoal.objects(picked.bucket);
    let one = async |object: &PickedObject| {
        // the turn is another download's to take as well, and is given back however this ends
        let _turn = turns.acquire().await.map_err(|_| Refused::Download("the UI is gone".to_owned()))?;
        let path = match &place {
            Place::File(path) => path.clone(),
            Place::Under(root) => file_under(root, &object.path[picked.base..]).await?,
        };
        fetch(objects, object, &path, replace, &progress).await
    };
    let mut left = picked.objects.iter();
    let mut running = FuturesUnordered::new();
    loop {
        // no more are begun than could all have a turn
        while running.len() < AT_ONCE
            && let Some(object) = left.next()
        {
            let fetching = one(object);
            running.push(async move { (object, fetching.await) });
        }
        let Some((object, fetched)) = running.next().await else {
            return Ok(());
        };
        match fetched {
            Ok(Fetched::Landed) => progress.landed.fetch_add(1, Ordering::Relaxed),
            Ok(Fetched::Same) => {
                progress.same.fetch_add(1, Ordering::Relaxed);
                progress.settled.fetch_add(object.size, Ordering::Relaxed)
            }
            Err(Refused::Object(why)) => {
                progress.refuse(&object.path, why);
                progress.settled.fetch_add(object.size, Ordering::Relaxed)
            }
            // what is still running is dropped with this
            Err(Refused::Download(why)) => return Err(why),
        };
    }
}
