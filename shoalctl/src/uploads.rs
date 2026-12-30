//! Files uploaded into a bucket
//!
//! An upload is one task that sends its files several at once. A file of at most [`CHUNK`] is put whole. A larger one is put as
//! its first chunk and appended a chunk at a time, each waited for before the next is read, so one chunk of it is held.
//!
//! # Invariants
//!
//! **Nothing is sent that was not previewed.** An [`Upload`] is every file with its length and when it was changed, and one that
//! is otherwise by the time it is read is refused.
//!
//! **An operation that was sent is always waited for.** A put or an append dropped where it waits may land after the delete that
//! was to clean up after it. So a cancel is asked for, and looked at between two operations.
//!
//! **What was written of an object is deleted only while it is this upload's.** An append names a path and not an object, and so
//! does a delete, so each answer's object is held to the one that was put, and a path that has another is left alone.

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use kanal::AsyncSender;
use shoal::client::{Errors, ListedObject, ObjectInfo, Objects, PutOptions, Shoal};
use shoal::shared::checksum::Crc64;
use shoal::shared::identity::BucketId;
use shoal::shared::objects::{Attributes, object_id};
use shoal::shared::protocol::object::{ObjectOp, ObjectOutcome, judge_op};
use shoal::traits::QuerySupport;
use std::fs::Metadata;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;
use tokio::fs::File;
use tokio::sync::{Semaphore, watch};
use uuid::Uuid;

use crate::AppEvent;
use crate::components::{path_typed, refusal};
use crate::same::{Untold, fill, holds_the_same, known_checksum};
use crate::tasks;
use crate::transfers::{Change, Moving, Origin, Progress, Started, Stop, Transfers, Way};

/// The most of a file that is held and sent at a time, as decided with the user (2026-12-23): four of a pool's default stripes,
/// which its node writes at once
pub const CHUNK: usize = 16 << 20;

/// How many files are sent at once, of every upload together, as decided with the user (2026-12-23)
pub const AT_ONCE: usize = 8;

/// How often a put its node gave up on is made again, each time as another object
const TRIES: usize = 3;

/// A file to be uploaded, as it was when it was previewed
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalFile {
    /// Where it is
    pub path: PathBuf,
    /// The path of the object it becomes
    pub object: String,
    /// Its length in bytes
    pub size: u64,
    /// When it was changed, where the filesystem says
    pub modified: Option<SystemTime>,
}

impl LocalFile {
    /// Whether the file is still what was previewed
    ///
    /// # Arguments
    ///
    /// * `now` - What it is now
    fn is_still(&self, now: &Metadata) -> bool {
        now.is_file() && now.len() == self.size && now.modified().ok() == self.modified
    }
}

/// Files to be uploaded, which is the whole of what is previewed and then sent
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Upload {
    /// The bucket they go to
    pub bucket: BucketId,
    /// Each of them
    pub files: Vec<LocalFile>,
    /// Whether an object that is there already and differs is replaced
    pub replace: bool,
}

impl Upload {
    /// How many bytes the files hold
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.files.iter().fold(0, |bytes: u64, file| bytes.saturating_add(file.size))
    }
}

/// The files some paths name, and what of them is not among those
#[derive(Debug, Clone)]
pub struct Gathered {
    /// The files
    pub upload: Upload,
    /// How many entries of their directories were left out, being links or no files at all
    pub left_out: u64,
}

/// The media type a file's name says it has
///
/// # Arguments
///
/// * `path` - The file, or the object it becomes
fn content_type(path: &str) -> String {
    mime_guess::from_path(path).first_raw().unwrap_or("application/octet-stream").to_owned()
}

/// Split a line into words as a shell does, by its spaces, quotes and backslashes, or nothing where a quote is not closed
///
/// # Arguments
///
/// * `line` - The line
fn words(line: &str) -> Option<Vec<String>> {
    let mut found = Vec::new();
    // a word that is quoted may be empty, so having one is not told by its length
    let mut word: Option<String> = None;
    let mut quote = None;
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(open), c) if c == open => quote = None,
            // a backslash is only itself within single quotes
            (None | Some('"'), '\\') => word.get_or_insert_default().push(chars.next()?),
            (Some(_), c) => word.get_or_insert_default().push(c),
            (None, '\'' | '"') => {
                quote = Some(c);
                word.get_or_insert_default();
            }
            (None, c) if c.is_whitespace() => found.extend(word.take()),
            (None, c) => word.get_or_insert_default().push(c),
        }
    }
    found.extend(word);
    quote.is_none().then_some(found)
}

/// The path a word names: that of a `file://` URL, or itself
///
/// # Arguments
///
/// * `word` - The word
fn path_of(word: &str) -> Result<PathBuf, String> {
    let Some(rest) = word.strip_prefix("file://") else {
        return path_typed(word).map_err(str::to_owned);
    };
    // a host may be before the path, and is this one if it is
    let path = rest.find('/').map_or("", |at| &rest[at..]);
    let mut bytes = Vec::with_capacity(path.len());
    let mut left = path.as_bytes();
    while let [first, rest @ ..] = left {
        let hex = |digit: u8| char::from(digit).to_digit(16);
        // a `%` and two digits is a byte, and any other is itself
        if let (b'%', [high, low, after @ ..]) = (first, rest)
            && let (Some(high), Some(low)) = (hex(*high), hex(*low))
        {
            bytes.push(u8::try_from(high * 16 + low).expect("two hex digits are a byte"));
            left = after;
        } else {
            bytes.push(*first);
            left = rest;
        }
    }
    String::from_utf8(bytes).map(PathBuf::from).map_err(|_| format!("{word}: its path is not text"))
}

/// The paths a line names, as it was typed or as a terminal pastes what is dropped on it
///
/// The whole line is a path if there is anything at it. Else it is words, each of which has to be one.
///
/// # Arguments
///
/// * `line` - The line
fn paths_of(line: &str) -> Result<Vec<PathBuf>, String> {
    let line = line.trim();
    if line.is_empty() {
        return Err("type the path to upload".to_owned());
    }
    let whole = path_typed(line).map_err(str::to_owned)?;
    if whole.exists() {
        return Ok(vec![whole]);
    }
    let words = words(line).ok_or_else(|| format!("{line}: a quote in it is not closed"))?;
    let mut paths = Vec::new();
    for word in words {
        let path = path_of(&word)?;
        // what is not there says why, and a line that is no path at all says it of its first word
        std::fs::metadata(&path).map_err(|error| format!("{}: {error}", path.display()))?;
        paths.push(path);
    }
    Ok(paths)
}

/// Find every file some paths name, and the object each becomes, refusing them all if any object could not be put
///
/// A file goes under the directory by its name, and a directory's by its name and then their own paths in it. This reads the
/// disk, so it is never called where the UI would wait for it.
///
/// # Arguments
///
/// * `line` - The paths, as they were typed or pasted
/// * `bucket` - The bucket they go to
/// * `under` - The directory of it they go under, its last `/` among it
/// * `replace` - Whether an object that is there already and differs is replaced
/// * `stop` - Set once nobody waits for this any more
pub fn gather(
    line: &str,
    bucket: BucketId,
    under: &str,
    replace: bool,
    stop: &AtomicBool,
) -> Result<Gathered, String> {
    let said = |path: &Path, error: std::io::Error| format!("{}: {error}", path.display());
    let mut found: Vec<(PathBuf, String, Metadata)> = Vec::new();
    let mut within: Vec<(PathBuf, String)> = Vec::new();
    let mut left_out = 0;
    for path in paths_of(line)? {
        // what is named may be a link, or `.`, whose own name is wherever it leads
        let there = std::fs::metadata(&path).map_err(|error| said(&path, error))?;
        let named = match path.file_name() {
            Some(name) => name.to_owned(),
            None => {
                let whole = path.canonicalize().map_err(|error| said(&path, error))?;
                whole.file_name().ok_or_else(|| format!("{} has no name to go by", path.display()))?.to_owned()
            }
        };
        let name = named.to_str().ok_or_else(|| format!("{}: its name is not text", path.display()))?;
        let object = format!("{under}{name}");
        match (there.is_dir(), there.is_file()) {
            (true, _) => within.push((path, object)),
            (_, true) => found.push((path, object, there)),
            _ => return Err(format!("{} is no file and no directory", path.display())),
        }
    }
    // without recursion, as a directory may be of any depth
    while let Some((directory, prefix)) = within.pop() {
        for entry in std::fs::read_dir(&directory).map_err(|error| said(&directory, error))? {
            if stop.load(Ordering::Relaxed) {
                return Err("it was cancelled".to_owned());
            }
            let entry = entry.map_err(|error| said(&directory, error))?;
            let path = entry.path();
            let kind = entry.file_type().map_err(|error| said(&path, error))?;
            // a link may lead out of the directory or back into it, and anything else has no bytes to send
            if !kind.is_dir() && !kind.is_file() {
                left_out += 1;
                continue;
            }
            let name = entry.file_name();
            let name = name.to_str().ok_or_else(|| format!("{}: its name is not text", path.display()))?;
            let object = format!("{prefix}/{name}");
            match kind.is_dir() {
                true => within.push((path, object)),
                false => {
                    let there = entry.metadata().map_err(|error| said(&path, error))?;
                    found.push((path, object, there));
                }
            }
        }
    }
    if found.is_empty() {
        return Err("there is no file in it to upload".to_owned());
    }
    found.sort_by(|a, b| a.1.cmp(&b.1));
    let mut files: Vec<LocalFile> = Vec::with_capacity(found.len());
    for (path, object, there) in found {
        // two directories may each have a file of one name
        if files.last().is_some_and(|last| last.object == object) {
            return Err(format!("two of the files would both be {object}"));
        }
        // the bounds are the wire's own, so nothing is sent that a node would refuse by them
        let mut op = ObjectOp::put(Uuid::nil(), bucket, &object, there.len(), 0);
        op.attributes = Some(attributes(&object));
        judge_op(&op, u64::MAX, true).map_err(|(_, why)| format!("nothing was sent: {}: {why}", path.display()))?;
        files.push(LocalFile { path, object, size: there.len(), modified: there.modified().ok() });
    }
    Ok(Gathered { upload: Upload { bucket, files, replace }, left_out })
}

/// What an object says about itself
///
/// # Arguments
///
/// * `object` - Its path
fn attributes(object: &str) -> Attributes {
    Attributes { content_type: content_type(object), ..Attributes::default() }
}

impl Transfers {
    /// Start an upload, those that have ended cleared away
    ///
    /// This sends it. What was asked for is held to the write guard before this is called ([`crate::guard`]).
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to write through
    /// * `app_tx` - Where its end goes
    /// * `from` - The tab it is started from
    /// * `upload` - What to upload
    /// * `target` - Where to, as it is shown
    pub(crate) fn upload<S>(
        &mut self,
        shoal: &Arc<Shoal<S>>,
        app_tx: &AsyncSender<AppEvent<S>>,
        from: Origin,
        upload: Upload,
        target: String,
    ) where
        S: QuerySupport + Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        let (id, bucket) = (Uuid::new_v4(), upload.bucket);
        let progress = Arc::new(Progress::of(Way::Upload, upload.files.len() as u64, upload.bytes()));
        let ask = Arc::new(watch::Sender::new(false));
        let app_tx = app_tx.clone();
        let post = move |outcome| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::Transferred { id, outcome }).await;
        };
        let running = run(shoal.clone(), upload, progress.clone(), self.sends.clone(), ask.clone());
        let answered = post.clone();
        let task = tasks::spawn(async move { answered(running.await).await }, move |said| post(Err(said)));
        self.begin(Started { id, from, bucket: Some(bucket), target, progress, stop: Stop::Ask(ask, task) });
    }
}

/// Why a file was not uploaded
#[derive(Debug)]
enum Refused {
    /// This file cannot be, and the others may be
    File(String),
    /// Nothing more can be
    Upload(String),
    /// The upload was asked to stop
    Stopped,
}

/// What came of a file that was not refused
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// It is an object now
    Landed,
    /// It was one already
    Same,
}

/// Whether what a write of an object came to is what a write of any other in its bucket would
///
/// # Arguments
///
/// * `error` - What came back
pub(crate) fn ends_all(error: &Errors) -> bool {
    match error {
        Errors::Object { outcome, .. } => {
            matches!(outcome, ObjectOutcome::UnknownBucket | ObjectOutcome::NotReady | ObjectOutcome::Unsupported)
        }
        // the client tried for as long as it does, so the next would wait as long
        _ => true,
    }
}

/// Say why an operation came to nothing, one that would come to nothing for every file being the end of the upload
///
/// # Arguments
///
/// * `error` - What came back
fn failed(error: &Errors) -> Refused {
    let said = refusal(error);
    match ends_all(error) {
        true => Refused::Upload(said),
        false => Refused::File(said),
    }
}

/// One file being sent
struct Sending<'a, S: QuerySupport> {
    /// The bucket it goes to
    objects: Objects<'a, S>,
    /// The file
    file: &'a LocalFile,
    /// What to count its bytes in
    progress: &'a Progress,
    /// Whether the upload was asked to stop
    asked: watch::Receiver<bool>,
}

impl<S> Sending<'_, S>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    /// Stop here if the upload was asked to
    fn go_on(&self) -> Result<(), Refused> {
        match *self.asked.borrow() {
            true => Err(Refused::Stopped),
            false => Ok(()),
        }
    }

    /// Say why the file could not be read
    ///
    /// # Arguments
    ///
    /// * `error` - What went wrong
    fn unread(&self, error: &std::io::Error) -> Refused {
        Refused::File(format!("{}: {error}", self.file.path.display()))
    }

    /// Refuse the file if it is no longer what was previewed
    ///
    /// # Arguments
    ///
    /// * `file` - The file, open
    async fn unchanged(&self, file: &File) -> Result<(), Refused> {
        let now = file.metadata().await.map_err(|error| self.unread(&error))?;
        match self.file.is_still(&now) {
            true => Ok(()),
            false => Err(Refused::File(format!("{} changed since it was previewed", self.file.path.display()))),
        }
    }

    /// Put the first bytes of the object, or all of them, returning the id the object has if it was put at all
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    async fn put(&self, bytes: &[u8]) -> (u128, Result<ObjectInfo, Errors>) {
        let path = &self.file.object;
        let options = PutOptions::default().attributes(attributes(path));
        let mut tries = 0;
        loop {
            // the identity is ours, so the object's id is known even where the answer is lost
            let identity = Uuid::now_v7();
            let put = self.objects.put_with(path, bytes, &options.clone().identity(identity)).await;
            tries += 1;
            match put {
                // nothing of it is current, and its identity is never put again, so it takes another
                Err(Errors::Object { outcome: ObjectOutcome::Abandoned, .. }) if tries < TRIES => {}
                put => return (object_id(&identity, path), put),
            }
        }
    }

    /// Note an object that is whole, for the trees that show its bucket
    ///
    /// # Arguments
    ///
    /// * `info` - What it is
    fn landed(&self, info: &ObjectInfo) {
        self.progress.changed(Change::Landed(ListedObject {
            path: self.file.object.clone(),
            object: info.object,
            content_version: info.content_version,
            size: info.size,
            created_ms: info.created_ms,
            modified_ms: info.modified_ms,
            content_type: content_type(&self.file.object),
        }));
    }

    /// Delete what was written of the object, unless another is at its path by now, or say why that could not be done
    ///
    /// # Arguments
    ///
    /// * `object` - The id of the object that was put
    async fn clean_up(&self, object: u128) -> Result<(), String> {
        let path = &self.file.object;
        let there = match self.objects.stat(path).await {
            Ok(info) => Some(info.object),
            Err(Errors::Object { outcome: ObjectOutcome::NotFound, .. }) => None,
            Err(error) => return Err(refusal(&error)),
        };
        if there == Some(object) {
            self.objects.delete(path).await.map_err(|error| refusal(&error))?;
        }
        self.progress.in_part(path, false);
        // another writer's object is there still, and the tree says what it said of it
        if there.is_none_or(|there| there == object) {
            self.progress.changed(Change::Gone(path.clone()));
        }
        Ok(())
    }

    /// Append what is left of the file to its first chunk, and hold the whole object to what was sent
    ///
    /// # Arguments
    ///
    /// * `file` - The file, read as far as its first chunk
    /// * `buf` - The first chunk, whose room each chunk after it is read into
    /// * `object` - The id of the object that was put
    /// * `moving` - What to count the bytes in
    async fn append_rest(
        &self,
        file: &mut File,
        buf: &mut [u8],
        object: u128,
        moving: &mut Moving<'_>,
    ) -> Result<ObjectInfo, Refused> {
        let path = &self.file.object;
        let mut crc = Crc64::new();
        crc.update(buf);
        loop {
            self.go_on()?;
            let read = fill(file, buf).await.map_err(|error| self.unread(&error))?;
            if read == 0 {
                break;
            }
            let at = crc.len();
            let info = self.objects.append(path, &buf[..read]).await.map_err(|error| failed(&error))?;
            // the append went to whatever is at the path, wherever that ends
            if info.object != object {
                return Err(Refused::File(format!(
                    "another object was put at its path while it was sent, and {read} bytes of this file were appended to that"
                )));
            }
            if info.offset != at {
                return Err(Refused::File("another writer changed it while it was sent".to_owned()));
            }
            crc.update(&buf[..read]);
            moving.add(read as u64);
        }
        self.unchanged(file).await?;
        let info = self.objects.stat(path).await.map_err(|error| failed(&error))?;
        // each chunk was held to its checksum by its node as it came, and all of them are to the object's where it knows that
        let whole = (info.object, info.size) == (object, crc.len())
            && known_checksum(&info).is_none_or(|checksum| checksum == crc.finish());
        match whole {
            true => Ok(info),
            false => Err(Refused::File("what its node holds is not what was sent".to_owned())),
        }
    }

    /// Whether the object that is there has the file's bytes
    ///
    /// # Arguments
    ///
    /// * `there` - What the object is
    async fn is_the_same(&self, there: &ObjectInfo) -> Result<bool, Refused> {
        let mut asked = self.asked.clone();
        // the object may be read whole to tell, and a read, unlike a write, can be dropped where it waits
        let told = tokio::select! {
            _ = asked.wait_for(|asked| *asked) => return Err(Refused::Stopped),
            told = holds_the_same(self.objects, &self.file.object, there, &self.file.path) => told,
        };
        match told {
            Ok((same, _)) => Ok(same),
            Err(Untold::File(error)) => Err(self.unread(&error)),
            Err(Untold::Object(error)) => Err(failed(&error)),
        }
    }

    /// Send the file, unless its object is there already
    ///
    /// # Arguments
    ///
    /// * `replace` - Whether an object that is there and differs is replaced
    async fn send(&self, replace: bool) -> Result<Sent, Refused> {
        self.go_on()?;
        let path = &self.file.object;
        let mut file = File::open(&self.file.path).await.map_err(|error| self.unread(&error))?;
        self.unchanged(&file).await?;
        // there is no put that is refused where an object is, so whether one is there is asked just before
        match self.objects.stat(path).await {
            Ok(there) => {
                // a length that differs saves reading the file
                if there.size == self.file.size && self.is_the_same(&there).await? {
                    return Ok(Sent::Same);
                }
                if !replace {
                    return Err(Refused::File("an object is there and differs".to_owned()));
                }
            }
            Err(Errors::Object { outcome: ObjectOutcome::NotFound, .. }) => {}
            Err(error) => return Err(failed(&error)),
        }
        self.go_on()?;
        // no larger than the file, as most of them are small
        let mut buf = vec![0; usize::try_from(self.file.size).unwrap_or(CHUNK).min(CHUNK)];
        let read = fill(&mut file, &mut buf).await.map_err(|error| self.unread(&error))?;
        self.unchanged(&file).await?;
        if read < buf.len() {
            return Err(Refused::File(format!("{} is shorter than it was", self.file.path.display())));
        }
        let mut moving = Moving::new(self.progress);
        if self.file.size <= CHUNK as u64 {
            // it is an object whole or not at all, so there is nothing to clean up
            let info = self.put(&buf).await.1.map_err(|error| failed(&error))?;
            moving.add(read as u64);
            moving.keep();
            self.landed(&info);
            return Ok(Sent::Landed);
        }
        // from here a part of the file may be an object, whatever is answered
        self.progress.in_part(path, true);
        let (object, put) = self.put(&buf).await;
        let sent = match put {
            Ok(_) => {
                moving.add(read as u64);
                self.append_rest(&mut file, &mut buf, object, &mut moving).await
            }
            Err(error) => Err(failed(&error)),
        };
        let refused = match sent {
            Ok(info) => {
                self.progress.in_part(path, false);
                moving.keep();
                self.landed(&info);
                return Ok(Sent::Landed);
            }
            Err(refused) => refused,
        };
        // the chunk is let go before what may be a long wait for a node that does not answer
        drop(buf);
        match self.clean_up(object).await {
            Ok(()) => Err(refused),
            Err(why) => {
                let left = format!("it is left half written, since it could not be deleted: {why}");
                Err(match refused {
                    Refused::File(first) => Refused::File(format!("{first}; {left}")),
                    Refused::Upload(first) => {
                        self.progress.refuse(path, left);
                        Refused::Upload(first)
                    }
                    Refused::Stopped => {
                        self.progress.refuse(path, left);
                        Refused::Stopped
                    }
                })
            }
        }
    }
}

/// Upload each file, several at once, counting what came of each
///
/// This returns only once every file it began is done with, its object whole or cleaned up after.
///
/// # Arguments
///
/// * `shoal` - The client to write through
/// * `upload` - What to upload
/// * `progress` - Where what came of each is counted
/// * `turns` - A turn for each file that may be sent at once
/// * `ask` - Says that it is to stop, which this does itself once nothing more can be sent
async fn run<S>(
    shoal: Arc<Shoal<S>>,
    upload: Upload,
    progress: Arc<Progress>,
    turns: Arc<Semaphore>,
    ask: Arc<watch::Sender<bool>>,
) -> Result<(), String>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    let objects = shoal.objects(upload.bucket);
    let one = async |file: &LocalFile| {
        let mut asked = ask.subscribe();
        // a turn may be another upload's for a long time, and a cancel is not kept waiting for it
        let _turn = tokio::select! {
            _ = asked.wait_for(|asked| *asked) => return Err(Refused::Stopped),
            turn = turns.acquire() => turn.map_err(|_| Refused::Stopped)?,
        };
        Sending { objects, file, progress: &progress, asked: ask.subscribe() }.send(upload.replace).await
    };
    let mut left = upload.files.iter();
    let mut running = FuturesUnordered::new();
    let mut ended = Ok(());
    loop {
        // no more are begun than could all have a turn, and none once it is to stop
        while running.len() < AT_ONCE
            && !*ask.borrow()
            && let Some(file) = left.next()
        {
            let sending = one(file);
            running.push(async move { (file, sending.await) });
        }
        let Some((file, sent)) = running.next().await else {
            return ended;
        };
        match sent {
            Ok(Sent::Landed) => {
                progress.landed.fetch_add(1, Ordering::Relaxed);
            }
            Ok(Sent::Same) => {
                progress.same.fetch_add(1, Ordering::Relaxed);
                progress.settled.fetch_add(file.size, Ordering::Relaxed);
            }
            Err(Refused::File(why)) => {
                progress.refuse(&file.object, why);
                progress.settled.fetch_add(file.size, Ordering::Relaxed);
            }
            Err(Refused::Stopped) => {}
            // what is still running stops and cleans up before this says so
            Err(Refused::Upload(why)) => {
                ask.send_replace(true);
                if ended.is_ok() {
                    ended = Err(why);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A line is split as a shell splits it, and one with an open quote not at all
    #[test]
    fn a_line_is_split_into_words() {
        let split = |line: &str| words(line).expect("every quote is closed");
        assert_eq!(split("/a /b\n/c"), ["/a", "/b", "/c"]);
        assert_eq!(split(r"/a\ b '/c d' "), ["/a b", "/c d"]);
        // kitty and GNOME's terminal write a quote in a name so
        assert_eq!(split(r"'/it'\''s' '\n'"), ["/it's", r"\n"]);
        assert_eq!(split(r#""/a \"b\"" ''"#), [r#"/a "b""#, ""]);
        assert_eq!(words("'/a"), None);
        assert_eq!(words(r"/a\"), None);
    }

    /// A URL's path is its bytes, and a `%` with no digits after it is itself
    #[test]
    fn a_url_is_the_path_it_names() {
        let path = |word: &str| path_of(word).expect("a path");
        assert_eq!(path("file:///a%20b/%C3%A9"), Path::new("/a b/é"));
        assert_eq!(path("file://host/a%2"), Path::new("/a%2"));
        assert_eq!(path("/a%20b"), Path::new("/a%20b"));
        assert!(path_of("file:///%ff").is_err(), "a path that is not text");
    }

    /// A media type is guessed by a name's ending, and is bytes where that says nothing
    #[test]
    fn a_content_type_is_guessed_from_the_name() {
        assert_eq!(content_type("genre/still.PNG"), "image/png");
        assert_eq!(content_type("film.json"), "application/json");
        assert_eq!(content_type("reel.unheard-of"), "application/octet-stream");
        assert_eq!(content_type("README"), "application/octet-stream");
    }
}
