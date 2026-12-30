//! Objects downloaded to files
//!
//! A download is one task that reads its objects a range at a time, several objects at once, each into a temporary file beside
//! where it goes.
//!
//! # Invariants
//!
//! **A file is at its own path only once it is whole and is its object's bytes.** Each range read matched its CRC-64/NVME and
//! was of one version of the object ([`crate::same`]). Until then it is a temporary file, which is removed when what holds it is dropped: by a failure, or by the task's end wherever it waits.
//!
//! **Nothing is written outside the target.** A part of an object's path that is not one plain name is refused, and so is a
//! directory under the target that is a link, since either could lead out of it.
//!
//! **An object is held a range at a time.** Of the objects of every download, [`AT_ONCE`] are read at once.

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use kanal::AsyncSender;
use shoal::client::{ObjectInfo, Objects, Shoal};
use shoal::shared::checksum::Crc64;
use shoal::shared::identity::BucketId;
use shoal::traits::QuerySupport;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::AppEvent;
use crate::components::{Picked, PickedObject, refusal};
use crate::same::{Untold, holds_the_same, known_checksum, range_of};
use crate::source::{Wanted, source};
use crate::tasks;
use crate::transfers::{Moving, Origin, Progress, Started, Stop, Transfers, Way};

/// How many objects are read at once, of every download together, as decided with the user (2026-12-23)
pub const AT_ONCE: usize = 8;

/// The most bytes of an object asked for at a time, which is the most a node answers a read with
pub const RANGE: usize = 4 << 20;

/// How often an object that changes while it is read is read again
const TRIES: usize = 3;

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

impl Transfers {
    /// Start a download, those that have ended cleared away
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to read through
    /// * `app_tx` - Where its end goes
    /// * `from` - The tab it is started from
    /// * `picked` - What to download
    /// * `target` - Where to
    /// * `replace` - Whether a file that is there already and differs is replaced
    pub fn download<S>(
        &mut self,
        shoal: &Arc<Shoal<S>>,
        app_tx: &AsyncSender<AppEvent<S>>,
        from: Origin,
        picked: Picked,
        target: PathBuf,
        replace: bool,
    ) where
        S: QuerySupport + Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        let (id, bucket) = (Uuid::new_v4(), picked.bucket);
        let (one, base) = (picked.one, picked.base);
        let wanted = picked.wanted();
        let progress = Arc::new(Progress::new(Way::Download, &wanted.objects, wanted.directories.is_empty()));
        let shown = target.display().to_string();
        let app_tx = app_tx.clone();
        let post = move |outcome| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::Transferred { id, outcome }).await;
        };
        let to = To { target, one, base, replace };
        let running = run(shoal.clone(), bucket, wanted, to, progress.clone(), self.reads.clone());
        let answered = post.clone();
        let task = tasks::spawn(async move { answered(running.await).await }, move |said| post(Err(said)));
        self.begin(Started { id, from, bucket: Some(bucket), target: shown, progress, stop: Stop::Drop(task) });
    }
}

/// Where a download goes, as it was asked for
#[derive(Debug)]
struct To {
    /// The path the user typed
    target: PathBuf,
    /// Whether it is one object by itself, which the path may name the file of
    one: bool,
    /// How much of each object's path, in bytes, is left out of where it goes under the path
    base: usize,
    /// Whether a file that is there already and differs is replaced
    replace: bool,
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
/// * `one` - Whether it is of one object by itself
/// * `target` - The path the user typed
async fn place(one: bool, target: PathBuf) -> Result<Place, String> {
    let said = |path: &Path, error: std::io::Error| format!("{}: {error}", path.display());
    let there = match tokio::fs::metadata(&target).await {
        Ok(there) => Some(there),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => return Err(said(&target, error)),
    };
    let is_directory = there.as_ref().is_some_and(std::fs::Metadata::is_dir);
    // a path that ends in a separator names a directory, whether or not it is there
    let named_so = target.as_os_str().to_string_lossy().ends_with(std::path::is_separator);
    if one && !is_directory && !named_so {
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

/// Whether an object's file is there already, refusing one that is there and is not to be replaced
///
/// # Arguments
///
/// * `objects` - The bucket the object is in
/// * `object` - The object's path
/// * `path` - Where the object goes
/// * `info` - What the object is
/// * `replace` - Whether a file that differs is replaced
/// * `progress` - What to count the bytes in that are read to tell
async fn already_there<S>(
    objects: Objects<'_, S>,
    object: &str,
    path: &Path,
    info: &ObjectInfo,
    replace: bool,
    progress: &Progress,
) -> Result<bool, Refused>
where
    S: QuerySupport + Send + Sync,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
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
        let (same, read) = holds_the_same(objects, object, info, path).await.map_err(|untold| match untold {
            Untold::File(error) => unwritten(path, &error),
            Untold::Object(error) => Refused::Object(refusal(&error)),
        })?;
        progress.read_to_tell(read);
        if same {
            return Ok(true);
        }
    }
    match replace {
        true => Ok(false),
        false => Err(Refused::Object(format!("{} is there and differs", path.display()))),
    }
}

/// Start a temporary file in a directory, which is removed once what this returns is dropped
///
/// # Arguments
///
/// * `directory` - The directory
pub(crate) fn temporary(directory: &Path) -> std::io::Result<tempfile::NamedTempFile> {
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
        let info = objects.stat(&object.path).await.map_err(refuse)?;
        if already_there(objects, &object.path, path, &info, replace, progress).await? {
            return Ok(Fetched::Same);
        }
        let (written, temporary) = temporary(directory).map_err(|error| unwritten(directory, &error))?.into_parts();
        let mut written = tokio::fs::File::from_std(written);
        let mut crc = Crc64::new();
        let mut reading = Moving::new(progress);
        while crc.len() < info.size {
            // it is read again from its start if it is another object or another version by now
            let Some(bytes) = range_of(objects, &object.path, &info, crc.len()).await.map_err(refuse)? else {
                break;
            };
            crc.update(&bytes);
            written.write_all(&bytes).await.map_err(|error| unwritten(path, &error))?;
            reading.add(bytes.len() as u64);
        }
        if crc.len() != info.size {
            continue;
        }
        // a write that failed after it was taken is only told of here
        written.flush().await.map_err(|error| unwritten(path, &error))?;
        drop(written);
        // each range matched its own checksum, and all of them together are held to the object's where its node knows that
        if known_checksum(&info).is_some_and(|checksum| checksum != crc.finish()) {
            return Err(Refused::Object("the bytes read do not match its checksum".to_owned()));
        }
        // nothing is waited for from here, so a cancel comes before the file is in its place or after
        let kept = match replace {
            true => temporary.persist(path),
            false => temporary.persist_noclobber(path),
        };
        kept.map_err(|error| unwritten(path, &error.error))?;
        reading.keep();
        return Ok(Fetched::Landed);
    }
    Err(Refused::Object(format!("it changed under each of {TRIES} reads of it")))
}

/// Download each object to its file, several at once, counting what came of each
///
/// # Arguments
///
/// * `shoal` - The client to read through
/// * `bucket` - The bucket they are in
/// * `wanted` - What to download
/// * `to` - Where to
/// * `progress` - Where what came of each is counted
/// * `turns` - A turn for each object that may be read at once
async fn run<S>(
    shoal: Arc<Shoal<S>>,
    bucket: BucketId,
    wanted: Wanted,
    to: To,
    progress: Arc<Progress>,
    turns: Arc<Semaphore>,
) -> Result<(), String>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    let To { target, one, base, replace } = to;
    let place = place(one, target).await?;
    let objects = shoal.objects(bucket);
    let fetched = async |object: &PickedObject| {
        // the turn is another download's to take as well, and is given back however this ends
        let _turn = turns.acquire().await.map_err(|_| Refused::Download("the UI is gone".to_owned()))?;
        let path = match &place {
            Place::File(path) => path.clone(),
            Place::Under(root) => file_under(root, &object.path[base..]).await?,
        };
        fetch(objects, object, &path, replace, &progress).await
    };
    // one downloaded, and handed back with what came of it
    let fetched = &fetched;
    let one = |object: PickedObject| async move {
        let came = fetched(&object).await;
        (object, came)
    };
    let mut found = std::pin::pin!(source(objects, wanted, &progress));
    let mut running = FuturesUnordered::new();
    let (mut found_all, mut ended) = (false, Ok(()));
    loop {
        let (object, fetched) = tokio::select! {
            biased;
            Some(done) = running.next(), if !running.is_empty() => done,
            // no more are begun than could all have a turn
            next = found.next(), if !found_all && running.len() < AT_ONCE => {
                match next {
                    Some(Ok(object)) => running.push(one(object)),
                    // what was found is downloaded before this says so
                    Some(Err(why)) => {
                        found_all = true;
                        ended = Err(why);
                    }
                    None => found_all = true,
                }
                continue;
            }
            else => return ended,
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
