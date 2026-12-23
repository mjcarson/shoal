//! Whether an object's bytes are a file's
//!
//! A node knows the checksum of an object it keeps in its row, and of no other: one on its devices has a `stat` that says 0.
//! Each range a node answers a read with has a checksum of its own, which the client holds its bytes to. So an object whose
//! `stat` says nothing is told by its bytes, read a range at a time.
//!
//! # Invariants
//!
//! **Every range read of an object is of one object at one content.** A path names whatever is at it, so ranges read of it one
//! after another are only one object's while each answer says so.

use shoal::client::{Errors, ObjectInfo, Objects};
use shoal::shared::checksum::Crc64;
use shoal::traits::QuerySupport;
use std::io::Read;
use std::path::{Path, PathBuf};
use tokio::fs::File;
use tokio::io::AsyncReadExt;

use crate::downloads::RANGE;

/// Why an object could not be told from a file
pub(crate) enum Untold {
    /// The file could not be read
    File(std::io::Error),
    /// The object could not be
    Object(Errors),
}

/// The CRC-64/NVME a `stat` says an object has, if its node knows it
///
/// # Arguments
///
/// * `info` - What the `stat` answered
pub(crate) fn known_checksum(info: &ObjectInfo) -> Option<u64> {
    // 0 is what it says for none, and is right of an object with no bytes. bytes that have it are only read to be told
    (info.size == 0 || info.checksum != 0).then_some(info.checksum)
}

/// The CRC-64/NVME of a file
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

/// Fill a buffer from a file, returning how much there was, which is less than it holds only at the file's end
///
/// # Arguments
///
/// * `file` - The file
/// * `buf` - The buffer
pub(crate) async fn fill(file: &mut File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]).await? {
            0 => break,
            read => filled += read,
        }
    }
    Ok(filled)
}

/// Read a range of an object, or nothing if what is at its path is another object by now or has other content
///
/// # Arguments
///
/// * `objects` - The bucket it is in
/// * `path` - The object's path
/// * `info` - The object, as it was when the first range of it was read
/// * `at` - Where the range starts, which is before the object's end
pub(crate) async fn range_of<S>(
    objects: Objects<'_, S>,
    path: &str,
    info: &ObjectInfo,
    at: u64,
) -> Result<Option<Vec<u8>>, Errors>
where
    S: QuerySupport + Send + Sync,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    let (now, bytes) = objects.read_range(path, at, RANGE as u64, None).await?;
    let same = (now.object, now.content_version, now.size) == (info.object, info.content_version, info.size);
    // a range before the end has bytes, so one with none is no more to be believed than another object's
    Ok((same && !bytes.is_empty()).then_some(bytes))
}

/// Whether a file of an object's length has the object's bytes, returning how many bytes of the object were read to tell too
///
/// # Arguments
///
/// * `objects` - The bucket the object is in
/// * `path` - The object's path
/// * `info` - What its `stat` answered
/// * `local` - The file
pub(crate) async fn holds_the_same<S>(
    objects: Objects<'_, S>,
    path: &str,
    info: &ObjectInfo,
    local: &Path,
) -> Result<(bool, u64), Untold>
where
    S: QuerySupport + Send + Sync,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    // where its node knows the object's checksum none of it is read
    if let Some(checksum) = known_checksum(info) {
        let held = checksum_of(local.to_owned()).await.map_err(Untold::File)?;
        return Ok((held == checksum, 0));
    }
    let mut file = File::open(local).await.map_err(Untold::File)?;
    let (mut read, mut buf) = (0, Vec::new());
    while read < info.size {
        // one that changes under this is not what the file has
        let Some(bytes) = range_of(objects, path, info, read).await.map_err(Untold::Object)? else {
            return Ok((false, read));
        };
        read += bytes.len() as u64;
        buf.resize(bytes.len(), 0);
        let filled = fill(&mut file, &mut buf).await.map_err(Untold::File)?;
        // the first range that differs is the last that is read
        if buf[..filled] != bytes {
            return Ok((false, read));
        }
    }
    Ok((true, read))
}
