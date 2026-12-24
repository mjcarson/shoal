//! The files several sessions share, each opened under its lock and replaced whole
//!
//! A file that is replaced is another file under the same name, so whoever waited for the lock of the one before holds nobody's.
//! [`locked`] looks for that, and is the only way such a file is opened to be written. [`try_locked`] is for a lock that is held for as
//! long as a session is open, which nobody waits for.

use std::fs::{File, Permissions, TryLockError};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::Path;

/// Open a file to be read and appended to, and lock it, making it and its directory if they are not there
///
/// It is locked until it is closed. A directory made for it is the operator's alone.
///
/// # Arguments
///
/// * `path` - Where the file is
/// * `mode` - Who may read and write it, if it is made
pub(crate) fn locked(path: &Path, mode: u32) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(parent)?;
    }
    loop {
        let file = File::options().read(true).append(true).create(true).mode(mode).open(path)?;
        file.lock()?;
        // a session that replaced it while this waited has put another file here, and this one is then nobody's
        let ours = file.metadata()?;
        if std::fs::metadata(path).is_ok_and(|named| (named.dev(), named.ino()) == (ours.dev(), ours.ino())) {
            return Ok(file);
        }
    }
}

/// Open a file and lock it, making it and its directory if they are not there, unless somebody holds its lock
///
/// It is locked until it is closed, and its holder may remove it before that.
///
/// # Arguments
///
/// * `path` - Where the file is
/// * `mode` - Who may read and write it, if it is made
pub(crate) fn try_locked(path: &Path, mode: u32) -> io::Result<Option<File>> {
    if let Some(parent) = path.parent() {
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(parent)?;
    }
    loop {
        let file = File::options().read(true).append(true).create(true).mode(mode).open(path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(error)) => return Err(error),
        }
        // the one who held it removed it as this was opened, so the lock is of a file nobody else will find
        let ours = file.metadata()?;
        if std::fs::metadata(path).is_ok_and(|named| (named.dev(), named.ino()) == (ours.dev(), ours.ino())) {
            return Ok(Some(file));
        }
    }
}

/// Put a file of these bytes in the place of one that whoever calls this has locked
///
/// It is written beside it and renamed over it, so it is never seen in part.
///
/// # Arguments
///
/// * `path` - Where the file is
/// * `bytes` - What it is to hold
/// * `permissions` - Who may read and write it
pub(crate) fn replace(path: &Path, bytes: &[u8], permissions: Permissions) -> io::Result<()> {
    let mut whole = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
    whole.write_all(bytes)?;
    whole.as_file().set_permissions(permissions)?;
    whole.as_file().sync_all()?;
    whole.persist(path).map_err(|error| error.error)?;
    Ok(())
}
