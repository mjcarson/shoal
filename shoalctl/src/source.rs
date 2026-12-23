//! The objects a download or a delete is of, handed out one at a time
//!
//! What was picked in a tree that was read whole is known. A directory of one that was not has objects the tree has yet to hear
//! of, so the bucket is listed for them, by a listing of this transfer's own: the tab's may be paused, stopped or closed.
//!
//! # Invariants
//!
//! **A page of the listing is held at a time.** The next is asked for once every object of the last was handed out, so a bucket
//! of any size takes no more memory than a small one.
//!
//! **What is handed out was picked**: an object by its whole path, or any under a directory by the directory's, its `/` among it.

use futures::stream::{self, Stream};
use shoal::client::scans::Scan;
use shoal::client::{ListedObject, Objects};
use shoal::traits::QuerySupport;

use crate::components::{PickedObject, refusal};
use crate::transfers::Progress;

/// What a transfer is of
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Wanted {
    /// The objects that are known
    pub objects: Vec<PickedObject>,
    /// The directories to list the bucket for, each ending in its `/`, in the order of their bytes and none in another. None
    /// where every object is known
    pub directories: Vec<String>,
}

/// Whether a path is under one of some directories
///
/// # Arguments
///
/// * `directories` - The directories, in the order of their bytes and none in another
/// * `path` - The path
fn is_under(directories: &[String], path: &str) -> bool {
    // with none in another, only the last that is not after the path can be what it begins with
    let after = directories.partition_point(|directory| directory.as_str() <= path);
    after.checked_sub(1).is_some_and(|at| path.starts_with(&directories[at]))
}

/// The objects being handed out, and where more come from
struct Finding<'a, S: QuerySupport> {
    /// The bucket they are in
    objects: Objects<'a, S>,
    /// Those that are known and were not handed out yet
    known: std::vec::IntoIter<PickedObject>,
    /// The directories more are looked for in
    directories: Vec<String>,
    /// The listing they are looked for by, once it was started
    listing: Option<Scan<'a, S, ListedObject>>,
    /// Whether there are no more to look for
    ended: bool,
    /// Where what is found is counted
    progress: &'a Progress,
}

impl<S: QuerySupport + Send + Sync + 'static> Finding<'_, S> {
    /// Read a page of the listing, starting it if this is the first, and hand back those of its objects that were picked
    ///
    /// This is nothing once the listing has ended.
    async fn page(&mut self) -> Result<Option<Vec<PickedObject>>, String> {
        let listing = match &mut self.listing {
            Some(listing) => listing,
            None => {
                let started = self.objects.list().start().await.map_err(|error| refusal(&error))?;
                self.listing.insert(started)
            }
        };
        let Some(page) = listing.next_page().await else { return Ok(None) };
        let page = page.map_err(|error| refusal(&error))?;
        let picked = page.into_iter().filter(|object| is_under(&self.directories, &object.path));
        Ok(Some(picked.map(|object| PickedObject { path: object.path, size: object.size }).collect()))
    }

    /// The next object, or why there are no more where that is not that all were handed out
    async fn next(&mut self) -> Option<Result<PickedObject, String>> {
        loop {
            if let Some(object) = self.known.next() {
                return Some(Ok(object));
            }
            if self.ended {
                return None;
            }
            // a page may hold nothing that was picked, so they are read until one does
            match self.page().await {
                Ok(Some(found)) => {
                    self.progress.found(&found);
                    self.known = found.into_iter();
                }
                Ok(None) => {
                    self.ended = true;
                    self.progress.found_all();
                }
                Err(why) => {
                    self.ended = true;
                    return Some(Err(format!("the bucket could not be listed for the rest: {why}")));
                }
            }
        }
    }
}

/// Hand out every object that is wanted, listing the bucket for those that are not known
///
/// What is being waited for is kept by the stream, so its next object can be raced against anything and is never lost.
///
/// # Arguments
///
/// * `objects` - The bucket
/// * `wanted` - What is wanted of it
/// * `progress` - Where what is found is counted, those that are known being counted already
pub(crate) fn source<'a, S>(
    objects: Objects<'a, S>,
    wanted: Wanted,
    progress: &'a Progress,
) -> impl Stream<Item = Result<PickedObject, String>> + Send + 'a
where
    S: QuerySupport + Send + Sync + 'static,
{
    let Wanted { objects: known, directories } = wanted;
    let ended = directories.is_empty();
    let finding = Finding { objects, known: known.into_iter(), directories, listing: None, ended, progress };
    stream::unfold(finding, |mut finding| async move {
        let next = finding.next().await?;
        Some((next, finding))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A path is under a directory by its whole name, whatever others are beside it
    #[test]
    fn a_path_is_under_a_directory_by_its_whole_name() {
        let directories: Vec<String> = ["/", "a/", "a/b/", "genre-1/"].map(str::to_owned).into();
        // `a/b/` is in `a/`, so the two are never picked together
        let directories = [&directories[..2], &directories[3..]].concat();
        for path in ["/x", "a/x", "a/b/c", "a/", "genre-1/x"] {
            assert!(is_under(&directories, path), "{path} was picked");
        }
        for path in ["", "a", "a-/x", "ab/x", "genre-10/x", "genre-1", "z"] {
            assert!(!is_under(&directories, path), "{path} was not picked");
        }
        assert!(!is_under(&[], "a/x"));
    }
}
