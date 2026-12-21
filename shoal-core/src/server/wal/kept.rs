//! A sealed segment's hand-off's frame lists, in room the shard's thread keeps between hand-offs
//! ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond))
//!
//! A hand-off sizes each table's list of frames as that table's walk begins, about 1 MiB for a
//! 40 MiB segment's 33,500 frames, and hands the list to the table's compactor, which lets it go
//! once the segment is merged, seconds later. mimalloc purges freed memory after 100 ms, so every
//! hand-off's list was fresh memory. On an arena madvised for huge pages, the first push into each
//! 2 MiB region of it faulted in the whole region inside one step of the shard's loop: 190 to
//! 500 µs on a Zen1 host, most of it the page's zeroing. A list its thread keeps is never given
//! back to the allocator, so its memory stays mapped, and the next hand-off's pushes write memory
//! already faulted in.
//!
//! # Invariants
//!
//! **A list is kept only by the thread it was taken on.** A compactor runs on its shard's
//! executor, so a list comes back to the thread that sized it. One let go on another thread is
//! freed as any list is.
//!
//! **A kept list is empty.** It keeps the room a hand-off used, never a frame of it.
//!
//! **The room is bounded twice**, by [`FRAME_LISTS_KEPT`] lists and [`FRAME_ROOM_KEPT`] bytes a
//! thread, so a shard holds at most 4 MiB for it while no hand-off runs, and a list larger than
//! that whole room is never kept.
//!
//! **A job shares its list, never copies it.** A compactor runs each job on a clone and keeps the
//! original for a retry, so a segment's job holds its frames as a [`HandedFrames`], whose clone
//! is a count. A copy would be another fresh megabyte faulted in, in the compactor's poll on the
//! same thread.

use std::cell::RefCell;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use super::FrameRef;

/// How many emptied lists a thread keeps
pub const FRAME_LISTS_KEPT: usize = 4;

/// How much room a thread keeps across its lists, in bytes: four lists of a cell's segment of
/// 33,500 frames, each about 1 MiB
pub const FRAME_ROOM_KEPT: usize = 4 << 20;

/// The share of a fresh list's room past the frames it was made for, so the next hand-off of a
/// segment the same size, whose bound is a little larger, still fits it: an eighth
const FRAME_SLACK: usize = 8;

/// A table's frames as its compactor's job holds them: shared by the job and its clones, and given
/// back to its thread's room once the last of them lets go
pub type HandedFrames = Arc<FrameList>;

/// The room of a list, in bytes
///
/// # Arguments
///
/// * `frames` - The list
fn room_of(frames: &Vec<FrameRef>) -> usize {
    // its capacity, not its length: a kept list is empty
    frames.capacity().saturating_mul(std::mem::size_of::<FrameRef>())
}

/// The emptied lists a thread keeps, and their room together
struct KeptLists {
    /// The lists, each empty
    lists: Vec<Vec<FrameRef>>,
    /// Their room together, in bytes
    bytes: usize,
}

impl KeptLists {
    /// No list kept
    const fn new() -> Self {
        KeptLists {
            lists: Vec::new(),
            bytes: 0,
        }
    }

    /// Take the kept list with the least room that holds a number of frames, else the roomiest,
    /// which its taker grows
    ///
    /// # Arguments
    ///
    /// * `most` - The frames the list is to hold
    fn take(&mut self, most: usize) -> Option<Vec<FrameRef>> {
        // the least that holds them, else the roomiest
        let fits = self
            .lists
            .iter()
            .enumerate()
            .filter(|(_, list)| list.capacity() >= most)
            .min_by_key(|(_, list)| list.capacity())
            .map(|(index, _)| index);
        let index = fits.or_else(|| {
            self.lists
                .iter()
                .enumerate()
                .max_by_key(|(_, list)| list.capacity())
                .map(|(index, _)| index)
        })?;
        // out of the room, which no longer counts it
        let list = self.lists.swap_remove(index);
        self.bytes = self.bytes.saturating_sub(room_of(&list));
        Some(list)
    }

    /// Keep an emptied list within the bounds, or hand it back to be freed
    ///
    /// # Arguments
    ///
    /// * `list` - The list, emptied
    fn keep(&mut self, list: Vec<FrameRef>) -> Option<Vec<FrameRef>> {
        // a list with no room keeps nothing, and one past either bound is freed
        let room = room_of(&list);
        if room == 0 || self.lists.len() >= FRAME_LISTS_KEPT || self.bytes.saturating_add(room) > FRAME_ROOM_KEPT {
            return Some(list);
        }
        self.bytes += room;
        self.lists.push(list);
        None
    }
}

std::thread_local! {
    /// The room this thread keeps for its hand-offs' frame lists (O222)
    static FRAME_LISTS: RefCell<KeptLists> = const { RefCell::new(KeptLists::new()) };
}

/// The address of a thread's room, which names the thread a list was taken on
///
/// # Arguments
///
/// * `lists` - The thread's room
fn home_of(lists: &RefCell<KeptLists>) -> usize {
    // an address is never zero, which names a list no thread keeps
    std::ptr::from_ref(lists).addr()
}

/// How many emptied lists this thread keeps, and their room together in bytes, for a test (O222)
#[cfg(test)]
pub(crate) fn kept_room() -> (usize, usize) {
    // every list, and the running count of their room
    FRAME_LISTS.with(|lists| {
        let lists = lists.borrow();
        (lists.lists.len(), lists.bytes)
    })
}

/// A table's frames of a hand-off, in room its thread keeps, given back to that room emptied when
/// let go on that thread
/// ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond))
///
/// It reads and grows as the list it holds. A list let go on another thread, past the room a
/// thread keeps, or made some other way ([`From<Vec<FrameRef>>`], [`Default`]) is freed as any
/// list is.
#[derive(Debug, Default)]
pub struct FrameList {
    /// The frames
    frames: Vec<FrameRef>,
    /// The room it goes back to, its thread's by [`home_of`], or zero for one no thread keeps
    home: usize,
}

impl FrameList {
    /// Room for a number of frames: an emptied list its thread kept, grown if it is short, else one
    /// made for the thread to keep after
    ///
    /// # Arguments
    ///
    /// * `most` - The frames it is to hold
    #[must_use]
    pub fn with_room(most: usize) -> Self {
        // the thread's kept list, or none, and the thread's room it goes back to
        let taken = FRAME_LISTS.try_with(|lists| {
            let kept = lists.try_borrow_mut().ok().and_then(|mut lists| lists.take(most));
            (home_of(lists), kept)
        });
        match taken {
            // a kept list grown to hold them, which grows nothing when its room does
            Ok((home, Some(mut frames))) => {
                frames.reserve(most);
                FrameList { frames, home }
            }
            // a fresh list, with room to spare for the next hand-off's bound
            Ok((home, None)) => FrameList {
                frames: Vec::with_capacity(most.saturating_add(most / FRAME_SLACK)),
                home,
            },
            // a thread being torn down keeps nothing
            Err(_) => FrameList::from(Vec::with_capacity(most)),
        }
    }
}

impl From<Vec<FrameRef>> for FrameList {
    /// A list no thread keeps, freed as any list is
    ///
    /// # Arguments
    ///
    /// * `frames` - The frames
    fn from(frames: Vec<FrameRef>) -> Self {
        FrameList { frames, home: 0 }
    }
}

impl Deref for FrameList {
    type Target = Vec<FrameRef>;

    /// The frames
    fn deref(&self) -> &Vec<FrameRef> {
        &self.frames
    }
}

impl DerefMut for FrameList {
    /// The frames, to push to
    fn deref_mut(&mut self) -> &mut Vec<FrameRef> {
        &mut self.frames
    }
}

impl Drop for FrameList {
    /// Give the list's room back to the thread it was taken on, emptied, if this is that thread and
    /// it keeps less than its bounds; free it otherwise
    fn drop(&mut self) {
        // a list no thread keeps is freed as any list is
        if self.home == 0 {
            return;
        }
        let home = self.home;
        let mut frames = std::mem::take(&mut self.frames);
        frames.clear();
        // kept only by the thread it came from, past a borrow of its room never; a thread being torn
        // down keeps nothing, and what is not kept is freed after its room is let go
        let _ = FRAME_LISTS.try_with(|lists| {
            if home_of(lists) != home {
                return Some(frames);
            }
            match lists.try_borrow_mut() {
                Ok(mut lists) => lists.keep(frames),
                Err(_) => Some(frames),
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{kept_room, FrameList, HandedFrames, FRAME_LISTS_KEPT, FRAME_ROOM_KEPT};
    use crate::server::wal::FrameRef;
    use crate::shared::identity::GroupId;

    /// A frame of a group at an index
    ///
    /// # Arguments
    ///
    /// * `index` - Its index
    fn frame(index: u64) -> FrameRef {
        FrameRef {
            group: GroupId(1),
            index,
            offset: index * 64,
            len: 64,
        }
    }

    /// Run a test's body on a thread of its own, whose room begins empty
    ///
    /// # Arguments
    ///
    /// * `body` - The test's body
    fn on_a_fresh_thread(body: impl FnOnce() + Send + 'static) {
        // the harness may run tests one after another on one thread, whose room an earlier one filled
        std::thread::spawn(body).join().expect("the test's thread failed");
    }

    /// A list let go on its thread is kept emptied and taken again whole, within the thread's bounds
    ///
    /// A list taken, filled and let go is kept with its room and no frame; the next list asked of the
    /// thread is that one, at the same address. One let go on another thread and one made from a
    /// list are freed, as are those past four lists or 4 MiB (O222).
    #[test]
    fn a_frame_list_is_kept_by_its_thread_within_its_bounds() {
        on_a_fresh_thread(|| {
            let size = std::mem::size_of::<FrameRef>();
            // a list taken, filled and let go is kept emptied with its room
            let mut list = FrameList::with_room(1_000);
            list.extend((0..1_000).map(frame));
            let address = list.as_ptr().addr();
            let room = list.capacity() * size;
            assert!(list.capacity() > 1_000, "a fresh list has no room to spare");
            drop(list);
            assert_eq!(kept_room(), (1, room));
            // the next list is that one, empty, at the same address; the room no longer counts it
            let again = FrameList::with_room(1_050);
            assert_eq!(again.as_ptr().addr(), address);
            assert!(again.is_empty());
            assert_eq!(kept_room(), (0, 0));
            // one let go on another thread is freed there, never kept by either
            std::thread::spawn(move || {
                drop(again);
                assert_eq!(kept_room(), (0, 0), "another thread kept a list it did not take");
            })
            .join()
            .expect("the other thread failed");
            assert_eq!(kept_room(), (0, 0));
            // one made from a list belongs to no thread
            drop(FrameList::from(Vec::with_capacity(100)));
            assert_eq!(kept_room(), (0, 0));
            // at most four lists are kept
            let lists: Vec<FrameList> = (0..=FRAME_LISTS_KEPT).map(|_| FrameList::with_room(100)).collect();
            let each = lists[0].capacity() * size;
            drop(lists);
            assert_eq!(kept_room(), (FRAME_LISTS_KEPT, FRAME_LISTS_KEPT * each));
            // a list past the whole room grows the roomiest kept one, which is then freed
            drop(FrameList::with_room(FRAME_ROOM_KEPT / size + 1));
            assert_eq!(kept_room(), (FRAME_LISTS_KEPT - 1, (FRAME_LISTS_KEPT - 1) * each));
            // a list the kept ones hold is taken from them
            let taken = FrameList::with_room(50);
            assert_eq!(taken.capacity() * size, each);
            assert_eq!(kept_room(), (FRAME_LISTS_KEPT - 2, (FRAME_LISTS_KEPT - 2) * each));
        });
    }

    /// A job's clone shares its list, and the list goes back once the last holder lets go
    ///
    /// A compactor runs each job on a clone and keeps the original for a retry, so a clone must
    /// not copy the frames, and the list must not go back while the original holds it (O222).
    #[test]
    fn a_handed_list_goes_back_once_every_holder_let_go() {
        on_a_fresh_thread(|| {
            // a list handed to a job, the job cloned for its run as a compactor clones it
            let mut list = FrameList::with_room(64);
            list.extend((0..64).map(frame));
            let address = list.as_ptr().addr();
            let handed: HandedFrames = std::sync::Arc::new(list);
            let run = handed.clone();
            assert_eq!(run.as_ptr().addr(), address, "a clone copied the frames");
            // the run let go first: nothing kept while the original waits for a retry
            drop(run);
            assert_eq!(kept_room().0, 0);
            // then the original: kept, and the next list is it
            drop(handed);
            assert_eq!(kept_room().0, 1);
            assert_eq!(FrameList::with_room(64).as_ptr().addr(), address);
        });
    }
}
