//! A page's chunk roots written into room their shard's thread keeps, and given back to that room from whichever
//! thread drops them
//! ([O230](../../../../../docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps))
//!
//! A page in rows serializes each chunk of its rows into a root of about a step's bytes ([`super::rows`]), which its
//! answer carries to its connection's shard. That shard writes it to the link and drops it there, on another thread
//! for four of a node's five shards in five. A scan paced to its link waits between its pages past mimalloc's purge
//! delay, so the pages its roots freed lay empty, were handed back to the kernel (`madvise(MADV_DONTNEED)`) and were
//! faulted back as the next page's roots used them again. O230's attribution on titan found a paced scan's roots'
//! block size the most its shards freed across threads, and the most their pages emptied.
//!
//! A root is taken from room its shard's thread keeps, as an encode step's copy is
//! ([`super::serializer::StepCopy`], O202), but it is given back to that room by any thread that drops it, through a
//! lock its home holds, since most roots are dropped on another shard's thread. Room a thread keeps is never freed,
//! so nothing of it empties for a purge to find.
//!
//! # Invariants
//!
//! **A kept root is emptied before it is written again, and given back only to the room of the thread it was taken
//! on, within its bounds.** A root goes back to its home while the room holds no more than [`KEPT_ROOTS_BYTES`] and
//! its own room is no more than [`KEPT_ROOT_MOST`]; past them it is freed where it is dropped, as every root was
//! before O230.
//!
//! **Only a home's own thread takes from its room.** Another thread only gives back to it, so a root's buffer is used
//! again by the heap that made it, and the lock is held for a push or a pop, never across an `.await`.

use std::sync::{Arc, Mutex};

use rkyv::util::AlignedVec;

use super::serializer::{class_holding, class_room, KeptCopies, STEP_COPY_KEPT_MOST};
use crate::shared::protocol::scan::SCAN_MAX_ANSWER_BYTES;

/// The most room a thread keeps for its pages' chunk roots between pages, together: a page's largest answer (O230).
/// An encode step's copies keep a quarter more since
/// [O232](../../../../../docs/src/appendix/optimizations.md#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows),
/// for the room a page's small copies' classes give them; a page's roots, a few of a step's bytes, were measured at
/// this bound and keep it
pub const KEPT_ROOTS_BYTES: usize = SCAN_MAX_ANSWER_BYTES as usize;

/// The largest root whose room a thread keeps: a step's bytes, which a chunk ends at. A root reserved past it is
/// made as it asks and freed where it is dropped, as every root was before O230
pub const KEPT_ROOT_MOST: usize = STEP_COPY_KEPT_MOST;

/// The room a thread keeps for its pages' chunk roots, which any thread gives a root back to (O230)
struct RootHome {
    /// Its emptied buffers by the size class each holds, no buffer past the most an encode step's copies keep and no
    /// more than [`KEPT_ROOTS_BYTES`] together (O232)
    kept: Mutex<KeptCopies>,
}

std::thread_local! {
    /// The room this thread keeps for its pages' chunk roots (O230)
    static ROOT_HOME: Arc<RootHome> = Arc::new(RootHome {
        kept: Mutex::new(KeptCopies::new(KEPT_ROOTS_BYTES)),
    });
}

/// How many emptied buffers this thread keeps for its pages' chunk roots, and their room together, for a test
/// (O230)
#[cfg(test)]
pub(crate) fn kept_roots() -> (usize, usize) {
    // the home's buffers and their room, read under its lock
    ROOT_HOME.with(|home| home.kept.lock().map(|kept| kept.held()).unwrap_or((0, 0)))
}

/// A page's chunk root in room its thread keeps, given back to that room by whichever thread drops it
/// ([O230](../../../../../docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps))
///
/// It reads as the bytes it holds. A root past the room a thread keeps, made on a thread being torn down, or made some
/// other way ([`From<AlignedVec>`]) is freed as any buffer is.
pub struct KeptRoot {
    /// The root's bytes
    bytes: AlignedVec,
    /// The room it goes back to, its thread's, or none for a root no thread keeps
    home: Option<Arc<RootHome>>,
}

impl KeptRoot {
    /// Room for a root: the smallest emptied buffer its thread kept of the class that holds it or any above it,
    /// else one made at that class's room; a root past the most a thread keeps is made at what it asks, and never
    /// kept
    ///
    /// # Arguments
    ///
    /// * `bytes` - The room the root asks for
    #[must_use]
    pub fn with_room(bytes: usize) -> Self {
        // a root larger than any kept room is made as it asks, and freed as any buffer is
        let Some(class) = class_holding(bytes) else {
            return KeptRoot::from(AlignedVec::with_capacity(bytes));
        };
        // the thread's smallest kept buffer that holds it, or room of its class made for it to keep after
        let taken = ROOT_HOME.try_with(|home| {
            let kept = home
                .kept
                .lock()
                .ok()
                .and_then(|mut kept| kept.take_at_least(class));
            (Arc::clone(home), kept)
        });
        match taken {
            Ok((home, Some(bytes))) => KeptRoot {
                bytes,
                home: Some(home),
            },
            Ok((home, None)) => KeptRoot {
                bytes: AlignedVec::with_capacity(class_room(class)),
                home: Some(home),
            },
            // a thread being torn down keeps nothing
            Err(_) => KeptRoot::from(AlignedVec::with_capacity(bytes)),
        }
    }

    /// Write the root into its room: its emptied buffer handed to a writer, which gives it back written
    ///
    /// # Arguments
    ///
    /// * `write` - What writes the root, `rkyv::api::high::to_bytes_in` into the buffer it is given
    ///
    /// # Errors
    ///
    /// Fails as the writer does; the buffer it took is freed with it.
    pub fn write<E>(
        mut self,
        write: impl FnOnce(AlignedVec) -> Result<AlignedVec, E>,
    ) -> Result<Self, E> {
        // the buffer handed over whole, and the written one kept in its place
        let buffer = std::mem::take(&mut self.bytes);
        self.bytes = write(buffer)?;
        Ok(self)
    }

    /// The root's bytes
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        // its buffer's written bytes, never its room past them
        self.bytes.as_slice()
    }

    /// How many bytes the root holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Whether the root holds no bytes
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// The room its buffer holds, past its bytes included
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.bytes.capacity()
    }
}

impl From<AlignedVec> for KeptRoot {
    /// A root written some other way, which no thread keeps
    ///
    /// # Arguments
    ///
    /// * `bytes` - The root's bytes
    fn from(bytes: AlignedVec) -> Self {
        KeptRoot { bytes, home: None }
    }
}

impl std::ops::Deref for KeptRoot {
    type Target = [u8];

    /// The root's bytes
    fn deref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

impl AsRef<[u8]> for KeptRoot {
    /// The root's bytes, as a range's shared part reads them
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

impl std::fmt::Debug for KeptRoot {
    /// As its bytes print, and whether a thread keeps it
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KeptRoot")
            .field("len", &self.bytes.len())
            .field("kept", &self.home.is_some())
            .finish()
    }
}

impl Drop for KeptRoot {
    /// Give the root's room back to the thread it was taken on, emptied, while that thread keeps less than its bound,
    /// from whichever thread drops it; free it otherwise
    fn drop(&mut self) {
        // a root no thread keeps is freed as any buffer is
        let Some(home) = self.home.take() else {
            return;
        };
        let mut bytes = std::mem::take(&mut self.bytes);
        bytes.clear();
        // kept within the home's bounds, under its lock for the push alone; what it refuses is freed once the lock
        // is let go
        let refused = match home.kept.lock() {
            Ok(mut kept) => kept.keep(bytes),
            Err(_) => Some(bytes),
        };
        drop(refused);
    }
}

#[cfg(test)]
mod tests {
    use super::{kept_roots, KeptRoot, KEPT_ROOTS_BYTES, KEPT_ROOT_MOST};
    use rkyv::util::AlignedVec;

    /// A root dropped on another thread goes back to the room of the thread it was taken on, emptied, and that
    /// thread's next root of its class is written into the same buffer
    #[test]
    fn a_root_dropped_on_another_thread_goes_home() {
        // a root taken here, written, and its buffer's address kept
        let root = KeptRoot::with_room(60_000)
            .write::<std::convert::Infallible>(|mut buffer| {
                buffer.extend_from_slice(&[7u8; 50_000]);
                Ok(buffer)
            })
            .expect("a root is written");
        let address = root.as_slice().as_ptr();
        assert_eq!(
            kept_roots(),
            (0, 0),
            "a thread kept room before any root was given back"
        );
        // dropped on another thread, as a connection's shard drops a page's answer
        std::thread::spawn(move || drop(root))
            .join()
            .expect("the other thread");
        let (count, bytes) = kept_roots();
        assert_eq!(
            count, 1,
            "the root did not go back to the thread it was taken on"
        );
        assert!(bytes >= 60_000, "its room came back as {bytes} bytes");
        // the next root of its class is written into the same buffer, emptied
        let again = KeptRoot::with_room(59_000);
        assert!(
            again.is_empty(),
            "a kept root came back holding {} bytes",
            again.len()
        );
        assert_eq!(
            again.as_slice().as_ptr(),
            address,
            "the next root was not written into the kept buffer"
        );
        assert_eq!(kept_roots(), (0, 0), "the kept buffer was not taken");
    }

    /// A thread keeps no more than its bound of room for its roots, no root past a step's bytes, and none written
    /// some other way
    #[test]
    fn a_home_keeps_roots_within_its_bounds() {
        // more roots of a step's bytes than the bound holds, all given back from another thread
        let many: Vec<KeptRoot> = (0..KEPT_ROOTS_BYTES / KEPT_ROOT_MOST + 4)
            .map(|_| KeptRoot::with_room(KEPT_ROOT_MOST))
            .collect();
        std::thread::spawn(move || drop(many))
            .join()
            .expect("the other thread");
        assert_eq!(
            kept_roots(),
            (KEPT_ROOTS_BYTES / KEPT_ROOT_MOST, KEPT_ROOTS_BYTES),
            "a home kept past its bound"
        );
        // a root past a step's bytes is made as it asks and never kept
        let large = KeptRoot::with_room(KEPT_ROOT_MOST + 1);
        assert_eq!(
            large.capacity(),
            KEPT_ROOT_MOST + 1,
            "a large root was not made at what it asked"
        );
        drop(large);
        // nor is a root written some other way
        drop(KeptRoot::from(AlignedVec::with_capacity(1_000)));
        assert_eq!(
            kept_roots(),
            (KEPT_ROOTS_BYTES / KEPT_ROOT_MOST, KEPT_ROOTS_BYTES),
            "an unkept root was kept"
        );
    }

    /// A root takes the smallest room its thread kept that holds it, of its class or any above it, so room kept in
    /// a class nothing asks for again is still used, and room is made only where none kept holds it
    #[test]
    fn a_root_takes_the_smallest_kept_room_that_holds_it() {
        // rooms of three sizes, given back
        let rooms: Vec<KeptRoot> = [2_000, 20_000, KEPT_ROOT_MOST]
            .into_iter()
            .map(KeptRoot::with_room)
            .collect();
        let capacities: Vec<usize> = rooms.iter().map(KeptRoot::capacity).collect();
        drop(rooms);
        assert_eq!(kept_roots().0, 3, "a room given back was not kept");
        // a root of 10,000 bytes takes the room of 20,000, the smallest that holds it
        let middle = KeptRoot::with_room(10_000);
        assert_eq!(
            middle.capacity(),
            capacities[1],
            "a root did not take the smallest kept room that holds it"
        );
        // one of 30,000 takes the step's room, the only one left that holds it
        let large = KeptRoot::with_room(30_000);
        assert_eq!(
            large.capacity(),
            capacities[2],
            "a root did not take a larger kept room"
        );
        // and one no kept room holds is made at its class's room, the smallest room left as it was
        let made = KeptRoot::with_room(40_000);
        assert!(
            (40_000..=50_000).contains(&made.capacity()),
            "a root of 40,000 bytes was made with {}",
            made.capacity()
        );
        assert_eq!(kept_roots().0, 1, "the smallest kept room was taken");
    }
}
