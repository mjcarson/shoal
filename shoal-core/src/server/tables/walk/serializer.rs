//! An encode step's serializer: every partition it copies off its loop written into a buffer of its
//! own reserved at the partition's counted size, through one arena and one sharing map for the whole
//! step
//! ([O188](../../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
//!
//! `rkyv::to_bytes` grows its buffer from empty, so a kibibyte row was allocated three times and its
//! body copied once more as the buffer doubled past it, and it built a serializer afresh for every
//! row: its thread's arena taken and shrunk and a sharing map made. On europa, side A of O188's
//! profile spent 74% of a kibibyte row's encode step in the system allocator (48% under mimalloc),
//! most of it `realloc`, and 8 to 16% building serializers.
//!
//! Since [O202](../../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps)
//! every copy is written into room its thread keeps ([`StepCopy`]): a buffer an earlier copy was given
//! back with when its page was done with it, emptied, of the copy's size class. A scan paced to its
//! link waits between its pages past mimalloc's purge delay, so the copies its steps freed lay empty,
//! were returned to the kernel inside a later step (`madvise(MADV_DONTNEED)`) and were faulted back as
//! they were used again. Room a thread keeps is never freed, so nothing of it empties for a purge to
//! find.
//!
//! # Invariants
//!
//! **A value is written as `rkyv::to_bytes` writes it.** The serializer is the one `to_bytes` builds:
//! the same writer, an arena handle and a sharing map, the map cleared after each value so no
//! value's shared pointers reach the next. Only the buffer's capacity differs, and whatever a kept
//! buffer held past its length before, which nothing reads.
//!
//! **A step's serializer never outlives its step.** It borrows its thread's arena for the step, and
//! gives it back, shrunk, when the step ends.
//!
//! **A kept copy is emptied before it is written again, and kept only by the thread it came from,
//! within its bounds** (O202). A copy may cross to another thread with its page's answer; dropped
//! there it is freed as any buffer is. A thread keeps no buffer past [`STEP_COPY_KEPT_MOST`] and no
//! more than [`STEP_COPIES_KEPT_BYTES`] of room in all.

use std::cell::RefCell;

use rkyv::api::high::HighSerializer;
use rkyv::rancor::Error;
use rkyv::ser::allocator::{Arena, ArenaHandle};
use rkyv::ser::sharing::Share;
use rkyv::ser::Serializer;
use rkyv::util::AlignedVec;
use rkyv::Serialize;

use crate::shared::protocol::scan::SCAN_MAX_ANSWER_BYTES;

/// The most room a thread keeps for its encode steps' copies between pages, together: a page's largest
/// answer ([O202](../../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps))
/// at the room its copies' size classes give them, a quarter past what each asks at most
/// ([O232](../../../../../docs/src/appendix/optimizations.md#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows)).
///
/// A largest page of kibibyte partitions is about 3,850 copies in the class of 1,280 bytes, 4.9 MB, of
/// which the answer's own 4 MiB kept 3,276; the rest were freed as the page's body laid them and made
/// afresh by the next page's steps. A body lays no root past 2 KiB behind its head of 32 bytes, so no
/// largest page's laid copies want more than this.
pub const STEP_COPIES_KEPT_BYTES: usize =
    SCAN_MAX_ANSWER_BYTES as usize + SCAN_MAX_ANSWER_BYTES as usize / CLASSES_A_DOUBLING;

/// The largest copy whose room a thread keeps: a step's bytes. A copy reserved past it is made as it
/// asks and freed once its page is done with it, as every copy was before O202
pub const STEP_COPY_KEPT_MOST: usize = crate::server::steps::STEP;

/// The least room a kept copy is given, so its class holds every smaller copy
const STEP_COPY_LEAST: usize = 64;

/// How many size classes each doubling of room is cut into, so a copy is given at most a quarter more
/// room than it asks
const CLASSES_A_DOUBLING: usize = 4;

/// How many size classes kept room is filed under: the least room's, and four for each doubling from it
/// to the most a thread keeps
const STEP_COPY_CLASSES: usize =
    1 + CLASSES_A_DOUBLING * (STEP_COPY_KEPT_MOST.trailing_zeros() - STEP_COPY_LEAST.trailing_zeros()) as usize;

/// The room of a size class
///
/// # Arguments
///
/// * `class` - The class, below [`STEP_COPY_CLASSES`]
pub(super) const fn class_room(class: usize) -> usize {
    // the least room is its own class; every other is a quarter step past the doubling below it
    if class == 0 {
        return STEP_COPY_LEAST;
    }
    let below = STEP_COPY_LEAST << ((class - 1) / CLASSES_A_DOUBLING);
    below + ((class - 1) % CLASSES_A_DOUBLING + 1) * (below / CLASSES_A_DOUBLING)
}

/// The least size class whose room holds a copy, none for a copy past the most a thread keeps
///
/// # Arguments
///
/// * `bytes` - The room the copy asks for
pub(super) fn class_holding(bytes: usize) -> Option<usize> {
    // past the most a thread keeps, no class holds it
    if bytes > STEP_COPY_KEPT_MOST {
        return None;
    }
    if bytes <= STEP_COPY_LEAST {
        return Some(0);
    }
    // the doubling below it, and the quarter steps past that it needs
    let below = 1usize << (usize::BITS - 1 - (bytes - 1).leading_zeros());
    let step = below / CLASSES_A_DOUBLING;
    let steps = (bytes - below).div_ceil(step);
    let doublings = (below.trailing_zeros() - STEP_COPY_LEAST.trailing_zeros()) as usize;
    Some(doublings * CLASSES_A_DOUBLING + steps)
}

/// The greatest size class a buffer holds the room of, none for a buffer smaller than the least
///
/// # Arguments
///
/// * `room` - The buffer's capacity
fn class_held(room: usize) -> Option<usize> {
    // a buffer smaller than the least class holds none of them
    if room < STEP_COPY_LEAST {
        return None;
    }
    // past the most a thread keeps it holds the greatest class
    if room >= STEP_COPY_KEPT_MOST {
        return Some(STEP_COPY_CLASSES - 1);
    }
    // the doubling at or below it, and the whole quarter steps past it
    let below = 1usize << (usize::BITS - 1 - room.leading_zeros());
    let steps = (room - below) / (below / CLASSES_A_DOUBLING);
    let doublings = (below.trailing_zeros() - STEP_COPY_LEAST.trailing_zeros()) as usize;
    Some(doublings * CLASSES_A_DOUBLING + steps)
}

/// The room a thread keeps for its encode steps' copies: emptied buffers, filed by the size class each
/// holds (O202), and since O230 the room a thread keeps for its pages' chunk roots
/// ([`super::kept_roots`]) by the same classes, ~~within the same bounds~~ each within a bound of its own
/// since O232
pub(super) struct KeptCopies {
    /// Each class's emptied buffers, each with the class's room at least
    classes: [Vec<AlignedVec>; STEP_COPY_CLASSES],
    /// The room every kept buffer holds, together
    bytes: usize,
    /// The most room it keeps together: [`STEP_COPIES_KEPT_BYTES`] for an encode step's copies, and
    /// [`super::kept_roots::KEPT_ROOTS_BYTES`] for a page's chunk roots (O232)
    most: usize,
}

impl KeptCopies {
    /// A thread's room before it kept any
    ///
    /// # Arguments
    ///
    /// * `most` - The most room it keeps together
    pub(super) const fn new(most: usize) -> Self {
        KeptCopies {
            classes: [const { Vec::new() }; STEP_COPY_CLASSES],
            bytes: 0,
            most,
        }
    }

    /// Take an emptied buffer of a class, if the thread kept one
    ///
    /// # Arguments
    ///
    /// * `class` - The class
    pub(super) fn take(&mut self, class: usize) -> Option<AlignedVec> {
        // the last kept, so the room most recently used is used again
        let taken = self.classes[class].pop()?;
        self.bytes -= taken.capacity();
        Some(taken)
    }

    /// Take the smallest emptied buffer of a class or any above it, if the thread kept one, so room kept in a
    /// class nothing asks for again is still used (O230)
    ///
    /// # Arguments
    ///
    /// * `class` - The least class that holds what is asked for
    pub(super) fn take_at_least(&mut self, class: usize) -> Option<AlignedVec> {
        // the class asked for first, then each above it in turn
        (class..STEP_COPY_CLASSES).find_map(|class| self.take(class))
    }

    /// Keep an emptied buffer under the greatest class it holds, while the thread keeps less than its
    /// bound; one past it is handed back to be freed
    ///
    /// # Arguments
    ///
    /// * `buffer` - The emptied buffer
    pub(super) fn keep(&mut self, buffer: AlignedVec) -> Option<AlignedVec> {
        // a buffer past the most a thread keeps, or smaller than the least class, is not kept
        let room = buffer.capacity();
        let Some(class) = class_held(room).filter(|_| room <= STEP_COPY_KEPT_MOST) else {
            return Some(buffer);
        };
        // nor one past the room the thread keeps in all
        if self.bytes + room > self.most {
            return Some(buffer);
        }
        self.bytes += room;
        self.classes[class].push(buffer);
        None
    }

    /// How many emptied buffers it keeps, and their room together, for a test
    #[cfg(test)]
    pub(super) fn held(&self) -> (usize, usize) {
        // every class's buffers, and the running count of their room
        (self.classes.iter().map(Vec::len).sum(), self.bytes)
    }
}

std::thread_local! {
    /// The room this thread keeps for its encode steps' copies (O202)
    static STEP_COPIES: RefCell<KeptCopies> = const { RefCell::new(KeptCopies::new(STEP_COPIES_KEPT_BYTES)) };
}

/// How many emptied buffers this thread keeps for its encode steps' copies, and their room together, for a
/// test (O202)
#[cfg(test)]
pub(crate) fn kept_room() -> (usize, usize) {
    // every class's buffers, and the running count of their room
    STEP_COPIES.with(|copies| {
        let copies = copies.borrow();
        (copies.classes.iter().map(Vec::len).sum(), copies.bytes)
    })
}

/// The address of a thread's room, which names the thread a copy was taken on
///
/// # Arguments
///
/// * `copies` - The thread's room
fn home_of(copies: &RefCell<KeptCopies>) -> usize {
    // an address is never zero, which names a copy no thread keeps
    std::ptr::from_ref(copies) as usize
}

/// A partition an encode step copied, in room its thread keeps, given back to that room when dropped
/// on that thread
/// ([O202](../../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps))
///
/// It reads as the bytes it holds. A copy dropped on another thread, past the room a thread keeps, or
/// made some other way ([`From<AlignedVec>`]) is freed as any buffer is.
pub struct StepCopy {
    /// The copy's archived bytes
    bytes: AlignedVec,
    /// The room it goes back to, its thread's by [`home_of`], or zero for one no thread keeps
    home: usize,
}

impl StepCopy {
    /// Room for a copy: an emptied buffer its thread kept of the class that holds it, else one made at
    /// that class's room; a copy past the most a thread keeps is made at what it asks, and never kept
    ///
    /// # Arguments
    ///
    /// * `bytes` - The room the copy asks for
    #[must_use]
    pub fn with_room(bytes: usize) -> Self {
        // a copy larger than any kept room is made as it asks, and freed as any buffer is
        let Some(class) = class_holding(bytes) else {
            return StepCopy::from(AlignedVec::with_capacity(bytes));
        };
        // the thread's kept buffer of its class, or room of that class made for it to keep after
        let taken = STEP_COPIES.try_with(|copies| {
            let kept = copies.try_borrow_mut().ok().and_then(|mut copies| copies.take(class));
            (home_of(copies), kept)
        });
        match taken {
            Ok((home, Some(bytes))) => StepCopy { bytes, home },
            Ok((home, None)) => StepCopy {
                bytes: AlignedVec::with_capacity(class_room(class)),
                home,
            },
            // a thread being torn down keeps nothing
            Err(_) => StepCopy::from(AlignedVec::with_capacity(bytes)),
        }
    }

    /// The copy's bytes as a buffer of the heap's, which no thread keeps once it is done with: for a
    /// copy that leaves its thread's keeping, as one written into a connection's frames does
    #[must_use]
    pub fn into_vec(mut self) -> AlignedVec {
        // its room leaves the thread's keeping, so its drop keeps nothing
        self.home = 0;
        std::mem::take(&mut self.bytes)
    }
}

impl From<AlignedVec> for StepCopy {
    /// Bytes copied some other way, which no thread keeps
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    fn from(bytes: AlignedVec) -> Self {
        StepCopy { bytes, home: 0 }
    }
}

impl StepCopy {
    /// The copy's bytes
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        // its buffer's written bytes, never its room past them
        self.bytes.as_slice()
    }
}

impl std::ops::Deref for StepCopy {
    type Target = [u8];

    /// The copy's bytes
    fn deref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

impl Clone for StepCopy {
    /// Another copy of the bytes, which no thread keeps
    fn clone(&self) -> Self {
        StepCopy::from(self.bytes.clone())
    }
}

impl std::fmt::Debug for StepCopy {
    /// As its bytes print
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.bytes.fmt(formatter)
    }
}

impl Drop for StepCopy {
    /// Give the copy's room back to the thread it was taken on, emptied, if this is that thread and it
    /// keeps less than its bound; free it otherwise
    fn drop(&mut self) {
        // a copy no thread keeps is freed as any buffer is
        if self.home == 0 {
            return;
        }
        let home = self.home;
        let mut bytes = std::mem::take(&mut self.bytes);
        bytes.clear();
        // kept only by the thread it came from, past a borrow of its room never; a thread being torn down
        // keeps nothing, and what is not kept is freed after its room is let go
        let _ = STEP_COPIES.try_with(|copies| {
            if home_of(copies) != home {
                return None;
            }
            match copies.try_borrow_mut() {
                Ok(mut copies) => copies.keep(bytes),
                Err(_) => Some(bytes),
            }
        });
    }
}

/// One step's serializer: each value into a buffer of its own, through one arena and one sharing map
/// for the whole step (O188)
pub struct StepSerializer<'arena> {
    /// The thread's arena, borrowed for the step
    arena: &'arena mut Arena,
    /// The sharing map, cleared after each value
    share: Share,
}

impl StepSerializer<'_> {
    /// Run a step with a serializer of its own, over its thread's arena
    ///
    /// # Arguments
    ///
    /// * `step` - The step, given the serializer
    pub fn with<T>(step: impl FnOnce(&mut StepSerializer<'_>) -> T) -> T {
        // the thread's arena for the whole step, given back shrunk once it ends, as to_bytes does for
        // each value
        rkyv::util::with_arena(|arena| {
            let mut serializer = StepSerializer {
                arena,
                share: Share::new(),
            };
            step(&mut serializer)
        })
    }

    /// Serialize a value into a buffer of its own with room for a capacity, as `rkyv::to_bytes` writes it
    ///
    /// The buffer is one its thread kept from an earlier copy, of the size class that holds the
    /// capacity, or one made at that class's room
    /// ([O202](../../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps)).
    /// A capacity at least the value's archived bytes means its buffer is never grown; a smaller one is
    /// grown as `to_bytes` grows its own.
    ///
    /// # Arguments
    ///
    /// * `value` - The value
    /// * `capacity` - The bytes its buffer is to have room for
    ///
    /// # Errors
    ///
    /// Fails if the value cannot be archived, as `to_bytes` fails.
    pub fn serialize<V>(&mut self, value: &V, capacity: usize) -> Result<StepCopy, Error>
    where
        V: for<'a> Serialize<HighSerializer<AlignedVec, ArenaHandle<'a>, Error>>,
    {
        // the step's sharing map, held by the serializer while it writes this value
        let share = std::mem::take(&mut self.share);
        // the copy's room from what its thread kept, lent to the serializer while it writes (O202)
        let mut copy = StepCopy::with_room(capacity);
        let mut serializer = Serializer::new(std::mem::take(&mut copy.bytes), self.arena.acquire(), share);
        let written = rkyv::api::serialize_using::<_, Error>(value, &mut serializer);
        // the map back for the next value, cleared so none of this value's pointers reach it
        let (writer, _, mut share) = serializer.into_raw_parts();
        share.clear();
        self.share = share;
        // the bytes back in their copy, which gives its room back to the thread however this ends
        copy.bytes = writer;
        written.map(|_| copy)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        class_held, class_holding, class_room, kept_room, StepCopy, StepSerializer, STEP_COPIES_KEPT_BYTES,
        STEP_COPY_CLASSES, STEP_COPY_KEPT_MOST, STEP_COPY_LEAST,
    };
    use crate::server::alloc_count::allocations_of;
    use crate::server::tables::walk::body::LAID_ROOT_MOST;
    use crate::shared::protocol::scan::{padding_of, CHUNK_HEAD_LEN, SCAN_MAX_ANSWER_BYTES, SCAN_MAX_ROWS};
    use rkyv::util::AlignedVec;
    use rkyv::{Archive, Deserialize, Serialize};

    /// A row of two strings out of line, as a table's row of a title and a body is
    #[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
    struct Row {
        /// Its key
        id: u64,
        /// Its title, out of line past eight bytes
        title: String,
        /// Its body
        body: String,
    }

    /// A row of a body of some bytes
    ///
    /// # Arguments
    ///
    /// * `id` - Its key
    /// * `body` - Its body's bytes
    fn row(id: u64, body: usize) -> Row {
        Row {
            id,
            title: format!("item {id:08}"),
            body: "i".repeat(body),
        }
    }

    /// A value a step's serializer writes is the bytes `to_bytes` writes, whatever its buffer's
    /// capacity, and one step's values are each their own (O188)
    #[test]
    fn a_value_serialized_in_a_step_is_its_to_bytes() {
        let rows: Vec<Row> = (0..20).map(|id| row(id, 37 * id as usize)).collect();
        StepSerializer::with(|step| {
            for row in &rows {
                let expected = rkyv::to_bytes::<rkyv::rancor::Error>(row).expect("archived");
                // reserved at more than it needs, at none, and at too little: the same bytes each way
                for capacity in [expected.len() + 64, 0, expected.len() / 2] {
                    let written = step.serialize(row, capacity).expect("archived");
                    assert_eq!(written.as_slice(), expected.as_slice(), "row {} at {capacity}", row.id);
                }
            }
        });
    }

    /// A value reserved at its size is one allocation on a thread that kept no room for it, where
    /// `to_bytes` grows its buffer from empty and allocates again at each doubling (O188); and none once
    /// its thread kept the room of an earlier step's copies
    /// ([O202](../../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps))
    #[test]
    fn a_value_reserved_at_its_size_allocates_once_and_then_never() {
        let kib = row(1, 1_000);
        let size = rkyv::to_bytes::<rkyv::rancor::Error>(&kib).expect("archived").len();
        // the thread's arena warmed, as a shard's is after its first step, its copy freed on another
        // thread so this one keeps no room yet
        let warm = StepSerializer::with(|step| step.serialize(&kib, size).expect("archived"));
        std::thread::spawn(move || drop(warm)).join().expect("the copy was dropped");
        assert_eq!(kept_room(), (0, 0));
        let (_, grown) = allocations_of(|| rkyv::to_bytes::<rkyv::rancor::Error>(&kib).expect("archived"));
        // a step of ten rows, each its own buffer
        let step = || StepSerializer::with(|step| (0..10).map(|_| step.serialize(&kib, size).expect("archived")).collect::<Vec<_>>());
        let (fresh, reserved) = allocations_of(step);
        assert!(grown >= 3, "to_bytes allocated {grown} times for a kibibyte row");
        // ten buffers and the vector holding them
        assert_eq!(reserved, 11, "a step of ten rows reserved at their size allocated {reserved} times");
        // their room given back as their page is done with them, which the next step's copies are
        // written into
        drop(fresh);
        assert_eq!(kept_room().0, 10);
        let (again, kept) = allocations_of(step);
        assert_eq!(kept, 1, "a step of ten rows in kept room allocated {kept} times, its vector's among them");
        assert!(again.iter().all(|copy| copy.as_slice() == rkyv::to_bytes::<rkyv::rancor::Error>(&kib).expect("archived").as_slice()));
    }

    /// A copy's size class holds it with at most a quarter more room than it asks, the class below
    /// would not, and a buffer of a class's room is filed under that class; a buffer is filed under
    /// the greatest class whose room it holds, and nothing past a step's bytes has a class (O202)
    #[test]
    fn a_copys_class_holds_it_with_a_quarter_to_spare() {
        for bytes in 0..=STEP_COPY_KEPT_MOST {
            let class = class_holding(bytes).expect("a class");
            let room = class_room(class);
            assert!(room >= bytes, "{bytes} bytes were given {room}");
            assert!(bytes <= STEP_COPY_LEAST || room * 4 <= bytes * 5, "{bytes} bytes were given {room}");
            assert!(class == 0 || class_room(class - 1) < bytes, "{bytes} bytes fit the class below {class}");
            assert_eq!(class_held(room), Some(class), "a buffer of {room} bytes");
        }
        assert_eq!(class_holding(STEP_COPY_KEPT_MOST + 1), None);
        assert_eq!(class_room(STEP_COPY_CLASSES - 1), STEP_COPY_KEPT_MOST);
        // a buffer grown past its class is filed under the greatest it holds
        for room in STEP_COPY_LEAST..=STEP_COPY_KEPT_MOST {
            let class = class_held(room).expect("a class");
            assert!(class_room(class) <= room, "a buffer of {room} bytes filed under {}", class_room(class));
            assert!(class + 1 == STEP_COPY_CLASSES || class_room(class + 1) > room, "a buffer of {room} bytes");
        }
        assert_eq!(class_held(STEP_COPY_LEAST - 1), None);
    }

    /// A copy dropped on its thread is kept, emptied, and the next copy of its class is written into
    /// that very room; a copy past a step's bytes, one made some other way, and one dropped on another
    /// thread are kept by no thread; and a thread keeps no more room than its bound (O202)
    #[test]
    fn a_copy_is_kept_by_its_thread_within_its_bounds() {
        assert_eq!(kept_room(), (0, 0));
        // a copy's room is its class's, a quarter more than it asks at most
        let copy = StepCopy::with_room(1_100);
        let room = copy.bytes.capacity();
        assert!((1_100..=1_375).contains(&room), "a copy of 1,100 bytes was given {room}");
        let at = copy.bytes.as_ptr();
        drop(copy);
        assert_eq!(kept_room(), (1, room));
        // the next copy of its class is written into the same room, emptied
        let again = StepCopy::with_room(1_050);
        assert_eq!(again.bytes.as_ptr(), at);
        assert!(again.is_empty());
        assert_eq!(kept_room(), (0, 0));
        drop(again);
        // a copy past a step's bytes is made as it asks and never kept, nor one made some other way
        let large = StepCopy::with_room(STEP_COPY_KEPT_MOST + 1);
        assert_eq!(large.bytes.capacity(), STEP_COPY_KEPT_MOST + 1);
        drop(large);
        drop(StepCopy::from(AlignedVec::with_capacity(1_100)));
        assert_eq!(kept_room(), (1, room));
        // a copy left as a buffer of the heap's is kept by no thread
        drop(StepCopy::with_room(1_100).into_vec());
        assert_eq!(kept_room(), (0, 0));
        // a copy dropped on another thread is kept by neither
        let away = StepCopy::with_room(1_100);
        std::thread::spawn(move || {
            drop(away);
            assert_eq!(kept_room(), (0, 0), "another thread kept a copy it did not take");
        })
        .join()
        .expect("the copy was dropped");
        assert_eq!(kept_room(), (0, 0));
        // a thread keeps no more room than its bound, the rest freed
        let many: Vec<StepCopy> = (0..STEP_COPIES_KEPT_BYTES / STEP_COPY_KEPT_MOST + 4)
            .map(|_| StepCopy::with_room(STEP_COPY_KEPT_MOST))
            .collect();
        drop(many);
        assert_eq!(kept_room(), (STEP_COPIES_KEPT_BYTES / STEP_COPY_KEPT_MOST, STEP_COPIES_KEPT_BYTES));
    }

    /// A largest page's copies all go back to their thread's room as its body lays them, and the next
    /// largest page's steps take every one of them from it, making none afresh, at any size a body lays
    /// ([O232](../../../../../docs/src/appendix/optimizations.md#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows)):
    /// a page of kibibyte partitions is about 3,900 copies of 1,280 bytes' room
    #[test]
    fn a_largest_page_of_copies_goes_back_to_its_room() {
        for size in [64, 1_025, 1_075, LAID_ROOT_MOST] {
            // as many one-row partitions as a largest page's answer holds, each behind its head and
            // before its padding, and no more than its rows
            let in_answer = size + CHUNK_HEAD_LEN + padding_of(size);
            let copies = (SCAN_MAX_ANSWER_BYTES as usize / in_answer).min(SCAN_MAX_ROWS as usize);
            // on a thread of its own, so its room starts empty
            let (kept, made) = std::thread::spawn(move || {
                // a page's copies, laid and dropped on the thread that made them
                let page: Vec<StepCopy> = (0..copies).map(|_| StepCopy::with_room(size)).collect();
                drop(page);
                let kept = kept_room().0;
                // the next page's copies, each taken from the room while it holds one
                let next: Vec<StepCopy> = (0..copies).map(|_| StepCopy::with_room(size)).collect();
                let made = copies - (kept - kept_room().0);
                drop(next);
                (kept, made)
            })
            .join()
            .expect("the page's thread");
            assert_eq!(
                kept, copies,
                "a largest page of {copies} copies of {size} bytes kept {kept} of them, {} bytes of room each",
                class_room(class_holding(size).expect("a class"))
            );
            assert_eq!(made, 0, "the next largest page of {size} byte copies made {made} of {copies} afresh");
        }
    }

    /// A value written into room an earlier, larger copy left, its old bytes still there past its length,
    /// is the bytes `to_bytes` writes, and only those (O202)
    #[test]
    fn a_value_serialized_into_kept_room_is_its_to_bytes() {
        let large = row(1, 900);
        let small = row(2, 10);
        let expected = rkyv::to_bytes::<rkyv::rancor::Error>(&small).expect("archived");
        StepSerializer::with(|step| {
            // a large row's copy, given back with its bytes in its room
            let first = step.serialize(&large, 1_024).expect("archived");
            let at = first.as_ptr();
            drop(first);
            // a small row asked at the same class is written into that room, over the old bytes
            let second = step.serialize(&small, 1_024).expect("archived");
            assert_eq!(second.as_ptr(), at);
            assert_eq!(second.as_slice(), expected.as_slice());
            assert_eq!(&*second, expected.as_slice());
        });
    }
}
