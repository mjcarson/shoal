//! An ordered page's entries, as its shard writes them
//! ([F166](../../../../../docs/src/features/ordered-pages.md))
//!
//! An ordered page answered in entries reads its tablet's order index and hands each live entry out as an
//! [`OrderedEntry`], gathered into chunks of [`CHUNK_BYTES`], half a step's bytes, ~~as a page in rows
//! gathers its rows~~ ([`super::rows`] gathers a step's), each a [`GetRows`] of entries with a group an entry
//! naming its partition, behind a chunk head of [`ChunkKind::OrderedEntries`]. ~~An entry is gathered as an owned
//! [`OrderedEntry`]~~: since [item 461](../../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md)
//! its bytes are copied back to back into the chunk's buffers, as the index's range read holds them, and the chunk's
//! root is archived from there through shapes of its own that archive as an [`OrderedEntry`] and its [`GetRows`] do.
//!
//! # Invariants
//!
//! **A gathered entry asks the allocator for nothing once the page's chunks have held as many before**: the chunk's
//! buffers are cleared at its serialization and never taken
//! ([item 461](../../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md)).
//!
//! **A chunk's root is the bytes owned entries' would be**: `EntryRef` and `ChunkRef` keep an [`OrderedEntry`]'s
//! and a [`GetRows`]'s fields in their order, and `a_chunks_root_is_never_grown` holds them to an owned chunk's.
//!
//! **A chunk is drawn from the scan budget before it is made**, by what its root will hold, and what it
//! drew past what it came to is given back, as a chunk of rows is.
//!
//! **A chunk's root is serialized into a buffer reserved at its size, never grown**
//! ([item 455](../../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md)): its size is reckoned
//! from its entries' bytes and the archived shapes around them, so a placement copies nothing twice.
//!
//! **Entries go into the body in the index's order**, never by their partitions' keys.
//!
//! [`GetRows`]: crate::shared::responses::GetRows

use std::mem::{align_of, size_of};
use std::sync::Arc;

use rkyv::rancor::Fallible;
use rkyv::ser::{Allocator, Writer};
use rkyv::util::AlignedVec;
use rkyv::vec::{ArchivedVec, VecResolver};
use rkyv::{Archive, Place, Serialize};

use super::rows::{held_bytes, Chunk, RowsBody};
use crate::server::budget::{Budget, Shed, DRAW_WAIT};
use crate::server::steps::{Steps, STEP};
use crate::server::ServerError;
use crate::shared::ordered::{ArchivedOrderedEntry, OrderedEntry};
use crate::shared::protocol::scan::ChunkKind;
use crate::shared::responses::{ArchivedGetRows, ArchivedRowGroup, RowGroup};

/// The bytes of entries a chunk gathers before it is placed: half a step's
/// ([item 455](../../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
///
/// A chunk is placed in a step of its own, and placing one serializes its entries into a root and faults that
/// root's fresh pages in. At a step's bytes, about 1,425 entries of 46 bytes and an 86 KiB root of 22 pages, a
/// placement alone passed 100 µs on its own cpu; at half, each is half of that.
pub const CHUNK_BYTES: u64 = (STEP / 2) as u64;

/// The bytes each entry's archived shape holds in a chunk's root beside its encoding and its cover
const ENTRY_SHAPE: u64 = size_of::<ArchivedOrderedEntry>() as u64;

/// The bytes each entry's group, naming its partition, holds in a chunk's root
const GROUP_SHAPE: u64 = size_of::<ArchivedRowGroup>() as u64;

/// The bytes a chunk's root holds itself, after its entries and their groups
const ROOT_SHAPE: u64 = size_of::<ArchivedGetRows<OrderedEntry>>() as u64;

/// The alignment an entry's archived shape is written at, after every entry's bytes
const ENTRY_ALIGN: u64 = align_of::<ArchivedOrderedEntry>() as u64;

// the groups follow the entries' shapes and the root follows the groups, each at an offset their alignment needs,
// so the reckoning pads only once, after the entries' bytes
const _: () = assert!(ENTRY_SHAPE % align_of::<ArchivedRowGroup>() as u64 == 0);
const _: () = assert!(GROUP_SHAPE % align_of::<ArchivedGetRows<OrderedEntry>>() as u64 == 0);

/// An ordered page's entries being gathered into a chunk, back to back in buffers kept from chunk to chunk
/// ([item 461](../../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md))
#[derive(Debug, Default)]
pub struct OrderedChunks {
    /// The encodings of the chunk's entries, back to back in the index's order
    keys: Vec<u8>,
    /// Where each ends among them
    key_ends: Vec<u32>,
    /// Their covers, back to back
    covers: Vec<u8>,
    /// Where each ends among them
    cover_ends: Vec<u32>,
    /// Their partitions' identities
    ids: Vec<u64>,
    /// About the bytes they come to
    bytes: u64,
    /// The groups of the chunk last serialized, a group an entry naming its partition, held until it is placed
    groups: Vec<RowGroup>,
    /// The last encoding of the chunk last serialized, which the page's body holds once it is placed
    serialized_last: Vec<u8>,
    /// The last encoding of the last chunk the page's body holds
    placed_last: Vec<u8>,
    /// Whether the page's body holds a chunk
    placed_any: bool,
}

impl OrderedChunks {
    /// Gather an entry, copied from where the index's range holds it, and say whether its chunk has come to
    /// [`CHUNK_BYTES`] and is due to be placed
    ///
    /// # Arguments
    ///
    /// * `encoding` - Its order encoding
    /// * `id` - Its partition's identity
    /// * `cover` - Its covered fields' bytes
    pub fn push(&mut self, encoding: &[u8], id: u64, cover: &[u8]) -> bool {
        // its weight, as an owned entry of these lengths weighs
        self.bytes += OrderedEntry::weight_of(encoding.len(), cover.len());
        // its bytes after the last entry's, and where they end
        self.keys.extend_from_slice(encoding);
        self.covers.extend_from_slice(cover);
        // truncation cannot happen: a chunk holds about `CHUNK_BYTES` of entries, each within an entry's bounds
        #[allow(clippy::cast_possible_truncation)]
        {
            self.key_ends.push(self.keys.len() as u32);
            self.cover_ends.push(self.covers.len() as u32);
        }
        self.ids.push(id);
        self.is_full()
    }

    /// Whether the chunk being gathered has come to [`CHUNK_BYTES`] and is due to be placed
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.bytes >= CHUNK_BYTES
    }

    /// The bytes the chunk being gathered comes to, which the page's bounds count before it is placed
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// How many entries the chunk being gathered holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    /// Whether the chunk being gathered holds no entry
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// The last encoding of the last chunk the page's body holds, if its body holds one: where a page whose
    /// later entries were let go ends
    #[must_use]
    pub fn placed_last(&self) -> Option<&[u8]> {
        self.placed_any.then_some(self.placed_last.as_slice())
    }

    /// An entry of the chunk being gathered, borrowed from its buffers in the shape its root archives it in
    ///
    /// # Arguments
    ///
    /// * `at` - The entry, below [`OrderedChunks::len`]
    fn entry(&self, at: usize) -> EntryRef<'_> {
        // each from the end of the one before it
        let key = if at == 0 { 0 } else { self.key_ends[at - 1] as usize };
        let cover = if at == 0 { 0 } else { self.cover_ends[at - 1] as usize };
        EntryRef {
            encoding: &self.keys[key..self.key_ends[at] as usize],
            id: self.ids[at],
            cover: &self.covers[cover..self.cover_ends[at] as usize],
        }
    }

    /// Let the chunk being gathered go, every buffer kept for the next
    fn clear(&mut self) {
        self.keys.clear();
        self.key_ends.clear();
        self.covers.clear();
        self.cover_ends.clear();
        self.ids.clear();
        self.bytes = 0;
    }

    /// The bytes the chunk being gathered will serialize to: every entry's encoding and cover, padded once to
    /// the entries' alignment, each entry's archived shape and its group, and the root itself
    /// ([item 455](../../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
    #[must_use]
    pub fn root_bytes(&self) -> u64 {
        // the entries' bytes, padded to where their shapes begin
        let held = (self.keys.len() + self.covers.len()) as u64;
        let padded = held.next_multiple_of(ENTRY_ALIGN);
        let count = self.ids.len() as u64;
        padded + count * (ENTRY_SHAPE + GROUP_SHAPE) + ROOT_SHAPE
    }

    /// Serialize the chunk being gathered as its root, into a buffer reserved at its size, from its own buffers, and
    /// begin another, its groups held until it is placed
    ///
    /// Returns the root and the entries' count, the entries themselves let go and their buffers kept.
    ///
    /// # Errors
    ///
    /// Fails if the chunk cannot be serialized.
    pub(crate) fn serialize(&mut self) -> Result<(AlignedVec, usize), ServerError> {
        // the buffer reserved before anything is written, so its size is the chunk's
        let reserved = usize::try_from(self.root_bytes()).unwrap_or(usize::MAX);
        // a group an entry naming its partition, as a get's answer of rows names its rows'
        self.groups.clear();
        self.groups.extend(self.ids.iter().map(|id| RowGroup {
            partition: *id,
            len: 1,
        }));
        // the entries as a get's answer of rows, archived from where they lie as owned entries would be
        let root = ChunkRef {
            rows: self,
            groups: &self.groups,
        };
        let root = rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(&root, AlignedVec::with_capacity(reserved))
            .map_err(|error| {
                ServerError::GlommioGeneric(format!("an ordered page's entries could not be serialized: {error}"))
            })?;
        // the last entry's encoding kept for its placement, and the entries let go before the chunk is placed, which
        // may wait for room and yield a step
        let count = self.ids.len();
        self.serialized_last.clear();
        let last = if count > 1 { self.key_ends[count - 2] as usize } else { 0 };
        self.serialized_last.extend_from_slice(&self.keys[last..]);
        self.clear();
        Ok((root, count))
    }

    /// Place the chunk being gathered into the page's body, drawn before it is made, and begin another
    ///
    /// Returns what the scan budget shed, if the chunk found no room in it; its entries are then let go,
    /// and the page ends at the last entry its body holds.
    ///
    /// # Arguments
    ///
    /// * `body` - The page's answer so far
    /// * `budget` - The node's scan budget
    /// * `steps` - The page's steps, taken after the chunk
    /// * `given_up` - Whether the page's waiter gave it up, so a draw waiting for room stops
    /// * `serialized` - Told the root's bytes as soon as it is serialized, with nothing awaited between, so
    ///   the hold that serialized it is the one told
    ///
    /// # Errors
    ///
    /// Fails if the chunk cannot be serialized.
    pub async fn place(
        &mut self,
        body: &mut RowsBody,
        budget: &Arc<Budget>,
        steps: &mut Steps,
        given_up: &dyn Fn() -> bool,
        serialized: &dyn Fn(u64),
    ) -> Result<Result<(), Shed>, ServerError> {
        // a chunk of no entries is no chunk
        if self.is_empty() {
            return Ok(Ok(()));
        }
        // drawn before it is made, by what its root and its head will hold in the body, so it is drawn once
        let room = held_bytes(self.root_bytes());
        let permit = match budget.draw_until(room, DRAW_WAIT, given_up).await {
            Ok(permit) => permit,
            Err(shed) => {
                // a shed chunk's entries are let go, as one placed is
                self.clear();
                return Ok(Err(shed));
            }
        };
        // a test's stretch of the placement, inside the step that places it (item 455)
        crate::server::faults::stretch_chunk_place();
        let (root, count) = self.serialize()?;
        serialized(root.len() as u64);
        let placed = Chunk {
            root,
            count,
            groups: &self.groups,
            through: None,
            kind: ChunkKind::OrderedEntries,
        };
        let placed = body.place(placed, permit, budget, steps, given_up).await;
        // the page's body holds the chunk's last entry once it is placed
        if matches!(placed, Ok(Ok(()))) {
            std::mem::swap(&mut self.placed_last, &mut self.serialized_last);
            self.placed_any = true;
        }
        placed
    }
}

/// An entry of a chunk being gathered as its root archives it: an [`OrderedEntry`]'s archived shape, its bytes
/// borrowed from the chunk's buffers, so a chunk is serialized as owned entries would be without one being made
/// ([item 461](../../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md))
///
/// It writes an [`OrderedEntry`]'s fields in their order, its encoding's bytes and then its cover's, as rkyv's
/// derive of it does; `a_chunks_root_is_never_grown` holds its bytes to an owned chunk's.
struct EntryRef<'a> {
    /// Its order encoding
    encoding: &'a [u8],
    /// Its partition's identity
    id: u64,
    /// Its covered fields' bytes
    cover: &'a [u8],
}

impl Archive for EntryRef<'_> {
    type Archived = ArchivedOrderedEntry;
    /// Where its encoding's and its cover's bytes were written
    type Resolver = (VecResolver, VecResolver);

    /// Write the entry's shape: its encoding's and its cover's relative pointers and lengths, and its identity
    ///
    /// # Arguments
    ///
    /// * `resolver` - Where its bytes were written
    /// * `out` - Where the entry belongs
    fn resolve(&self, resolver: Self::Resolver, out: Place<Self::Archived>) {
        rkyv::munge::munge!(let ArchivedOrderedEntry { encoding, id, cover } = out);
        ArchivedVec::resolve_from_len(self.encoding.len(), resolver.0, encoding);
        self.id.resolve((), id);
        ArchivedVec::resolve_from_len(self.cover.len(), resolver.1, cover);
    }
}

impl<S> Serialize<S> for EntryRef<'_>
where
    S: Fallible + Allocator + Writer + ?Sized,
{
    /// Write the entry's bytes, its encoding's and then its cover's, as an owned entry's are written
    ///
    /// # Arguments
    ///
    /// * `serializer` - Where its bytes go
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        let encoding = ArchivedVec::<u8>::serialize_from_slice(self.encoding, serializer)?;
        let cover = ArchivedVec::<u8>::serialize_from_slice(self.cover, serializer)?;
        Ok((encoding, cover))
    }
}

/// A chunk's root as it archives: a `GetRows` of its entries' archived shape and a group an entry, both borrowed
/// from the chunk ([item 461](../../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md))
///
/// It writes a `GetRows`'s fields in their order, its entries and then its groups, as rkyv's derive of it does.
struct ChunkRef<'a> {
    /// The chunk, whose entries are the root's rows in the index's order
    rows: &'a OrderedChunks,
    /// A group an entry, naming its partition
    groups: &'a [RowGroup],
}

impl Archive for ChunkRef<'_> {
    type Archived = ArchivedGetRows<OrderedEntry>;
    /// Where its entries and its groups were written
    type Resolver = (VecResolver, VecResolver);

    /// Write the root: its entries' and its groups' relative pointers and lengths
    ///
    /// # Arguments
    ///
    /// * `resolver` - Where its entries and groups were written
    /// * `out` - Where the root belongs
    fn resolve(&self, resolver: Self::Resolver, out: Place<Self::Archived>) {
        rkyv::munge::munge!(let ArchivedGetRows { rows, groups } = out);
        ArchivedVec::resolve_from_len(self.rows.len(), resolver.0, rows);
        ArchivedVec::resolve_from_len(self.groups.len(), resolver.1, groups);
    }
}

impl<S> Serialize<S> for ChunkRef<'_>
where
    S: Fallible + Allocator + Writer + ?Sized,
{
    /// Write every entry of the chunk, each borrowed from its buffers, and then its groups, as an owned chunk's are
    /// written
    ///
    /// # Arguments
    ///
    /// * `serializer` - Where they go
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        let chunk = self.rows;
        let rows =
            ArchivedVec::serialize_from_iter::<EntryRef<'_>, _, _>((0..chunk.len()).map(|at| chunk.entry(at)), serializer)?;
        let groups = ArchivedVec::serialize_from_slice(self.groups, serializer)?;
        Ok((rows, groups))
    }
}

#[cfg(test)]
mod tests {
    use super::OrderedChunks;
    use crate::shared::ordered::OrderedEntry;
    use crate::shared::responses::{GetRows, RowGroup};

    /// An entry whose encoding and cover are of the lengths asked
    ///
    /// # Arguments
    ///
    /// * `at` - Which entry, so each is its own
    /// * `encoding` - Its encoding's length past its tablet's two bytes
    /// * `cover` - Its cover's length
    fn entry(at: u8, encoding: usize, cover: usize) -> OrderedEntry {
        let mut bytes = vec![0, 7];
        bytes.extend(std::iter::repeat_n(at, encoding));
        OrderedEntry {
            encoding: bytes,
            id: (7u64 << 52) | u64::from(at),
            cover: vec![at; cover],
        }
    }

    /// A chunk's root is serialized into the buffer reserved for it at its size and never grown, and holds the bytes
    /// an owned chunk's serialization does, whatever its entries' lengths and the padding after them, in a chunk
    /// fresh or one whose buffers held other entries before
    /// ([item 455](../../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md),
    /// [item 461](../../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md))
    #[test]
    fn a_chunks_root_is_never_grown() {
        // one entry, an empty cover, and every padding the entries' bytes can leave
        let mut shapes: Vec<Vec<(usize, usize)>> = vec![vec![(1, 0)], vec![(12, 8)], vec![(3, 0), (5, 0)]];
        for pad in 0..8 {
            shapes.push((0..5).map(|at| (12 + if at == 0 { pad } else { 0 }, 8)).collect());
        }
        // and every shape again, into the chunk the shapes before it left its buffers in
        let mut reused = OrderedChunks::default();
        for (shape, fresh) in shapes.iter().map(|shape| (shape, true)).chain(shapes.iter().map(|shape| (shape, false))) {
            let entries: Vec<OrderedEntry> = shape
                .iter()
                .enumerate()
                .map(|(at, (encoding, cover))| entry(u8::try_from(at).expect("a few entries"), *encoding, *cover))
                .collect();
            let mut new = OrderedChunks::default();
            let chunks = if fresh { &mut new } else { &mut reused };
            for entry in &entries {
                chunks.push(&entry.encoding, entry.id, &entry.cover);
            }
            let reserved = usize::try_from(chunks.root_bytes()).expect("a chunk's bytes fit");
            let (root, count) = chunks.serialize().expect("a chunk serializes");
            // the bytes an owned chunk serializes to, in the buffer reserved, never grown
            let owned = GetRows {
                groups: entries.iter().map(|entry| RowGroup { partition: entry.id, len: 1 }).collect(),
                rows: entries.clone(),
            };
            let expected = rkyv::to_bytes::<rkyv::rancor::Error>(&owned).expect("an owned chunk serializes");
            assert_eq!(root.as_slice(), expected.as_slice(), "{shape:?}: its bytes are an owned chunk's");
            assert_eq!(root.len(), reserved, "{shape:?}: its size reckoned exactly");
            assert_eq!(root.capacity(), reserved, "{shape:?}: its buffer never grown");
            assert_eq!(count, entries.len());
            assert_eq!(chunks.groups.len(), entries.len());
            // the last entry kept for its placement, and the entries let go
            assert_eq!(chunks.serialized_last, entries.last().expect("an entry").encoding);
            assert!(chunks.is_empty() && chunks.bytes() == 0 && chunks.root_bytes() > 0);
            assert!(chunks.keys.is_empty() && chunks.covers.is_empty() && chunks.key_ends.is_empty());
        }
    }

    /// A chunk serialized from buffers that held a chunk as large before asks the allocator for nothing but its root
    /// ([item 461](../../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md))
    #[test]
    fn a_warmed_chunk_allocates_only_its_root() {
        let mut chunks = OrderedChunks::default();
        // a full chunk's entries, gathered and serialized
        let fill = |chunks: &mut OrderedChunks| {
            let mut at = 0u8;
            while !chunks.push(&[0, 7, at, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], (7u64 << 52) | u64::from(at), &[at; 8]) {
                at = at.wrapping_add(1);
            }
        };
        for _ in 0..3 {
            fill(&mut chunks);
            chunks.serialize().expect("a chunk serializes");
        }
        // and the next, its gathering and its serialization counted apart
        let ((), gathered) = crate::server::alloc_count::allocations_of(|| fill(&mut chunks));
        assert_eq!(gathered, 0, "a warmed chunk's entries allocated {gathered} times");
        let (root, made) = crate::server::alloc_count::allocations_of(|| chunks.serialize().expect("a chunk serializes"));
        assert!(root.1 > 600, "{} entries a chunk", root.1);
        assert_eq!(made, 1, "a warmed chunk's serialization allocated {made} times, its root once");
    }
}
