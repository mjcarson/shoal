//! An ordered page's entries, as its shard writes them
//! ([F166](../../../../../docs/src/features/ordered-pages.md))
//!
//! An ordered page answered in entries reads its tablet's order index and hands each live entry out as an
//! [`OrderedEntry`], gathered into chunks of [`CHUNK_BYTES`], half a step's bytes, ~~as a page in rows
//! gathers its rows~~ ([`super::rows`] gathers a step's), each a [`GetRows`] of entries with a group an entry
//! naming its partition, behind a chunk head of [`ChunkKind::OrderedEntries`].
//!
//! # Invariants
//!
//! **A chunk is drawn from the scan budget before it is made**, by what its root will hold, and what it
//! drew past what it came to is given back, as a chunk of rows is.
//!
//! **A chunk's root is serialized into a buffer reserved at its size, never grown**
//! ([item 455](../../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md)): its size is reckoned
//! from its entries' bytes and the archived shapes around them, so a placement copies nothing twice.
//!
//! **Entries go into the body in the index's order**, never by their partitions' keys.

use std::mem::{align_of, size_of};
use std::sync::Arc;

use rkyv::util::AlignedVec;

use super::rows::{held_bytes, Chunk, RowsBody};
use crate::server::budget::{Budget, Shed, DRAW_WAIT};
use crate::server::steps::{Steps, STEP};
use crate::server::ServerError;
use crate::shared::ordered::{ArchivedOrderedEntry, OrderedEntry};
use crate::shared::protocol::scan::ChunkKind;
use crate::shared::responses::{ArchivedGetRows, ArchivedRowGroup, GetRows, RowGroup};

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

/// An ordered page's entries being gathered into a chunk
#[derive(Debug, Default)]
pub struct OrderedChunks {
    /// The entries of the chunk being gathered, in the index's order
    entries: Vec<OrderedEntry>,
    /// About the bytes they come to
    bytes: u64,
    /// Their encodings' and covers' bytes, which a chunk's root holds as they are
    held: u64,
}

impl OrderedChunks {
    /// Gather an entry, and say whether its chunk has come to [`CHUNK_BYTES`] and is due to be placed
    ///
    /// # Arguments
    ///
    /// * `entry` - The entry
    pub fn push(&mut self, entry: OrderedEntry) -> bool {
        self.bytes += entry.weight();
        self.held += (entry.encoding.len() + entry.cover.len()) as u64;
        self.entries.push(entry);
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
        self.entries.len()
    }

    /// Whether the chunk being gathered holds no entry
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The bytes the chunk being gathered will serialize to: every entry's encoding and cover, padded once to
    /// the entries' alignment, each entry's archived shape and its group, and the root itself
    /// ([item 455](../../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
    #[must_use]
    pub fn root_bytes(&self) -> u64 {
        // the entries' bytes, padded to where their shapes begin
        let padded = self.held.next_multiple_of(ENTRY_ALIGN);
        let count = self.entries.len() as u64;
        padded + count * (ENTRY_SHAPE + GROUP_SHAPE) + ROOT_SHAPE
    }

    /// Serialize the chunk being gathered as its root, into a buffer reserved at its size, and begin another
    ///
    /// Returns the root and the entries' count and groups, the entries themselves let go.
    ///
    /// # Errors
    ///
    /// Fails if the chunk cannot be serialized.
    fn serialize(&mut self) -> Result<(AlignedVec, usize, Vec<RowGroup>), ServerError> {
        // the buffer reserved before the entries are taken, so its size is theirs
        let reserved = usize::try_from(self.root_bytes()).unwrap_or(usize::MAX);
        let entries = std::mem::take(&mut self.entries);
        self.bytes = 0;
        self.held = 0;
        // the entries as a get's answer of rows, a group an entry naming its partition
        let count = entries.len();
        let groups: Vec<RowGroup> = entries
            .iter()
            .map(|entry| RowGroup {
                partition: entry.id,
                len: 1,
            })
            .collect();
        let got = GetRows { rows: entries, groups };
        let root = rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(&got, AlignedVec::with_capacity(reserved))
            .map_err(|error| {
                ServerError::GlommioGeneric(format!("an ordered page's entries could not be serialized: {error}"))
            })?;
        // the entries let go before the chunk is placed, which may wait for room and yield a step
        let GetRows { rows, groups } = got;
        drop(rows);
        Ok((root, count, groups))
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
        if self.entries.is_empty() {
            return Ok(Ok(()));
        }
        // drawn before it is made, by what its root and its head will hold in the body, so it is drawn once
        let room = held_bytes(self.root_bytes());
        let permit = match budget.draw_until(room, DRAW_WAIT, given_up).await {
            Ok(permit) => permit,
            Err(shed) => {
                // a shed chunk's entries are let go, as one placed is
                self.entries.clear();
                self.bytes = 0;
                self.held = 0;
                return Ok(Err(shed));
            }
        };
        // a test's stretch of the placement, inside the step that places it (item 455)
        crate::server::faults::stretch_chunk_place();
        let (root, count, groups) = self.serialize()?;
        serialized(root.len() as u64);
        let placed = Chunk {
            root,
            count,
            groups: &groups,
            through: None,
            kind: ChunkKind::OrderedEntries,
        };
        body.place(placed, permit, budget, steps, given_up).await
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
    /// an owned chunk's serialization does, whatever its entries' lengths and the padding after them
    /// ([item 455](../../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
    #[test]
    fn a_chunks_root_is_never_grown() {
        // one entry, an empty cover, and every padding the entries' bytes can leave
        let mut shapes: Vec<Vec<(usize, usize)>> = vec![vec![(1, 0)], vec![(12, 8)], vec![(3, 0), (5, 0)]];
        for pad in 0..8 {
            shapes.push((0..5).map(|at| (12 + if at == 0 { pad } else { 0 }, 8)).collect());
        }
        for shape in shapes {
            let entries: Vec<OrderedEntry> = shape
                .iter()
                .enumerate()
                .map(|(at, (encoding, cover))| entry(u8::try_from(at).expect("a few entries"), *encoding, *cover))
                .collect();
            let mut chunks = OrderedChunks::default();
            for entry in entries.clone() {
                chunks.push(entry);
            }
            let reserved = usize::try_from(chunks.root_bytes()).expect("a chunk's bytes fit");
            let (root, count, groups) = chunks.serialize().expect("a chunk serializes");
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
            assert_eq!(groups.len(), entries.len());
            assert!(chunks.is_empty() && chunks.bytes() == 0 && chunks.root_bytes() > 0);
        }
    }
}
