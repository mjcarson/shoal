//! A page of a run: partitions' entries in key order, in four kibibytes
//!
//! A page is a header, then a fixed size slot for every entry in key order, then the records
//! after the base of the entries that have any: their pieces, then their fragments. Every slot is
//! the same length, so a lookup is a binary search of the page as it was read, and nothing is
//! decoded but the entry found ([F76](../../../../../../../docs/src/features/paged-archive-map.md)).
//!
//! ```text
//! header   [checksum u64][entries u16][fragments u16][format u32]
//! entry    [key u64][offset u64][archive u32][size u32][first fragment u16][fragments u8][flags u8]
//! fragment [offset u64][archive u32][size u32]
//! ```
//!
//! An entry's `fragments` counts every record after its base, and the top seven bits of its flags
//! how many of those are pieces, which come first: a page written before pieces holds zero there,
//! and reads as it always did ([F133](../../../../../../../docs/src/features/bounded-records.md)).
//!
//! The top bit of an entry's `first fragment` says its last later record is its fields record, the
//! partition with the bytes its row keeps apart left out, counted in `fragments` like any other
//! ([F155](../../../../../../../docs/src/features/listing-fields-apart.md)). A page holds at most 253
//! later records, so no page written before it sets that bit, and every one reads as it always did.
//!
//! The bit below it says the entry's pieces are **packed**
//! ([O164](../../../../../../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)):
//! a chain whose pieces a slot cannot name one a cell, past 127 of them or past a page's room, names
//! them as runs, each a head cell and its records' sizes four a cell, and its flags count the runs.
//! A run's records after its first lie where `write_record` lays each after the one before, so the
//! page holds no offset for them; its fragments and its fields record follow the runs as they follow
//! pieces. A chain a slot names one a cell is never packed, so a page without a packed chain is the
//! bytes it always was, and a build before O164, which reads the bit as part of an index past its
//! page, never meets one in a cluster until the wire that packs them is activated.
//!
//! ```text
//! run head [offset u64][archive u32][records u32]
//! sizes    [size u32] four a cell, the last cell's unused sizes zero
//! ```
//!
//! A page that names any partition's live rows lays every slot out four bytes longer, the rows after
//! its flags, and says so in its header's format word, which every page before it left zero
//! ([O203](../../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)).
//! A slot of such a page whose chain was not counted holds `u32::MAX` there. Only a sorted partition's
//! chain is counted, and only once its map's gate allows, so a page of an unsorted table's map, or of
//! one written before the wire that counts them, is the bytes it always was. A build before O203 never
//! reads the format word and would stride a counted page's slots wrong, so no cluster writes one until
//! the wire that counts them is activated; a page naming a format past this build's is refused.
//!
//! ```text
//! counted  [key u64][offset u64][archive u32][size u32][first fragment u16][fragments u8][flags u8][rows u32]
//! ```

use gxhash::GxHasher;
use std::collections::HashMap;
use std::hash::Hasher;
use uuid::Uuid;

use crate::server::errors::ShoalError;
use crate::server::ServerError;

use super::super::map::{ArchiveEntry, ChainEntry, ARCHIVE_RECORD_ALIGN, RECORD_PREFIX_LEN};

/// The size of one page of a run, which is one direct read
pub const PAGE_SIZE: usize = 4096;

/// The length of a page's header: its checksum, its entry and fragment counts, and its format word
const HEADER_LEN: usize = 16;

/// The length of one entry's slot in a page that names no partition's live rows
const ENTRY_LEN: usize = 28;

/// The length of one entry's slot in a page that names some partition's live rows: a plain slot, then
/// its rows (O203)
const COUNTED_ENTRY_LEN: usize = 32;

/// Where a counted page's slot holds its chain's live rows
const ROWS_AT: usize = ENTRY_LEN;

/// A page's format word when its slots are plain, as every page before O203 left it
const FORMAT_PLAIN: u32 = 0;

/// A page's format word when its slots are counted ones (O203)
const FORMAT_COUNTED: u32 = 1;

/// A counted page's rows for a slot whose chain was not counted, which reads back as none
const NOT_COUNTED: u32 = u32::MAX;

/// The length of one fragment
const FRAGMENT_LEN: usize = 16;

/// The flag an entry carries when the partition it names was removed
const REMOVED: u8 = 1;

/// How far up an entry's flags its count of pieces sits: the seven bits above `REMOVED`
const PIECES_SHIFT: u32 = 1;

/// The most pieces an entry's flags can count
const MAX_PIECES: usize = (u8::MAX >> PIECES_SHIFT) as usize;

/// The bit of an entry's first fragment that says its last later record is its fields record (F155)
const FIELDS_BIT: u16 = 1 << 15;

/// The bit of an entry's first fragment that says its pieces are packed in runs (O164)
const PACKED_BIT: u16 = 1 << 14;

/// The cells an empty page has for one entry's later records, each a fragment's length
const PAGE_CELLS: usize = (PAGE_SIZE - HEADER_LEN - ENTRY_LEN) / FRAGMENT_LEN;

/// How many records' sizes one cell of a packed run holds
const SIZES_A_CELL: usize = FRAGMENT_LEN / 4;

/// The fragments a chain of the most records a merge writes keeps room for: the default chain's
/// (`fragment_max_chain`), so a large partition still takes fragments over it (F61)
const PACKED_FRAGMENT_ROOM: usize = 16;

/// The most pieces a merge cuts a partition into once its pieces are packed: one run's head and
/// sizes in every cell its fragments' room leaves (O164)
pub const MAX_PACKED_PIECES: usize = (PAGE_CELLS - 1 - PACKED_FRAGMENT_ROOM) * SIZES_A_CELL;

// a page's later records, every slot of it a fragment's, never reach either bit
const _: () = assert!((PAGE_SIZE - HEADER_LEN) / FRAGMENT_LEN < PACKED_BIT as usize);

// a base and the most pieces a slot counts one a cell are the most records a merge writes a
// partition in until its pieces are packed
const _: () = assert!(MAX_PIECES + 1 == super::super::map::UNPACKED_BASE_RECORDS);

// and a base and the most packed pieces with room for the default fragments are the most it writes
const _: () = assert!(MAX_PACKED_PIECES + 1 == super::super::map::MAX_BASE_RECORDS);

// a packed record's size is a u32, as every slot's is
const _: () = assert!(SIZES_A_CELL * 4 == FRAGMENT_LEN);

// a counted slot leaves a lone chain the cells a plain one does, so every chain that fits a page fits a
// counted one (O203)
const _: () = assert!((PAGE_SIZE - HEADER_LEN - COUNTED_ENTRY_LEN) / FRAGMENT_LEN == PAGE_CELLS);

// and its rows follow a plain slot's bytes
const _: () = assert!(ROWS_AT + 4 == COUNTED_ENTRY_LEN);

/// The length of a page's slots
///
/// # Arguments
///
/// * `counted` - Whether the page names any partition's live rows
const fn slot_len(counted: bool) -> usize {
    // four bytes more a slot once any of them names its rows
    if counted {
        COUNTED_ENTRY_LEN
    } else {
        ENTRY_LEN
    }
}

/// Where `write_record` writes the record after one, written right after it in the same archive
///
/// Its prefix starts at the next record boundary past the record's payload, and its payload after
/// its prefix ([Resolved #228](../../../../../../../docs/src/appendix/resolved/aligned-records.md)). A
/// packed run's records after its first are found by this alone, so it is the page format's as much
/// as the archive's: an archive that laid its records out otherwise would read its packed chains
/// wrong, which is why the encoder checks every record against it.
///
/// # Arguments
///
/// * `offset` - Where the record's payload starts
/// * `size` - Its payload's length
#[must_use]
pub fn next_offset(offset: u64, size: usize) -> u64 {
    // the end of its payload, up to a boundary, then the next record's prefix; an offset this
    // overflows names no record, and its read is refused
    offset
        .checked_add(size as u64)
        .and_then(|end| end.checked_next_multiple_of(ARCHIVE_RECORD_ALIGN))
        .and_then(|boundary| boundary.checked_add(RECORD_PREFIX_LEN))
        .unwrap_or(u64::MAX)
}

/// A chain's pieces cut into runs, each of one archive and every record after its first lying
/// where [`next_offset`] says
///
/// Returns each run's first piece and its length, in order.
///
/// # Arguments
///
/// * `pieces` - The pieces, in sort order
fn packed_runs(pieces: &[ArchiveEntry]) -> Vec<(usize, usize)> {
    let mut runs: Vec<(usize, usize)> = Vec::new();
    for (index, piece) in pieces.iter().enumerate() {
        // a piece right after the last of the run before it, in its archive, extends that run
        if let Some((start, len)) = runs.last_mut() {
            let last = &pieces[*start + *len - 1];
            if last.archive == piece.archive && next_offset(last.offset, last.size) == piece.offset {
                *len += 1;
                continue;
            }
        }
        // anything else starts a run of its own
        runs.push((index, 1));
    }
    runs
}

/// The cells a set of runs takes: a head each, and their sizes four a cell
///
/// # Arguments
///
/// * `runs` - Each run's first piece and length
fn run_cells(runs: &[(usize, usize)]) -> usize {
    runs.iter().map(|(_, len)| 1 + len.div_ceil(SIZES_A_CELL)).sum()
}

/// How a chain's later records lie in a page
#[derive(Debug, PartialEq, Eq)]
enum Layout {
    /// Every later record a cell, as every page before O164 laid them
    Explicit,
    /// Its pieces packed in these runs, each its first piece and length, then its fragments and
    /// fields record a cell each
    Packed(Vec<(usize, usize)>),
}

/// How a chain of these pieces, fragments and fields record lies in a page, with the cells it takes
/// after its slot, or `None` if no page can hold it
///
/// Its pieces are named a cell each where a slot can count them and a page holds them; otherwise
/// they are packed, if their runs fit ([O164](../../../../../../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)).
///
/// # Arguments
///
/// * `pieces` - Its pieces
/// * `fragments` - How many fragments lie over them
/// * `fields` - Whether it has a fields record
fn layout_of(pieces: &[ArchiveEntry], fragments: usize, fields: bool) -> Option<(Layout, usize)> {
    // the records after the base other than its pieces, a cell each in either layout
    let others = fragments.saturating_add(usize::from(fields));
    // a cell a piece, while its flags can count them and the page and its count byte hold them
    let explicit = pieces.len().saturating_add(others);
    if pieces.len() <= MAX_PIECES && explicit <= usize::from(u8::MAX) && explicit <= PAGE_CELLS {
        return Some((Layout::Explicit, explicit));
    }
    // otherwise packed, while its flags can count its runs and the page holds them
    if pieces.is_empty() {
        return None;
    }
    let runs = packed_runs(pieces);
    let cells = run_cells(&runs).saturating_add(others);
    (runs.len() <= MAX_PIECES && cells <= usize::from(u8::MAX) && cells <= PAGE_CELLS)
        .then_some((Layout::Packed(runs), cells))
}

/// Whether a chain of a base, its pieces, its fragments and perhaps a fields record fits one page,
/// which every chain has to
///
/// Its count of cells after its base is one byte and all of it has to fit an empty page, a piece a
/// cell while its flags' seven bits count them ([F133](../../../../../../../docs/src/features/bounded-records.md))
/// and its pieces packed in runs past that ([O164](../../../../../../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)).
///
/// # Arguments
///
/// * `pieces` - The pieces its base continues in
/// * `fragments` - How many fragments lie over them
/// * `fields` - Whether it has a fields record
#[must_use]
pub fn chain_fits(pieces: &[ArchiveEntry], fragments: usize, fields: bool) -> bool {
    layout_of(pieces, fragments, fields).is_some()
}

/// What the index holds for a partition: where its records are, or that it was removed
///
/// A removal is held as itself until a merge reaches the oldest run, so a newer run or the delta
/// can shadow an entry an older run still holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// The partition's base record and the fragments written over it
    Set(ChainEntry),
    /// The partition has no records any more
    Removed,
}

impl Change {
    /// The cells this change takes in a page after its slot
    #[must_use]
    fn cells(&self) -> usize {
        match self {
            // the cells its layout takes, or a cell a record for a chain no page holds, which
            // `fits_alone` refuses before anything is pushed
            Change::Set(chain) => layout_of(&chain.pieces, chain.fragments.len(), chain.fields.is_some())
                .map_or_else(
                    || chain.pieces.len() + chain.fragments.len() + usize::from(chain.fields.is_some()),
                    |(_, cells)| cells,
                ),
            // a removal is its slot alone
            Change::Removed => 0,
        }
    }

    /// Whether this change names its partition's live rows, which lays its page's slots out counted (O203)
    #[must_use]
    fn counted(&self) -> bool {
        // a chain whose writer counted its rows
        matches!(self, Change::Set(chain) if chain.rows.is_some())
    }

    /// The chain this change sets, if it sets one
    #[must_use]
    pub fn chain(&self) -> Option<&ChainEntry> {
        match self {
            Change::Set(chain) => Some(chain),
            Change::Removed => None,
        }
    }

    /// The chain this change sets, taken, if it sets one
    #[must_use]
    pub fn into_chain(self) -> Option<ChainEntry> {
        match self {
            Change::Set(chain) => Some(chain),
            Change::Removed => None,
        }
    }
}

/// The archives a run's entries name, each by a number of the run's own
#[derive(Debug, Default)]
pub struct ArchiveTable {
    /// Each archive, by its number
    pub ids: Vec<Uuid>,
    /// Each archive's number
    numbers: HashMap<Uuid, u32>,
}

impl ArchiveTable {
    /// An archive's number, adding it to the table if it has none
    ///
    /// # Arguments
    ///
    /// * `archive` - The archive
    pub fn number(&mut self, archive: Uuid) -> u32 {
        // an archive already numbered keeps its number
        if let Some(number) = self.numbers.get(&archive) {
            return *number;
        }
        // otherwise it takes the next one
        let number = u32::try_from(self.ids.len()).unwrap_or(u32::MAX);
        self.ids.push(archive);
        self.numbers.insert(archive, number);
        number
    }
}

/// The entries of one page while it is built, in key order
#[derive(Debug)]
pub struct PageBuilder {
    /// The entries, each pushed with a key above the last
    entries: Vec<(u64, Change)>,
    /// The cells their later records take after the slots
    cells: usize,
    /// Whether any of them names its partition's live rows, so every slot is a counted one (O203)
    counted: bool,
}

impl Default for PageBuilder {
    /// An empty page
    fn default() -> Self {
        PageBuilder {
            entries: Vec::with_capacity(PAGE_SIZE / ENTRY_LEN),
            cells: 0,
            counted: false,
        }
    }
}

impl PageBuilder {
    /// Whether nothing has been pushed
    #[cfg(test)]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The first key of the page
    #[must_use]
    pub fn first_key(&self) -> Option<u64> {
        self.entries.first().map(|(key, _)| *key)
    }

    /// Whether a change still fits in this page: its slot and cells beside every slot and cell pushed,
    /// each slot a counted one once any of them names its rows (O203)
    ///
    /// # Arguments
    ///
    /// * `change` - The change
    #[must_use]
    pub fn fits(&self, change: &Change) -> bool {
        // the page's slots as long as they would be with it among them
        let slots = (self.entries.len() + 1) * slot_len(self.counted || change.counted());
        HEADER_LEN + slots + (self.cells + change.cells()) * FRAGMENT_LEN <= PAGE_SIZE
    }

    /// Whether a change fits in a page at all
    ///
    /// # Arguments
    ///
    /// * `change` - The change
    #[must_use]
    pub fn fits_alone(change: &Change) -> bool {
        // a removal is a slot alone, and a chain has to fit as `chain_fits` says, its fields record
        // among its later records
        match change.chain() {
            Some(chain) => chain_fits(&chain.pieces, chain.fragments.len(), chain.fields.is_some()),
            None => HEADER_LEN + slot_len(change.counted()) <= PAGE_SIZE,
        }
    }

    /// Add an entry to this page, whose key is above every key pushed before it
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    /// * `change` - What the index holds for it
    pub fn push(&mut self, key: u64, change: Change) {
        debug_assert!(
            self.entries.last().is_none_or(|(last, _)| *last < key),
            "a page's keys are pushed in order"
        );
        self.cells += change.cells();
        self.counted |= change.counted();
        self.entries.push((key, change));
    }

    /// Lay this page out as the bytes written to disk, and empty it
    ///
    /// # Arguments
    ///
    /// * `archives` - The run's archive table, which every archive named here is added to
    pub fn encode(&mut self, archives: &mut ArchiveTable) -> Vec<u8> {
        // a whole page of zeros, so the padding is always the same bytes
        let mut page = vec![0u8; PAGE_SIZE];
        // its slots counted ones where any of them names its rows (O203)
        let counted = self.counted;
        let slot_len = slot_len(counted);
        // the slots come first and every fragment after the last of them
        let count = self.entries.len();
        let mut fragment_at = HEADER_LEN + count * slot_len;
        let mut fragments = 0usize;
        for (index, (key, change)) in self.entries.drain(..).enumerate() {
            let slot = HEADER_LEN + index * slot_len;
            page[slot..slot + 8].copy_from_slice(&key.to_le_bytes());
            match change {
                Change::Set(chain) => {
                    // the base record where the slot says, its archive by the run's number
                    page[slot + 8..slot + 16].copy_from_slice(&chain.base.offset.to_le_bytes());
                    page[slot + 16..slot + 20]
                        .copy_from_slice(&archives.number(chain.base.archive).to_le_bytes());
                    page[slot + 20..slot + 24]
                        .copy_from_slice(&saturate(chain.base.size).to_le_bytes());
                    // how its later records lie: a page that pushed it holds it, so it has a layout
                    let (layout, cells) =
                        layout_of(&chain.pieces, chain.fragments.len(), chain.fields.is_some())
                            .unwrap_or((Layout::Explicit, chain.pieces.len() + chain.fragments.len()));
                    // where its later records start among the page's, how many cells they take, and
                    // how many of them are pieces, or how many runs its packed pieces are in (F133,
                    // O164), the top bit of the first saying the last of them is its fields record
                    // (F155) and the one below it that its pieces are packed
                    let first = u16::try_from(fragments).unwrap_or(u16::MAX);
                    debug_assert!(first < PACKED_BIT, "a page's later records never reach the packed bit");
                    let mut marked = if chain.fields.is_some() { first | FIELDS_BIT } else { first };
                    let pieces_counted = match &layout {
                        Layout::Explicit => chain.pieces.len().min(MAX_PIECES),
                        Layout::Packed(runs) => {
                            marked |= PACKED_BIT;
                            runs.len().min(MAX_PIECES)
                        }
                    };
                    page[slot + 24..slot + 26].copy_from_slice(&marked.to_le_bytes());
                    page[slot + 26] = u8::try_from(cells).unwrap_or(u8::MAX);
                    page[slot + 27] = u8::try_from(pieces_counted).unwrap_or(0) << PIECES_SHIFT;
                    // and in a counted page its live rows, or that nothing counted them (O203)
                    if counted {
                        let rows = chain.rows.unwrap_or(NOT_COUNTED);
                        page[slot + ROWS_AT..slot + COUNTED_ENTRY_LEN].copy_from_slice(&rows.to_le_bytes());
                    }
                    // its pieces in sort order, a cell each or packed in their runs
                    match &layout {
                        Layout::Explicit => {
                            for piece in &chain.pieces {
                                put_cell(&mut page[fragment_at..], piece.offset, archives.number(piece.archive), piece.size);
                                fragment_at += FRAGMENT_LEN;
                                fragments += 1;
                            }
                        }
                        Layout::Packed(runs) => {
                            for (start, len) in runs {
                                // a run's head names its first record, its archive by the run's
                                // number, and how many records it holds
                                let head = &chain.pieces[*start];
                                put_cell(&mut page[fragment_at..], head.offset, archives.number(head.archive), *len);
                                fragment_at += FRAGMENT_LEN;
                                fragments += 1;
                                // then every record's size, four a cell, the last's unused ones zero
                                for sizes in chain.pieces[*start..*start + *len].chunks(SIZES_A_CELL) {
                                    for (at, piece) in sizes.iter().enumerate() {
                                        page[fragment_at + at * 4..fragment_at + at * 4 + 4]
                                            .copy_from_slice(&saturate(piece.size).to_le_bytes());
                                    }
                                    fragment_at += FRAGMENT_LEN;
                                    fragments += 1;
                                }
                            }
                        }
                    }
                    // then each fragment oldest first, then its fields record, a cell each
                    for record in chain.fragments.iter().chain(chain.fields.iter()) {
                        put_cell(&mut page[fragment_at..], record.offset, archives.number(record.archive), record.size);
                        fragment_at += FRAGMENT_LEN;
                        fragments += 1;
                    }
                }
                // a removal is its key and its flag
                Change::Removed => page[slot + 27] = REMOVED,
            }
        }
        // the counts and the format, then the checksum over everything after it
        page[8..10].copy_from_slice(&u16::try_from(count).unwrap_or(u16::MAX).to_le_bytes());
        page[10..12].copy_from_slice(&u16::try_from(fragments).unwrap_or(u16::MAX).to_le_bytes());
        let format = if counted { FORMAT_COUNTED } else { FORMAT_PLAIN };
        page[12..16].copy_from_slice(&format.to_le_bytes());
        let checksum = page_checksum(&page);
        page[..8].copy_from_slice(&checksum.to_le_bytes());
        self.cells = 0;
        self.counted = false;
        page
    }
}

/// Lay one record out in the cell a slice starts at: its offset, its archive's number and its size
///
/// A packed run's head is laid out the same way, its count of records where a record's size is.
///
/// # Arguments
///
/// * `cell` - The page from the cell on
/// * `offset` - The record's offset
/// * `archive` - Its archive's number in the run's table
/// * `size` - Its size, or a run's count of records
fn put_cell(cell: &mut [u8], offset: u64, archive: u32, size: usize) {
    // the three fields in the order every cell holds them
    cell[..8].copy_from_slice(&offset.to_le_bytes());
    cell[8..12].copy_from_slice(&archive.to_le_bytes());
    cell[12..16].copy_from_slice(&saturate(size).to_le_bytes());
}

/// A record's size as a slot holds it
///
/// rkyv's relative pointers bound a record below 4 GiB, so this never saturates; if it did, the
/// read would come back short and be refused as a torn record
/// ([O83](../../../../../../../docs/src/appendix/optimizations.md#o83-the-partition-index-held-forty-eight-bytes-a-partition)).
///
/// # Arguments
///
/// * `size` - The record's payload length
fn saturate(size: usize) -> u32 {
    u32::try_from(size).unwrap_or(u32::MAX)
}

/// The checksum a page carries over everything after it
///
/// # Arguments
///
/// * `page` - The whole page
fn page_checksum(page: &[u8]) -> u64 {
    // seeded like every other checksum on disk
    let mut hasher = GxHasher::default();
    hasher.write(&page[8..]);
    hasher.finish()
}

/// The length of a page's slots as its format word names them, or none for a format this build does not
/// know (O203)
///
/// # Arguments
///
/// * `page` - The whole page
fn slots_of(page: &[u8]) -> Option<usize> {
    // the word every page before O203 left zero
    match u32::from_le_bytes(read4(&page[12..16])) {
        FORMAT_PLAIN => Some(ENTRY_LEN),
        FORMAT_COUNTED => Some(COUNTED_ENTRY_LEN),
        _ => None,
    }
}

/// A page as it was read, checked against its checksum
#[derive(Debug, Clone, Copy)]
pub struct PageView<'a> {
    /// The page's bytes
    bytes: &'a [u8],
    /// How many entries it holds
    count: usize,
    /// The length of its slots, a counted page's longer (O203)
    slot: usize,
}

impl<'a> PageView<'a> {
    /// Check a page's bytes and read its counts
    ///
    /// A page that does not hash to its checksum, names a format this build does not know, or whose
    /// counts run past its end, is the map's corruption: the same error a whole map that failed its hash
    /// was before the map was paged.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The page's bytes, a whole page
    pub fn parse(bytes: &'a [u8]) -> Result<Self, ServerError> {
        // a short page is a torn one
        if bytes.len() < PAGE_SIZE {
            return Err(ServerError::Shoal(ShoalError::TruncatedIntentLog));
        }
        let bytes = &bytes[..PAGE_SIZE];
        // the checksum covers everything after it
        let expected = u64::from_le_bytes(bytes[..8].try_into()?);
        let found = page_checksum(bytes);
        if expected != found {
            return Err(ServerError::Shoal(ShoalError::MapCorruption {
                found,
                expected,
            }));
        }
        // its slots as long as its format says, a format past this build's never read (O203)
        let Some(slot) = slots_of(bytes) else {
            return Err(ServerError::Shoal(ShoalError::MapCorruption {
                found,
                expected,
            }));
        };
        // and the counts have to fit inside the page
        let count = usize::from(u16::from_le_bytes([bytes[8], bytes[9]]));
        let fragments = usize::from(u16::from_le_bytes([bytes[10], bytes[11]]));
        if HEADER_LEN + count * slot + fragments * FRAGMENT_LEN > PAGE_SIZE {
            return Err(ServerError::Shoal(ShoalError::MapCorruption {
                found,
                expected,
            }));
        }
        Ok(PageView { bytes, count, slot })
    }

    /// How many entries this page holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.count
    }

    /// The key of one entry
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below `len`
    #[must_use]
    pub fn key(&self, index: usize) -> u64 {
        let slot = HEADER_LEN + index * self.slot;
        u64::from_le_bytes(read8(&self.bytes[slot..slot + 8]))
    }

    /// The first entry whose key is at least a key, or `len` if none is
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn lower_bound(&self, key: u64) -> usize {
        // a binary search of the slots, which are in key order
        let (mut low, mut high) = (0, self.count);
        while low < high {
            let mid = (low + high) / 2;
            if self.key(mid) < key {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        low
    }

    /// The entry holding a key, if this page holds it
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn find(&self, key: u64) -> Option<usize> {
        let at = self.lower_bound(key);
        (at < self.count && self.key(at) == key).then_some(at)
    }

    /// What one entry holds, its archives named through the run's table
    ///
    /// # Arguments
    ///
    /// * `index` - The entry, below `len`
    /// * `archives` - The run's archive table
    #[must_use]
    pub fn change(&self, index: usize, archives: &[Uuid]) -> Change {
        let slot = HEADER_LEN + index * self.slot;
        let key = self.key(index);
        // a removal is its key and its flag
        if self.bytes[slot + 27] & REMOVED != 0 {
            return Change::Removed;
        }
        // an archive number the table does not hold names no archive, and its read is refused
        let archive = |number: u32| archives.get(number as usize).copied().unwrap_or_default();
        let base = ArchiveEntry {
            key,
            offset: u64::from_le_bytes(read8(&self.bytes[slot + 8..slot + 16])),
            archive: archive(u32::from_le_bytes(read4(&self.bytes[slot + 16..slot + 20]))),
            size: u32::from_le_bytes(read4(&self.bytes[slot + 20..slot + 24])) as usize,
        };
        // and each record after it, from where the slot says they start: its pieces first, a cell
        // each as many as its flags count or packed in as many runs as they count (O164), then its
        // fragments, then its fields record when the first's top bit says it has one (F155)
        let raw = u16::from_le_bytes([self.bytes[slot + 24], self.bytes[slot + 25]]);
        let first = usize::from(raw & !(FIELDS_BIT | PACKED_BIT));
        let start = HEADER_LEN + self.count * self.slot + first * FRAGMENT_LEN;
        // its cells, never past the page's end, so no read of them passes it
        let count = usize::from(self.bytes[slot + 26]).min(PAGE_SIZE.saturating_sub(start) / FRAGMENT_LEN);
        let has_fields = raw & FIELDS_BIT != 0 && count > 0;
        let folded = count - usize::from(has_fields);
        let counted = usize::from(self.bytes[slot + 27] >> PIECES_SHIFT);
        // one later record where its cell lies
        let later = |at: usize| {
            let fragment = start + at * FRAGMENT_LEN;
            ArchiveEntry {
                key,
                offset: u64::from_le_bytes(read8(&self.bytes[fragment..fragment + 8])),
                archive: archive(u32::from_le_bytes(read4(&self.bytes[fragment + 8..fragment + 12]))),
                size: u32::from_le_bytes(read4(&self.bytes[fragment + 12..fragment + 16])) as usize,
            }
        };
        // its pieces, and the cells they took
        let (pieces, taken) = if raw & PACKED_BIT == 0 {
            let pieces = counted.min(folded);
            ((0..pieces).map(later).collect(), pieces)
        } else {
            let mut pieces = Vec::new();
            let mut at = 0;
            for _ in 0..counted {
                // a run's head names its first record, its archive and how many records it holds
                let head = later(at);
                let records = head.size;
                let size_cells = records.div_ceil(SIZES_A_CELL);
                // a run its slot does not hold names nothing, and neither does any after it
                if at + 1 + size_cells > folded {
                    at = folded;
                    break;
                }
                // every record after its first where `write_record` lays it after the one before
                let sizes = start + (at + 1) * FRAGMENT_LEN;
                let mut offset = head.offset;
                pieces.reserve(records);
                for record in 0..records {
                    let size = u32::from_le_bytes(read4(&self.bytes[sizes + record * 4..sizes + record * 4 + 4]));
                    let size = size as usize;
                    pieces.push(ArchiveEntry {
                        key,
                        offset,
                        archive: head.archive,
                        size,
                    });
                    offset = next_offset(offset, size);
                }
                at += 1 + size_cells;
            }
            (pieces, at)
        };
        // then the fragments a fold takes after them, collected without an allocation when there
        // are none, and the fields record
        let fragments: Vec<ArchiveEntry> = (taken..folded).map(later).collect();
        let fields = has_fields.then(|| later(folded));
        // and its live rows, where its page is a counted one and its writer counted them (O203)
        let rows = (self.slot == COUNTED_ENTRY_LEN)
            .then(|| u32::from_le_bytes(read4(&self.bytes[slot + ROWS_AT..slot + COUNTED_ENTRY_LEN])))
            .filter(|rows| *rows != NOT_COUNTED);
        Change::Set(ChainEntry {
            base,
            pieces,
            fragments,
            fields,
            rows,
        })
    }
}

/// Eight bytes as an array, from a slice that is eight bytes long
///
/// # Arguments
///
/// * `bytes` - The slice
fn read8(bytes: &[u8]) -> [u8; 8] {
    let mut out = [0u8; 8];
    out.copy_from_slice(bytes);
    out
}

/// Four bytes as an array, from a slice that is four bytes long
///
/// # Arguments
///
/// * `bytes` - The slice
fn read4(bytes: &[u8]) -> [u8; 4] {
    let mut out = [0u8; 4];
    out.copy_from_slice(bytes);
    out
}

/// A page read and checked, owned, as the cache holds it
#[derive(Debug)]
pub struct Page {
    /// The page's bytes, a whole page
    bytes: Box<[u8]>,
}

impl Page {
    /// Check a page and keep a copy of it
    ///
    /// # Arguments
    ///
    /// * `bytes` - The page's bytes
    pub fn new(bytes: &[u8]) -> Result<Self, ServerError> {
        // checked before it is kept, so a cached page is always a good one
        PageView::parse(bytes)?;
        Ok(Page {
            bytes: bytes[..PAGE_SIZE].into(),
        })
    }

    /// The page, to search
    #[must_use]
    pub fn view(&self) -> PageView<'_> {
        // checked when it was kept, so its counts are known to fit and its format to be known
        let count = usize::from(u16::from_le_bytes([self.bytes[8], self.bytes[9]]));
        let slot = slots_of(&self.bytes).unwrap_or(ENTRY_LEN);
        PageView {
            bytes: &self.bytes,
            count,
            slot,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ArchiveTable, Change, Page, PageBuilder, PageView, PAGE_SIZE};
    use crate::server::tables::storage::fs::map::{ArchiveEntry, ChainEntry};
    use uuid::Uuid;

    /// A page round-trips its entries: whole records, chains of fragments, and removals
    #[test]
    fn a_page_round_trips_chains_and_removals() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let at = |key: u64, archive: Uuid, offset: u64, size: usize| ArchiveEntry {
            key,
            archive,
            offset,
            size,
        };
        let changes = vec![
            (
                3,
                Change::Set(ChainEntry {
                    base: at(3, a, 16, 700),
                    pieces: vec![],
                    fragments: vec![],
                    fields: None,
                    rows: None,
                }),
            ),
            (9, Change::Removed),
            (
                12,
                Change::Set(ChainEntry {
                    base: at(12, b, 4096, 9000),
                    pieces: vec![],
                    fragments: vec![at(12, a, 800, 40), at(12, b, 99_999, 41)],
                    fields: None,
                    rows: None,
                }),
            ),
            // a partition in pieces, and one in pieces with fragments over them (F133)
            (
                13,
                Change::Set(ChainEntry {
                    base: at(13, a, 20_000, 1 << 20),
                    pieces: vec![at(13, a, 1_068_592, 1 << 20), at(13, b, 16, 512)],
                    fragments: vec![],
                    fields: None,
                    rows: None,
                }),
            ),
            (
                14,
                Change::Set(ChainEntry {
                    base: at(14, b, 3_000_000, 1 << 20),
                    pieces: vec![at(14, b, 4_048_592, 900_000)],
                    fragments: vec![at(14, a, 7, 33), at(14, a, 77, 34), at(14, b, 777, 35)],
                    fields: None,
                    rows: None,
                }),
            ),
            (
                u64::MAX,
                Change::Set(ChainEntry {
                    base: at(u64::MAX, a, 1, 2),
                    pieces: vec![],
                    fragments: vec![],
                    fields: None,
                    rows: None,
                }),
            ),
        ];
        let mut builder = PageBuilder::default();
        for (key, change) in &changes {
            assert!(builder.fits(change));
            builder.push(*key, change.clone());
        }
        let mut archives = ArchiveTable::default();
        let bytes = builder.encode(&mut archives);
        assert_eq!(bytes.len(), PAGE_SIZE);
        assert!(builder.is_empty(), "encoding empties the builder");
        // every entry reads back as it was pushed, found by its key
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        assert_eq!(view.len(), changes.len());
        for (key, change) in &changes {
            let index = view.find(*key).expect("a key the page holds");
            assert_eq!(&view.change(index, &archives.ids), change);
        }
        // and keys it does not hold are not found
        assert_eq!(view.find(4), None);
        assert_eq!(view.find(0), None);
        assert_eq!(view.lower_bound(10), 2);
        // a chain with no pieces leaves its flags as a page before pieces did, so every page
        // written before F133 reads as it was written
        let slot = |index: usize| 16 + index * 28;
        assert_eq!(bytes[slot(0) + 27], 0, "a whole record's flags are unchanged");
        assert_eq!(bytes[slot(2) + 27], 0, "a chain of fragments' flags are unchanged");
        assert_eq!(bytes[slot(3) + 27], 2 << 1, "a chain counts its pieces in its flags");
        assert_eq!(bytes[slot(1) + 27], 1, "a removal is its flag alone");
        // a flipped byte anywhere is refused
        let mut torn = bytes.clone();
        torn[2000] ^= 1;
        assert!(PageView::parse(&torn).is_err());
    }

    /// A page fills to its size and no further, and a chain too long for any page is told apart
    #[test]
    fn a_page_holds_what_fits() {
        let entry = Change::Set(ChainEntry {
            base: ArchiveEntry {
                key: 0,
                archive: Uuid::nil(),
                offset: 0,
                size: 1,
            },
            pieces: vec![],
            fragments: vec![],
            fields: None,
            rows: None,
        });
        let mut builder = PageBuilder::default();
        let mut key = 0;
        while builder.fits(&entry) {
            builder.push(key, entry.clone());
            key += 1;
        }
        // 4080 bytes of 28 byte slots
        assert_eq!(key, 145);
        let record = ArchiveEntry {
            key: 0,
            archive: Uuid::nil(),
            offset: 0,
            size: 1,
        };
        let chain = |pieces: usize, fragments: usize| {
            Change::Set(ChainEntry {
                base: record,
                pieces: vec![record; pieces],
                fragments: vec![record; fragments],
                fields: None,
                rows: None,
            })
        };
        assert!(!PageBuilder::fits_alone(&chain(0, 300)));
        assert!(PageBuilder::fits_alone(&entry));
        // a base continues in at most 127 pieces a cell each, which its flags count, with room for
        // fragments after them while the page holds the whole chain (F133); these pieces all lie at
        // one offset, so none is back to back with another and packing them makes a run of each,
        // two cells a piece, which holds no more (O164)
        assert!(PageBuilder::fits_alone(&chain(127, 16)));
        assert!(!PageBuilder::fits_alone(&chain(128, 0)));
        assert!(!PageBuilder::fits_alone(&chain(127, 127)));
        // a fields record is one more later record, counted as the fragments are (F155)
        let with_fields = |pieces: usize, fragments: usize| match chain(pieces, fragments) {
            Change::Set(held) => Change::Set(held.with_fields(Some(record))),
            Change::Removed => Change::Removed,
        };
        assert_eq!(with_fields(0, 0).cells(), entry.cells() + 1);
        assert!(PageBuilder::fits_alone(&with_fields(0, 0)));
        // a page holds 253 later records beside one slot: a fields record past them is refused
        assert!(PageBuilder::fits_alone(&chain(127, 126)));
        assert!(!PageBuilder::fits_alone(&with_fields(127, 126)));
    }

    /// A page holding a counted chain lays every slot out counted and names its format in its header, each
    /// chain's rows reading back and a chain beside them nothing counted reading back as none; the same
    /// chains uncounted make a plain page, a counted page fills at its longer slots, a counted chain that a
    /// plain page no longer holds once widened ends it, and a page naming a later format is refused
    /// ([O203](../../../../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    #[test]
    fn a_page_keeps_its_chains_rows_in_wide_slots() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let at = |key: u64, archive: Uuid, offset: u64, size: usize| ArchiveEntry {
            key,
            archive,
            offset,
            size,
        };
        // a whole record counted, a removal, fragments over a counted base, counted pieces, a record
        // nothing counted, an emptied count, and the largest count a slot names
        let changes = vec![
            (3, Change::Set(ChainEntry::single(at(3, a, 16, 700)).with_rows(Some(10)))),
            (9, Change::Removed),
            (
                12,
                Change::Set(ChainEntry {
                    base: at(12, b, 4096, 9000),
                    pieces: vec![],
                    fragments: vec![at(12, a, 800, 40), at(12, b, 99_999, 41)],
                    fields: None,
                    rows: Some(7),
                }),
            ),
            (
                13,
                Change::Set(ChainEntry {
                    base: at(13, a, 20_000, 1 << 20),
                    pieces: vec![at(13, a, 1_068_592, 1 << 20), at(13, b, 16, 512)],
                    fragments: vec![],
                    fields: None,
                    rows: Some(4_000),
                }),
            ),
            (14, Change::Set(ChainEntry::single(at(14, b, 3_000_000, 50)))),
            (15, Change::Set(ChainEntry::single(at(15, b, 4_000_000, 60)).with_rows(Some(0)))),
            (
                u64::MAX,
                Change::Set(ChainEntry::single(at(u64::MAX, a, 1, 2)).with_rows(Some(u32::MAX - 1))),
            ),
        ];
        let mut builder = PageBuilder::default();
        for (key, change) in &changes {
            assert!(builder.fits(change));
            builder.push(*key, change.clone());
        }
        let mut archives = ArchiveTable::default();
        let bytes = builder.encode(&mut archives);
        // every entry reads back as it was pushed, its rows with it
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        assert_eq!(view.len(), changes.len());
        for (key, change) in &changes {
            let index = view.find(*key).expect("a key the page holds");
            assert_eq!(&view.change(index, &archives.ids), change);
        }
        assert_eq!(view.lower_bound(10), 2);
        // its format word names its counted slots, each 32 bytes, its rows after a plain slot's bytes
        assert_eq!(bytes[12..16], 1u32.to_le_bytes(), "a counted page names its format");
        let slot = |index: usize| 16 + index * 32;
        let rows = |index: usize| u32::from_le_bytes(bytes[slot(index) + 28..slot(index) + 32].try_into().unwrap());
        assert_eq!((rows(0), rows(2), rows(3), rows(5)), (10, 7, 4_000, 0));
        assert_eq!(rows(4), u32::MAX, "a chain nothing counted holds none");
        assert_eq!(bytes[slot(1) + 27], 1, "a removal is its flag alone");
        assert_eq!(bytes[slot(3) + 27], 2 << 1, "a chain counts its pieces in its flags");
        // the same chains with nothing counted make a plain page, its slots 28 bytes and its word zero
        let mut builder = PageBuilder::default();
        for (key, change) in &changes {
            let plain = match change {
                Change::Set(chain) => Change::Set(chain.clone().with_rows(None)),
                Change::Removed => Change::Removed,
            };
            builder.push(*key, plain);
        }
        let plain = builder.encode(&mut ArchiveTable::default());
        assert_eq!(plain[12..16], [0; 4], "a page that counts nothing is a plain one");
        assert_eq!(plain[16 + 28 + 27], 1, "a plain page's slots are 28 bytes");
        let view = PageView::parse(&plain).expect("a good page");
        assert!(changes.iter().all(|(key, _)| view.find(*key).is_some()));
        // a page of counted whole records fills 4080 bytes of 32 byte slots
        let counted = Change::Set(ChainEntry::single(at(0, a, 0, 1)).with_rows(Some(1)));
        let uncounted = Change::Set(ChainEntry::single(at(0, a, 0, 1)));
        let mut builder = PageBuilder::default();
        let mut key = 0;
        while builder.fits(&counted) {
            builder.push(key, counted.clone());
            key += 1;
        }
        assert_eq!(key, 127);
        // a counted chain fits a plain page of 126 slots, the page then 127 counted ones, but not one of 127
        let mut builder = PageBuilder::default();
        for key in 0..126 {
            builder.push(key, uncounted.clone());
        }
        assert!(builder.fits(&counted));
        builder.push(126, uncounted.clone());
        assert!(builder.fits(&uncounted), "a plain page holds 145 slots");
        assert!(!builder.fits(&counted), "a counted chain that widens a full page ends it");
        // a chain any page holds fits alone counted, since its slot leaves the cells a plain one does
        let full = Change::Set(ChainEntry {
            base: at(0, a, 0, 1),
            pieces: vec![at(0, a, 0, 1); 127],
            fragments: vec![at(0, a, 0, 1); 126],
            fields: None,
            rows: Some(1),
        });
        assert!(PageBuilder::fits_alone(&full));
        let mut builder = PageBuilder::default();
        assert!(builder.fits(&full));
        builder.push(0, full.clone());
        let lone = builder.encode(&mut ArchiveTable::default());
        let view = PageView::parse(&lone).expect("a full counted page");
        assert_eq!(view.change(0, &[a]), full);
        // a page naming a format this build does not know is refused, its checksum good
        let mut later = bytes.clone();
        later[12..16].copy_from_slice(&2u32.to_le_bytes());
        let checksum = super::page_checksum(&later);
        later[..8].copy_from_slice(&checksum.to_le_bytes());
        assert!(PageView::parse(&later).is_err(), "a later format was read");
        assert!(Page::new(&later).is_err(), "a later format was kept");
    }

    /// A partition's fields record reads back as its fields record, beside a whole record and beside
    /// pieces and fragments, and a chain without one leaves its slot as every page before it did
    /// (F155)
    #[test]
    fn a_page_round_trips_fields_records() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let at = |key: u64, archive: Uuid, offset: u64, size: usize| ArchiveEntry {
            key,
            archive,
            offset,
            size,
        };
        let changes = vec![
            // a whole record and a fields record in another archive, the case a merge writes
            (5, Change::Set(ChainEntry::single(at(5, a, 16, 16_720)).with_fields(Some(at(5, b, 64, 336))))),
            // a whole record alone, between two that have one
            (6, Change::Set(ChainEntry::single(at(6, a, 17_000, 700)))),
            // and a chain of pieces and fragments with one, which no writer makes but the page keeps
            (
                7,
                Change::Set(
                    ChainEntry {
                        base: at(7, a, 20_000, 1 << 20),
                        pieces: vec![at(7, a, 1_068_592, 1 << 20)],
                        fragments: vec![at(7, b, 900, 41), at(7, b, 1_900, 42)],
                        fields: None,
                        rows: None,
                    }
                    .with_fields(Some(at(7, b, 5_000, 300))),
                ),
            ),
        ];
        let mut builder = PageBuilder::default();
        for (key, change) in &changes {
            assert!(builder.fits(change));
            builder.push(*key, change.clone());
        }
        let mut archives = ArchiveTable::default();
        let bytes = builder.encode(&mut archives);
        // every entry reads back as it was pushed
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        for (key, change) in &changes {
            let index = view.find(*key).expect("a key the page holds");
            assert_eq!(&view.change(index, &archives.ids), change);
        }
        // the bit is set only where a fields record lies, its count of later records counting it
        let slot = |index: usize| 16 + index * 28;
        let first = |index: usize| u16::from_le_bytes([bytes[slot(index) + 24], bytes[slot(index) + 25]]);
        assert_eq!(first(0), super::FIELDS_BIT, "a fields record is the first entry's only later record");
        assert_eq!(bytes[slot(0) + 26], 1);
        assert_eq!(first(1) & super::FIELDS_BIT, 0, "a record with no fields record sets no bit");
        assert_eq!(bytes[slot(1) + 26], 0);
        assert_eq!(first(2), super::FIELDS_BIT | 1, "the third entry's records start after the first's");
        assert_eq!(bytes[slot(2) + 26], 4);
        assert_eq!(bytes[slot(2) + 27], 1 << 1, "its pieces are counted as they were");
    }

    /// A page as a build before fields records encoded it reads back with none: its bytes, laid out
    /// by hand, are what that build wrote (F155)
    #[test]
    fn a_page_written_before_fields_records_reads_as_it_did() {
        let archive = Uuid::new_v4();
        let mut archives = ArchiveTable::default();
        let number = archives.number(archive);
        // one entry, key 9, a base at 32 of 400 bytes and one fragment at 4096 of 50
        let mut bytes = vec![0u8; PAGE_SIZE];
        bytes[8..10].copy_from_slice(&1u16.to_le_bytes());
        bytes[10..12].copy_from_slice(&1u16.to_le_bytes());
        let slot = 16;
        bytes[slot..slot + 8].copy_from_slice(&9u64.to_le_bytes());
        bytes[slot + 8..slot + 16].copy_from_slice(&32u64.to_le_bytes());
        bytes[slot + 16..slot + 20].copy_from_slice(&number.to_le_bytes());
        bytes[slot + 20..slot + 24].copy_from_slice(&400u32.to_le_bytes());
        bytes[slot + 24..slot + 26].copy_from_slice(&0u16.to_le_bytes());
        bytes[slot + 26] = 1;
        bytes[slot + 27] = 0;
        let fragment = 16 + 28;
        bytes[fragment..fragment + 8].copy_from_slice(&4096u64.to_le_bytes());
        bytes[fragment + 8..fragment + 12].copy_from_slice(&number.to_le_bytes());
        bytes[fragment + 12..fragment + 16].copy_from_slice(&50u32.to_le_bytes());
        let checksum = super::page_checksum(&bytes);
        bytes[..8].copy_from_slice(&checksum.to_le_bytes());
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        let at = |offset: u64, size: usize| ArchiveEntry {
            key: 9,
            archive,
            offset,
            size,
        };
        let expected = Change::Set(ChainEntry {
            base: at(32, 400),
            pieces: vec![],
            fragments: vec![at(4096, 50)],
            fields: None,
            rows: None,
        });
        assert_eq!(view.change(0, &archives.ids), expected);
        // and the same chain encoded today is the same bytes
        let mut builder = PageBuilder::default();
        builder.push(9, expected);
        let mut again = ArchiveTable::default();
        again.number(archive);
        assert_eq!(builder.encode(&mut again), bytes, "a chain with no fields record encodes as it always did");
    }

    /// The most pieces a page holds for one partition read back as pieces, and its fragments after
    /// them as fragments (F133)
    #[test]
    fn a_page_reads_back_a_bases_most_pieces() {
        let archive = Uuid::new_v4();
        let at = |offset: u64| ArchiveEntry {
            key: 7,
            archive,
            offset,
            size: 1 << 20,
        };
        let change = Change::Set(ChainEntry {
            base: at(16),
            pieces: (1..=127).map(|n| at(16 + n * (1 << 21))).collect(),
            fragments: (0..16).map(|n| at(1 << 40 | n)).collect(),
            fields: None,
            rows: None,
        });
        let mut builder = PageBuilder::default();
        assert!(builder.fits(&change));
        builder.push(7, change.clone());
        let mut archives = ArchiveTable::default();
        let bytes = builder.encode(&mut archives);
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        let index = view.find(7).expect("the key the page holds");
        assert_eq!(view.change(index, &archives.ids), change);
    }

    /// Records written back to back as `write_record` writes them, from a first payload offset on
    ///
    /// # Arguments
    ///
    /// * `key` - Their partition's key
    /// * `archive` - The archive they lie in
    /// * `offset` - The first one's payload offset
    /// * `sizes` - Each one's payload length, in order
    fn back_to_back(key: u64, archive: Uuid, offset: u64, sizes: &[usize]) -> Vec<ArchiveEntry> {
        let mut at = offset;
        sizes
            .iter()
            .map(|size| {
                // each where the one before it ended, at the next boundary past its prefix
                let entry = ArchiveEntry {
                    key,
                    archive,
                    offset: at,
                    size: *size,
                };
                at = super::next_offset(at, *size);
                entry
            })
            .collect()
    }

    /// Write one page of these changes and read each back by its key
    ///
    /// # Arguments
    ///
    /// * `changes` - The changes, in key order
    fn round_trip(changes: &[(u64, Change)]) -> (Vec<u8>, ArchiveTable) {
        let mut builder = PageBuilder::default();
        for (key, change) in changes {
            assert!(PageBuilder::fits_alone(change), "{key} fits a page");
            assert!(builder.fits(change), "{key} fits this page");
            builder.push(*key, change.clone());
        }
        let mut archives = ArchiveTable::default();
        let bytes = builder.encode(&mut archives);
        let page = Page::new(&bytes).expect("a good page");
        let view = page.view();
        for (key, change) in changes {
            let index = view.find(*key).expect("a key the page holds");
            assert_eq!(&view.change(index, &archives.ids), change, "{key} reads back as it was pushed");
        }
        (bytes, archives)
    }

    /// `write_record`'s layout is the one a packed run's offsets are found by: its payload past its
    /// prefix, the next record's prefix at the boundary past it (O164)
    #[test]
    fn a_runs_offsets_follow_write_records_layout() {
        use crate::server::tables::storage::fs::map::{record_footprint, ARCHIVE_RECORD_ALIGN, RECORD_PREFIX_LEN};
        // a payload on a boundary is followed by its footprint, an unaligned one at the boundary
        // past its end, and an offset that would overflow names nothing
        for size in [0usize, 1, 15, 16, 17, 1 << 20, (1 << 20) + 3] {
            assert_eq!(super::next_offset(32, size), 32 + record_footprint(size), "{size}");
        }
        assert_eq!(super::next_offset(33, 1), 48 + RECORD_PREFIX_LEN);
        assert_eq!(super::next_offset(u64::MAX - 4, 8), u64::MAX);
        assert_eq!(ARCHIVE_RECORD_ALIGN, 16, "a packed page's offsets are found at this alignment");
    }

    /// A chain a slot names a cell each is written as it always was, and one past it packs its
    /// pieces in runs that read back whole, beside fragments, a fields record and other entries
    /// (O164)
    #[test]
    fn a_chain_past_its_slot_packs_its_pieces_in_runs() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let record = |key: u64, archive: Uuid, offset: u64, size: usize| ArchiveEntry {
            key,
            archive,
            offset,
            size,
        };
        let slot = |index: usize| 16 + index * 28;
        // 127 pieces back to back still fit a cell each, and are never packed
        let sizes: Vec<usize> = (0..127).map(|n| 700_000 + n * 13).collect();
        let explicit = ChainEntry {
            base: record(2, a, 16, 1 << 20),
            pieces: back_to_back(2, a, super::next_offset(16, 1 << 20), &sizes),
            fragments: vec![],
            fields: None,
            rows: None,
        };
        let (bytes, _) = round_trip(&[(2, Change::Set(explicit))]);
        assert_eq!(u16::from_le_bytes([bytes[slot(0) + 24], bytes[slot(0) + 25]]), 0, "no packed bit");
        assert_eq!(bytes[slot(0) + 26], 127);
        assert_eq!(bytes[slot(0) + 27], 127 << 1, "127 pieces a cell each");
        // 200 pieces back to back in one archive, then 100 in another, 16 fragments and a fields
        // record: two runs, 2 heads and 50 and 25 cells of sizes, then 17 cells; beside a chain of
        // three pieces a cell each and a removal
        let first: Vec<usize> = (0..200).map(|n| 900_000 + n * 7).collect();
        let second: Vec<usize> = (0..100).map(|n| 1_000_000 - n * 5).collect();
        let mut pieces = back_to_back(3, a, super::next_offset(4096, 1 << 20), &first);
        pieces.extend(back_to_back(3, b, 64, &second));
        let packed = ChainEntry {
            base: record(3, a, 4096, 1 << 20),
            pieces,
            fragments: (0..16).map(|n| record(3, b, 1 << 40 | n, 40 + n as usize)).collect(),
            fields: Some(record(3, b, 1 << 41, 333)),
            rows: None,
        };
        let small = ChainEntry {
            base: record(1, b, 16, 1 << 20),
            pieces: back_to_back(1, b, super::next_offset(16, 1 << 20), &[10, 20, 30]),
            fragments: vec![record(1, a, 99, 5)],
            fields: None,
            rows: None,
        };
        let changes = vec![
            (1, Change::Set(small)),
            (3, Change::Set(packed.clone())),
            (4, Change::Removed),
        ];
        let (bytes, _) = round_trip(&changes);
        let first_of = |index: usize| u16::from_le_bytes([bytes[slot(index) + 24], bytes[slot(index) + 25]]);
        // the small chain is a cell a record, its flags counting its pieces, as it always was
        assert_eq!(first_of(0), 0);
        assert_eq!(bytes[slot(0) + 26], 4);
        assert_eq!(bytes[slot(0) + 27], 3 << 1);
        // the large one starts after its four cells, packed, its flags counting two runs
        assert_eq!(first_of(1), super::FIELDS_BIT | super::PACKED_BIT | 4);
        assert_eq!(bytes[slot(1) + 26], 2 + 50 + 25 + 16 + 1, "its cells: heads, sizes, fragments, fields");
        assert_eq!(bytes[slot(1) + 27], 2 << 1, "two runs");
        // the page's later records are every cell both took
        assert_eq!(u16::from_le_bytes([bytes[10], bytes[11]]), 4 + 94);
        // a run's head is its first record, its archive's number and its count of records
        let head = 16 + 3 * 28 + 4 * 16;
        assert_eq!(u64::from_le_bytes(bytes[head..head + 8].try_into().unwrap()), packed.pieces[0].offset);
        assert_eq!(u32::from_le_bytes(bytes[head + 12..head + 16].try_into().unwrap()), 200);
        // and its sizes four a cell after it
        assert_eq!(u32::from_le_bytes(bytes[head + 16..head + 20].try_into().unwrap()), 900_000);
        assert_eq!(u32::from_le_bytes(bytes[head + 28..head + 32].try_into().unwrap()), 900_021);
        // the second run's head after the first's fifty cells of sizes
        let second_head = head + 51 * 16;
        assert_eq!(u64::from_le_bytes(bytes[second_head..second_head + 8].try_into().unwrap()), 64);
        assert_eq!(u32::from_le_bytes(bytes[second_head + 12..second_head + 16].try_into().unwrap()), 100);
    }

    /// A piece that is not where the one before it ended starts a run of its own, and a chain of
    /// them reads back as it was; a page refuses a chain whose runs it cannot count (O164)
    #[test]
    fn a_run_breaks_where_a_piece_is_not_back_to_back() {
        let archive = Uuid::new_v4();
        let sizes: Vec<usize> = (0..200).map(|n| 500_000 + n).collect();
        let mut pieces = back_to_back(9, archive, 32, &sizes);
        // the 150th moved one boundary on, as though a record lay between: it and those after it are
        // a second run, laid where they now lie
        for piece in &mut pieces[150..] {
            piece.offset += 16;
        }
        let chain = ChainEntry {
            base: ArchiveEntry {
                key: 9,
                archive,
                offset: 16,
                size: 8,
            },
            pieces,
            fragments: vec![],
            fields: None,
            rows: None,
        };
        assert_eq!(super::packed_runs(&chain.pieces), vec![(0, 150), (150, 50)]);
        let (bytes, _) = round_trip(&[(9, Change::Set(chain))]);
        assert_eq!(bytes[16 + 27], 2 << 1, "two runs");
        assert_eq!(bytes[16 + 26], 2 + 38 + 13);
        // pieces in another archive each are runs of one, two cells a piece: 128 runs is past what
        // its flags count, however few cells they take
        let scattered: Vec<ArchiveEntry> = (0..128)
            .map(|n| ArchiveEntry {
                key: 9,
                archive: Uuid::from_u128(n + 1),
                offset: 16,
                size: 10,
            })
            .collect();
        assert!(!super::chain_fits(&scattered, 0, false));
        assert!(super::chain_fits(&scattered[..127], 0, false), "127 a cell each, as always");
        // and with one fragment more than a page holds beside 127 cells, packing them takes more
        assert!(!super::chain_fits(&scattered[..127], 127, false));
    }

    /// A page holds a base, the most pieces a merge cuts a partition into and the default chain of
    /// fragments over them, and no more; the most it ever cuts reads back whole (O164)
    #[test]
    fn a_page_holds_the_most_records_a_merge_writes_and_their_fragments() {
        use crate::server::tables::storage::fs::map::MAX_BASE_RECORDS;
        let archive = Uuid::new_v4();
        let pieces = |count: usize| back_to_back(5, archive, 4096, &vec![1 << 20; count]);
        let most = MAX_BASE_RECORDS - 1;
        // the most a merge writes takes sixteen fragments, and neither one more piece nor one more
        // fragment fits
        assert!(super::chain_fits(&pieces(most), 16, false));
        assert!(!super::chain_fits(&pieces(most + 1), 16, false));
        assert!(!super::chain_fits(&pieces(most), 17, false));
        // with no fragments a page holds a run of 1,008
        assert!(super::chain_fits(&pieces(1008), 0, false));
        assert!(!super::chain_fits(&pieces(1009), 0, false));
        // and the most a merge writes, with its fragments, reads back as it was
        let chain = ChainEntry {
            base: ArchiveEntry {
                key: 5,
                archive,
                offset: 16,
                size: 900,
            },
            pieces: pieces(most),
            fragments: (0..16)
                .map(|n| ArchiveEntry {
                    key: 5,
                    archive,
                    offset: 1 << 40 | n,
                    size: 77,
                })
                .collect(),
            fields: None,
            rows: None,
        };
        let change = Change::Set(chain);
        assert!(PAGE_SIZE - 16 - 28 - 16 * change.cells() < 16, "the chain leaves its page no cell");
        round_trip(&[(5, change)]);
    }
}
