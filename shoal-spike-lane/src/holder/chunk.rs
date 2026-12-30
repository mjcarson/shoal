//! A lane chunk: W19's format at the preferred geometry, made whole at its stripe's first apply
//!
//! [W19](../../../docs/src/future-work/volumes/lane-chunks.md#the-format) keeps a label for every
//! block beside it, so a holder can judge a write against what it already holds by labels alone.
//! The file is:
//!
//! | Blocks | Holds |
//! | --- | --- |
//! | 0 | the header: magic, format, unit, units, allocation count, volume, stripe, its own CRC |
//! | 1..3 | the entries, 24 bytes a block: its label and its unit's CRC-64/NVME, 170 to a block |
//! | 3.. | 256 units of 4 KiB, a 1 MiB stripe, a unit a block |
//!
//! A block never written has the entry `(0, 0)` and checksum zero, which is what zeros encode to, so
//! a chunk written ahead with zeros holds every block absent until it is laid. W19's summary of the
//! highest label, for listings, is not kept.
//!
//! **A chunk is made whole before it is named**, as F96 makes a fresh file and W19 asks so the
//! shared flush's condition holds: written as `<name>.new` with zeros and its header, synced by
//! itself, renamed, and its directory synced. An apply then only overwrites written extents. Its
//! entries are kept in memory, and only the applier changes them.

use std::cell::RefCell;
use std::path::Path;
use std::rc::Rc;

use glommio::io::DmaFile;

use super::io;
use crate::wire::{Label, BLOCK, BLOCKS, STRIPE_BYTES};

/// The magic a lane chunk's header opens with
pub const MAGIC: [u8; 8] = *b"X24LANE\0";

/// The lane chunk's format, named by its header
pub const FORMAT: u32 = 1;

/// The length of a block's entry: its label and its unit's checksum
pub const ENTRY_LEN: usize = 24;

/// The entries an entry block holds
pub const ENTRIES_PER_BLOCK: usize = BLOCK as usize / ENTRY_LEN;

/// The entry blocks a chunk of a stripe's blocks needs: two at 256 blocks
pub const ENTRY_BLOCKS: u64 = (BLOCKS as u64).div_ceil(ENTRIES_PER_BLOCK as u64);

/// Where the units start: after the header block and the entry blocks
pub const UNITS_AT: u64 = BLOCK * (1 + ENTRY_BLOCKS);

/// A chunk file's whole length
pub const CHUNK_LEN: u64 = UNITS_AT + STRIPE_BYTES;

/// A block's entry: the label of the write that laid it and its unit's checksum
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Entry {
    /// The label, `(0, 0)` for a block never written
    pub label: Label,
    /// The unit's CRC-64/NVME, zero for a block never written
    pub crc: u64,
}

/// What a chunk's header names
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkHeader {
    /// The volume
    pub volume: u64,
    /// The stripe in it
    pub stripe: u64,
    /// The allocation count of the write that made it, carried and not checked
    pub allocation: u32,
}

impl ChunkHeader {
    /// The header block's bytes
    ///
    /// | Bytes | Field |
    /// | --- | --- |
    /// | 0..8 | [`MAGIC`] |
    /// | 8..12 | [`FORMAT`] |
    /// | 12..16 | the unit, 4096 |
    /// | 16..20 | the units, 256 |
    /// | 20..24 | the allocation count |
    /// | 24..32 | the volume |
    /// | 32..40 | the stripe |
    /// | 40..48 | CRC-64/NVME of bytes 0..40 |
    ///
    /// # Arguments
    ///
    /// * `out` - The header block, a block long
    pub fn encode(&self, out: &mut [u8]) {
        debug_assert_eq!(out.len(), BLOCK as usize, "a header is a block");
        // zeros, then the identity and the geometry, then their checksum
        out.fill(0);
        out[0..8].copy_from_slice(&MAGIC);
        out[8..12].copy_from_slice(&FORMAT.to_le_bytes());
        out[12..16].copy_from_slice(&(BLOCK as u32).to_le_bytes());
        out[16..20].copy_from_slice(&BLOCKS.to_le_bytes());
        out[20..24].copy_from_slice(&self.allocation.to_le_bytes());
        out[24..32].copy_from_slice(&self.volume.to_le_bytes());
        out[32..40].copy_from_slice(&self.stripe.to_le_bytes());
        let crc = shoal::shared::checksum::crc64(&out[0..40]);
        out[40..48].copy_from_slice(&crc.to_le_bytes());
    }

    /// A header from its block, refusing one that is not this format or fails its checksum
    ///
    /// # Arguments
    ///
    /// * `bytes` - The header block
    ///
    /// # Errors
    ///
    /// When the block is short, its magic, format or geometry is another, or its checksum fails.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        // the whole fixed part, then each field checked against what this build writes
        if bytes.len() < 48 {
            return Err(format!("a header of {} bytes is short", bytes.len()));
        }
        let word = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight"));
        let half = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four"));
        if bytes[0..8] != MAGIC || half(8) != FORMAT {
            return Err("not a lane chunk of this format".to_string());
        }
        if half(12) != BLOCK as u32 || half(16) != BLOCKS {
            return Err(format!("a geometry of {} units of {}", half(16), half(12)));
        }
        if word(40) != shoal::shared::checksum::crc64(&bytes[0..40]) {
            return Err("a header that fails its checksum".to_string());
        }
        Ok(ChunkHeader {
            volume: word(24),
            stripe: word(32),
            allocation: half(20),
        })
    }
}

/// The entry block a stripe's block's entry is in, counted from the first entry block
///
/// # Arguments
///
/// * `block` - The block in the stripe
#[must_use]
pub fn entry_block_of(block: u32) -> usize {
    block as usize / ENTRIES_PER_BLOCK
}

/// Where an entry block is in the chunk's file
///
/// # Arguments
///
/// * `index` - The entry block, counted from the first
#[must_use]
pub fn entry_block_at(index: usize) -> u64 {
    BLOCK * (1 + index as u64)
}

/// Where a block's unit is in the chunk's file
///
/// # Arguments
///
/// * `block` - The block in the stripe
#[must_use]
pub fn unit_at(block: u32) -> u64 {
    UNITS_AT + u64::from(block) * BLOCK
}

/// Encode one entry block from every entry of a stripe
///
/// # Arguments
///
/// * `entries` - Every block's entry, a stripe's worth
/// * `index` - The entry block, counted from the first
/// * `out` - Its bytes, a block long
pub fn encode_entry_block(entries: &[Entry], index: usize, out: &mut [u8]) {
    debug_assert_eq!(out.len(), BLOCK as usize, "an entry block is a block");
    // zeros past the last entry, then each entry of this block's share in order
    out.fill(0);
    let first = index * ENTRIES_PER_BLOCK;
    let last = (first + ENTRIES_PER_BLOCK).min(entries.len());
    for (slot, entry) in entries[first..last].iter().enumerate() {
        let at = slot * ENTRY_LEN;
        out[at..at + Label::LEN].copy_from_slice(&entry.label.encode());
        out[at + Label::LEN..at + ENTRY_LEN].copy_from_slice(&entry.crc.to_le_bytes());
    }
}

/// Decode one entry block into its share of a stripe's entries
///
/// # Arguments
///
/// * `bytes` - The entry block
/// * `index` - The entry block, counted from the first
/// * `entries` - Every block's entry, a stripe's worth, this block's share overwritten
pub fn decode_entry_block(bytes: &[u8], index: usize, entries: &mut [Entry]) {
    // each entry of this block's share, a label and a checksum
    let first = index * ENTRIES_PER_BLOCK;
    let last = (first + ENTRIES_PER_BLOCK).min(entries.len());
    for (slot, entry) in entries[first..last].iter_mut().enumerate() {
        let at = slot * ENTRY_LEN;
        entry.label = Label::decode(bytes[at..at + Label::LEN].try_into().expect("sixteen"));
        entry.crc = u64::from_le_bytes(bytes[at + Label::LEN..at + ENTRY_LEN].try_into().expect("eight"));
    }
}

/// A chunk's file name, by its stripe
///
/// # Arguments
///
/// * `volume` - The volume
/// * `stripe` - The stripe in it
#[must_use]
pub fn chunk_name(volume: u64, stripe: u64) -> String {
    format!("v{volume:016x}-s{stripe:016x}")
}

/// A lane chunk the holder has made: its file, kept open, and its entries, which only the applier
/// changes
pub struct Chunk {
    /// The file, made whole and named
    pub file: Rc<DmaFile>,
    /// Every block's entry, as the file's entry blocks hold them once an apply round is synced
    pub entries: RefCell<Vec<Entry>>,
}

impl Chunk {
    /// Make a chunk whole and name it: zeros and its header as `<name>.new`, synced by itself,
    /// renamed, and the directory synced
    ///
    /// # Arguments
    ///
    /// * `dir` - The chunks' directory
    /// * `header` - What its header names
    ///
    /// # Errors
    ///
    /// When a file cannot be made, written, synced or renamed.
    pub async fn make(dir: &Path, header: ChunkHeader) -> std::io::Result<Chunk> {
        let name = chunk_name(header.volume, header.stripe);
        let staged = dir.join(format!("{name}.new"));
        // the whole length written with zeros, which are every block's absent entry and unit
        let file = io::open(&staged, true).await?;
        io::write_zeros(&file, CHUNK_LEN).await;
        // the header over the first block, once the zeros under it have landed
        let mut block = glommio::allocate_dma_buffer(BLOCK as usize);
        header.encode(block.as_bytes_mut());
        file.write_at(block, 0)
            .await
            .map_err(|error| io::failed("writing a chunk's header", error))?;
        // synced by itself, then named, then the name made durable
        file.fdatasync()
            .await
            .map_err(|error| io::failed("syncing a fresh chunk", error))?;
        file.rename(dir.join(&name))
            .await
            .map_err(|error| io::failed("naming a fresh chunk", error))?;
        io::sync_dir(dir).await?;
        Ok(Chunk {
            file: Rc::new(file),
            entries: RefCell::new(vec![Entry::default(); BLOCKS as usize]),
        })
    }

    /// A block's entry as the chunk holds it now
    ///
    /// # Arguments
    ///
    /// * `block` - The block in the stripe
    #[must_use]
    pub fn entry(&self, block: u32) -> Entry {
        self.entries.borrow()[block as usize]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The geometry is W19's: two entry blocks for 256 blocks, units from the fourth block
    #[test]
    fn the_geometry_is_w19s() {
        assert_eq!(ENTRIES_PER_BLOCK, 170);
        assert_eq!(ENTRY_BLOCKS, 2);
        assert_eq!(UNITS_AT, 3 * 4096);
        assert_eq!(CHUNK_LEN, 3 * 4096 + (1 << 20));
        assert_eq!(entry_block_of(169), 0);
        assert_eq!(entry_block_of(170), 1);
        assert_eq!(entry_block_of(255), 1);
        assert_eq!(entry_block_at(1), 2 * 4096);
        assert_eq!(unit_at(0), 3 * 4096);
        assert_eq!(unit_at(255), 3 * 4096 + 255 * 4096);
    }

    /// Entries encode to their places, decode back, and an absent block's entry is zeros
    #[test]
    fn chunk_entries_encode_to_their_places() {
        let mut entries = vec![Entry::default(); BLOCKS as usize];
        entries[0] = Entry {
            label: Label::new(7, 1),
            crc: 0x1122_3344_5566_7788,
        };
        entries[169] = Entry {
            label: Label::new(7, 2),
            crc: 9,
        };
        entries[170] = Entry {
            label: Label::new(8, 1),
            crc: 10,
        };
        entries[255] = Entry {
            label: Label::new(u64::MAX, u64::MAX),
            crc: u64::MAX,
        };
        let mut blocks = vec![vec![0u8; BLOCK as usize]; ENTRY_BLOCKS as usize];
        for (index, block) in blocks.iter_mut().enumerate() {
            encode_entry_block(&entries, index, block);
        }
        // block 0's entry opens the first entry block; block 170's opens the second
        assert_eq!(&blocks[0][..16], &Label::new(7, 1).encode());
        assert_eq!(&blocks[0][16..24], &0x1122_3344_5566_7788u64.to_le_bytes());
        assert_eq!(&blocks[0][169 * 24..169 * 24 + 16], &Label::new(7, 2).encode());
        assert_eq!(&blocks[1][..16], &Label::new(8, 1).encode());
        assert_eq!(&blocks[1][85 * 24 + 16..86 * 24], &u64::MAX.to_le_bytes());
        // past the last entry of each block, zeros
        assert!(blocks[0][170 * 24..].iter().all(|byte| *byte == 0));
        assert!(blocks[1][86 * 24..].iter().all(|byte| *byte == 0));
        // an absent block's entry is zeros
        assert!(blocks[0][24..48].iter().all(|byte| *byte == 0));
        // and every entry decodes back
        let mut decoded = vec![Entry::default(); BLOCKS as usize];
        for (index, block) in blocks.iter().enumerate() {
            decode_entry_block(block, index, &mut decoded);
        }
        assert_eq!(decoded, entries);
    }

    /// A header round trips, and one that is another format or fails its checksum is refused
    #[test]
    fn a_chunk_header_checks_itself() {
        let header = ChunkHeader {
            volume: 3,
            stripe: 1 << 40,
            allocation: 2,
        };
        let mut block = vec![0xFFu8; BLOCK as usize];
        header.encode(&mut block);
        assert_eq!(ChunkHeader::decode(&block), Ok(header));
        assert!(block[48..].iter().all(|byte| *byte == 0));
        let mut torn = block.clone();
        torn[30] ^= 1;
        assert!(ChunkHeader::decode(&torn).is_err());
        let mut other = block.clone();
        other[8] = 2;
        assert!(ChunkHeader::decode(&other).is_err());
        assert!(ChunkHeader::decode(&block[..47]).is_err());
    }
}
