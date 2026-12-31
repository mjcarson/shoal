//! A lane chunk: W19's format at each of W16's geometries, made whole at its stripe's first apply
//!
//! [W19](../../../docs/src/future-work/volumes/lane-chunks.md#the-format) keeps a label for every
//! block beside it, so a holder can judge a write against what it already holds by labels alone.
//! The file is a header block, then entry blocks, then the stripe's units at aligned offsets:
//!
//! | Blocks | Holds |
//! | --- | --- |
//! | 0 | the header: magic, format, unit, units, allocation count, volume, stripe, its own CRC |
//! | 1..1 + E | the entries, by the geometry's format (below) |
//! | 1 + E.. | the stripe's units, a 1 MiB or a 4 MiB stripe |
//!
//! Two entry formats, named by the header's format word, cover [X25](../../../docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry)'s
//! three geometries:
//!
//! | Format | Geometries | An entry | Entries a block | Entry blocks |
//! | --- | --- | --- | --- | --- |
//! | 1, a block's | `1m4k`, `4m4k`: a unit a block | its label and its unit's CRC-64/NVME, 24 bytes | 170 | 2 at 256 blocks, 7 at 1,024 |
//! | 2, a unit's | `4m64k`: 16 blocks a unit | the label of each of its blocks, then the unit's CRC, 264 bytes | 15 | 5 at 64 units |
//!
//! A block never written has the label `(0, 0)`. Under format 1 its checksum is zero too, which is
//! what zeros encode to, so a chunk written ahead with zeros holds every block absent until it is
//! laid. Under format 2 a unit's checksum covers every block of it, absent ones as the zeros they
//! hold, and a unit never written has the checksum zero. W19's summary of the highest label, for
//! listings, is not kept.
//!
//! **A chunk is made whole before it is named**, as F96 makes a fresh file and W19 asks so the
//! shared flush's condition holds: written as `<name>.new` with zeros and its header, synced by
//! itself, renamed, and its directory synced. An apply then only overwrites written extents. Its
//! entries are kept in memory, a block each (a format 2 unit's checksum beside each of its blocks),
//! and only the applier changes them.

use std::cell::RefCell;
use std::path::Path;
use std::rc::Rc;

use glommio::io::DmaFile;

use super::io;
use crate::wire::{Geometry, Label, BLOCK};

/// The magic a lane chunk's header opens with
pub const MAGIC: [u8; 8] = *b"X24LANE\0";

/// The format whose entries are a block's: a unit a block
pub const FORMAT_BLOCKS: u32 = 1;

/// The format whose entries are a unit's: a label for each of its blocks and one checksum
pub const FORMAT_UNITS: u32 = 2;

/// The length of a block's entry under format 1: its label and its unit's checksum
pub const ENTRY_LEN: usize = 24;

/// The length of a checksum in an entry
const CRC_LEN: usize = 8;

impl Geometry {
    /// The format this geometry's chunks are written in
    #[must_use]
    pub fn format(&self) -> u32 {
        if self.unit_blocks() == 1 {
            FORMAT_BLOCKS
        } else {
            FORMAT_UNITS
        }
    }

    /// The length of one entry: a block's under format 1, a unit's under format 2
    #[must_use]
    pub fn entry_len(&self) -> usize {
        if self.format() == FORMAT_BLOCKS {
            ENTRY_LEN
        } else {
            self.unit_blocks() as usize * Label::LEN + CRC_LEN
        }
    }

    /// The entries an entry block holds, none split across two
    #[must_use]
    pub fn entries_per_block(&self) -> usize {
        BLOCK as usize / self.entry_len()
    }

    /// How many entries a chunk has: its blocks under format 1, its units under format 2
    #[must_use]
    pub fn entries(&self) -> usize {
        if self.format() == FORMAT_BLOCKS {
            self.stripe_blocks() as usize
        } else {
            self.units() as usize
        }
    }

    /// The entry blocks a chunk needs
    #[must_use]
    pub fn entry_blocks(&self) -> u64 {
        self.entries().div_ceil(self.entries_per_block()) as u64
    }

    /// Where the units start: after the header block and the entry blocks, which are every byte of
    /// a chunk that is not data
    #[must_use]
    pub fn units_at(&self) -> u64 {
        BLOCK * (1 + self.entry_blocks())
    }

    /// A chunk file's whole length
    #[must_use]
    pub fn chunk_len(&self) -> u64 {
        self.units_at() + self.stripe_bytes()
    }

    /// The entry block a stripe's block's entry is in, counted from the first entry block
    ///
    /// # Arguments
    ///
    /// * `block` - The block in the stripe
    #[must_use]
    pub fn entry_block_of(&self, block: u32) -> usize {
        if self.format() == FORMAT_BLOCKS {
            block as usize / self.entries_per_block()
        } else {
            self.unit_of(block) as usize / self.entries_per_block()
        }
    }

    /// Where a unit is in the chunk's file
    ///
    /// # Arguments
    ///
    /// * `unit` - The unit in the stripe
    #[must_use]
    pub fn unit_at(&self, unit: u32) -> u64 {
        self.units_at() + u64::from(unit) * self.unit_bytes()
    }

    /// Where a block is in the chunk's file, inside its unit
    ///
    /// # Arguments
    ///
    /// * `block` - The block in the stripe
    #[must_use]
    pub fn block_at(&self, block: u32) -> u64 {
        self.units_at() + u64::from(block) * BLOCK
    }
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

/// A block's entry: the label of the write that laid it and its unit's checksum
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Entry {
    /// The label, `(0, 0)` for a block never written
    pub label: Label,
    /// The unit's CRC-64/NVME: zero for a unit never written, and under format 2 the same for every
    /// block of a unit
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
    /// | 8..12 | the format, [`FORMAT_BLOCKS`] or [`FORMAT_UNITS`] |
    /// | 12..16 | the unit's bytes |
    /// | 16..20 | the units |
    /// | 20..24 | the allocation count |
    /// | 24..32 | the volume |
    /// | 32..40 | the stripe |
    /// | 40..48 | CRC-64/NVME of bytes 0..40 |
    ///
    /// # Arguments
    ///
    /// * `geometry` - The holder's geometry
    /// * `out` - The header block, a block long
    pub fn encode(&self, geometry: Geometry, out: &mut [u8]) {
        debug_assert_eq!(out.len(), BLOCK as usize, "a header is a block");
        // zeros, then the identity and the geometry, then their checksum
        out.fill(0);
        out[0..8].copy_from_slice(&MAGIC);
        out[8..12].copy_from_slice(&geometry.format().to_le_bytes());
        out[12..16].copy_from_slice(&(geometry.unit_bytes() as u32).to_le_bytes());
        out[16..20].copy_from_slice(&geometry.units().to_le_bytes());
        out[20..24].copy_from_slice(&self.allocation.to_le_bytes());
        out[24..32].copy_from_slice(&self.volume.to_le_bytes());
        out[32..40].copy_from_slice(&self.stripe.to_le_bytes());
        let crc = shoal::shared::checksum::crc64(&out[0..40]);
        out[40..48].copy_from_slice(&crc.to_le_bytes());
    }

    /// A header from its block, refusing one that is not a lane chunk of this geometry or fails its
    /// checksum
    ///
    /// # Arguments
    ///
    /// * `bytes` - The header block
    /// * `geometry` - The geometry its chunk must have
    ///
    /// # Errors
    ///
    /// When the block is short, its magic is another, its format or geometry is not `geometry`'s, or
    /// its checksum fails.
    pub fn decode(bytes: &[u8], geometry: Geometry) -> Result<Self, String> {
        // the whole fixed part, then each field checked against what this geometry writes
        if bytes.len() < 48 {
            return Err(format!("a header of {} bytes is short", bytes.len()));
        }
        let word = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight"));
        let half = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four"));
        if bytes[0..8] != MAGIC {
            return Err("not a lane chunk".to_string());
        }
        if half(8) != geometry.format()
            || u64::from(half(12)) != geometry.unit_bytes()
            || half(16) != geometry.units()
        {
            return Err(format!(
                "format {} with {} units of {}, not a {} chunk",
                half(8),
                half(16),
                half(12),
                geometry.name()
            ));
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

/// Encode one entry block from every block's entry of a stripe
///
/// # Arguments
///
/// * `geometry` - The holder's geometry
/// * `entries` - Every block's entry, a stripe's worth
/// * `index` - The entry block, counted from the first
/// * `out` - Its bytes, a block long
pub fn encode_entry_block(geometry: Geometry, entries: &[Entry], index: usize, out: &mut [u8]) {
    debug_assert_eq!(out.len(), BLOCK as usize, "an entry block is a block");
    debug_assert_eq!(entries.len(), geometry.stripe_blocks() as usize, "a stripe's entries");
    // zeros past the last entry, then each entry of this block's share in order
    out.fill(0);
    let first = index * geometry.entries_per_block();
    let last = (first + geometry.entries_per_block()).min(geometry.entries());
    let len = geometry.entry_len();
    let unit_blocks = geometry.unit_blocks() as usize;
    for (slot, entry) in (first..last).enumerate() {
        let at = slot * len;
        // format 1: a block's label and checksum; format 2: a unit's blocks' labels, then its checksum
        let blocks = &entries[entry * unit_blocks..(entry + 1) * unit_blocks];
        for (offset, block) in blocks.iter().enumerate() {
            let label_at = at + offset * Label::LEN;
            out[label_at..label_at + Label::LEN].copy_from_slice(&block.label.encode());
        }
        let crc_at = at + unit_blocks * Label::LEN;
        out[crc_at..crc_at + CRC_LEN].copy_from_slice(&blocks[0].crc.to_le_bytes());
    }
}

/// Decode one entry block into its share of a stripe's blocks' entries
///
/// # Arguments
///
/// * `geometry` - The chunk's geometry
/// * `bytes` - The entry block
/// * `index` - The entry block, counted from the first
/// * `entries` - Every block's entry, a stripe's worth, this block's share overwritten
pub fn decode_entry_block(geometry: Geometry, bytes: &[u8], index: usize, entries: &mut [Entry]) {
    // each entry of this block's share: every block's label, and the checksum each block of it takes
    let first = index * geometry.entries_per_block();
    let last = (first + geometry.entries_per_block()).min(geometry.entries());
    let len = geometry.entry_len();
    let unit_blocks = geometry.unit_blocks() as usize;
    for (slot, entry) in (first..last).enumerate() {
        let at = slot * len;
        let crc_at = at + unit_blocks * Label::LEN;
        let crc = u64::from_le_bytes(bytes[crc_at..crc_at + CRC_LEN].try_into().expect("eight"));
        for (offset, block) in entries[entry * unit_blocks..(entry + 1) * unit_blocks].iter_mut().enumerate() {
            let label_at = at + offset * Label::LEN;
            block.label = Label::decode(bytes[label_at..label_at + Label::LEN].try_into().expect("sixteen"));
            block.crc = crc;
        }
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

/// A lane chunk the holder has made: its file, kept open, its geometry, and its entries, which only
/// the applier changes
pub struct Chunk {
    /// The file, made whole and named
    pub file: Rc<DmaFile>,
    /// The geometry it was made at, the holder's
    pub geometry: Geometry,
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
    /// * `geometry` - The holder's geometry
    /// * `header` - What its header names
    ///
    /// # Errors
    ///
    /// When a file cannot be made, written, synced or renamed.
    pub async fn make(dir: &Path, geometry: Geometry, header: ChunkHeader) -> std::io::Result<Chunk> {
        let name = chunk_name(header.volume, header.stripe);
        let staged = dir.join(format!("{name}.new"));
        // the whole length written with zeros, which are every block's absent entry and unit
        let file = io::open(&staged, true).await?;
        io::write_zeros(&file, geometry.chunk_len()).await;
        // the header over the first block, once the zeros under it have landed
        let mut block = glommio::allocate_dma_buffer(BLOCK as usize);
        header.encode(geometry, block.as_bytes_mut());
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
            geometry,
            entries: RefCell::new(vec![Entry::default(); geometry.stripe_blocks() as usize]),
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

    /// Each geometry's layout: X24's two entry blocks at 1 MiB, seven at 4 MiB of 4 KiB units, five
    /// at 4 MiB of 64 KiB units, and the units after them
    #[test]
    fn each_geometrys_layout() {
        // 1 MiB of 4 KiB units, as X24 wrote every chunk
        let one = Geometry::OneMib4k;
        assert_eq!((one.format(), one.entry_len(), one.entries_per_block()), (FORMAT_BLOCKS, 24, 170));
        assert_eq!(one.entry_blocks(), 2);
        assert_eq!(one.units_at(), 3 * 4096);
        assert_eq!(one.chunk_len(), 3 * 4096 + (1 << 20));
        assert_eq!((one.entry_block_of(169), one.entry_block_of(170), one.entry_block_of(255)), (0, 1, 1));
        assert_eq!(entry_block_at(1), 2 * 4096);
        assert_eq!((one.unit_at(0), one.unit_at(255)), (3 * 4096, 3 * 4096 + 255 * 4096));
        assert_eq!(one.block_at(255), one.unit_at(255));
        // 4 MiB of 4 KiB units: 1,024 entries, six blocks of 170 and a seventh of four
        let wide = Geometry::FourMib4k;
        assert_eq!((wide.format(), wide.entries(), wide.entry_blocks()), (FORMAT_BLOCKS, 1024, 7));
        assert_eq!(wide.units_at(), 8 * 4096);
        assert_eq!(wide.chunk_len(), 8 * 4096 + (4 << 20));
        assert_eq!((wide.entry_block_of(1019), wide.entry_block_of(1020), wide.entry_block_of(1023)), (5, 6, 6));
        // 4 MiB of 64 KiB units: 64 entries of 264 bytes, fifteen a block, so five blocks
        let units = Geometry::FourMib64k;
        assert_eq!((units.format(), units.entry_len(), units.entries_per_block()), (FORMAT_UNITS, 264, 15));
        assert_eq!((units.entries(), units.entry_blocks()), (64, 5));
        assert_eq!(units.units_at(), 6 * 4096);
        assert_eq!(units.chunk_len(), 6 * 4096 + (4 << 20));
        // a block's entry is its unit's: blocks 0 to 239 are units 0 to 14, in the first entry block
        assert_eq!((units.entry_block_of(239), units.entry_block_of(240), units.entry_block_of(1023)), (0, 1, 4));
        assert_eq!(units.unit_at(1), 6 * 4096 + 65_536);
        assert_eq!(units.block_at(17), units.unit_at(1) + 4096);
    }

    /// Format 1's entries encode to their places, decode back, and an absent block's entry is zeros
    #[test]
    fn chunk_entries_encode_to_their_places() {
        let geometry = Geometry::OneMib4k;
        let mut entries = vec![Entry::default(); 256];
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
        let mut blocks = vec![vec![0u8; BLOCK as usize]; geometry.entry_blocks() as usize];
        for (index, block) in blocks.iter_mut().enumerate() {
            encode_entry_block(geometry, &entries, index, block);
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
        let mut decoded = vec![Entry::default(); 256];
        for (index, block) in blocks.iter().enumerate() {
            decode_entry_block(geometry, block, index, &mut decoded);
        }
        assert_eq!(decoded, entries);
        // at 4 MiB of 4 KiB units the last block's entry is the fourth of the seventh entry block
        let wide = Geometry::FourMib4k;
        let mut entries = vec![Entry::default(); 1024];
        entries[1023] = Entry {
            label: Label::new(9, 3),
            crc: 11,
        };
        let mut block = vec![0u8; BLOCK as usize];
        encode_entry_block(wide, &entries, 6, &mut block);
        assert_eq!(&block[3 * 24..3 * 24 + 16], &Label::new(9, 3).encode());
        assert!(block[4 * 24..].iter().all(|byte| *byte == 0));
        let mut decoded = vec![Entry::default(); 1024];
        decode_entry_block(wide, &block, 6, &mut decoded);
        assert_eq!(decoded, entries);
    }

    /// Format 2's entries are a unit's: every block's label, then one checksum every block of the
    /// unit takes back
    #[test]
    fn unit_entries_keep_a_label_a_block_and_a_checksum_a_unit() {
        let geometry = Geometry::FourMib64k;
        // two blocks of unit 0 laid, unit 15 (the last of the first entry block) and unit 63 whole
        let mut entries = vec![Entry::default(); 1024];
        for block in [0usize, 3] {
            entries[block].label = Label::new(7, block as u64 + 1);
        }
        for entry in &mut entries[0..16] {
            entry.crc = 0xAB;
        }
        for (offset, entry) in entries[224..240].iter_mut().enumerate() {
            *entry = Entry {
                label: Label::new(8, offset as u64 + 1),
                crc: 0xCD,
            };
        }
        for entry in &mut entries[1008..1024] {
            *entry = Entry {
                label: Label::new(9, 1),
                crc: 0xEF,
            };
        }
        let mut blocks = vec![vec![0u8; BLOCK as usize]; geometry.entry_blocks() as usize];
        for (index, block) in blocks.iter_mut().enumerate() {
            encode_entry_block(geometry, &entries, index, block);
        }
        // unit 0: block 0's label, block 1's absent, block 3's, then the unit's checksum at 256
        assert_eq!(&blocks[0][..16], &Label::new(7, 1).encode());
        assert!(blocks[0][16..32].iter().all(|byte| *byte == 0));
        assert_eq!(&blocks[0][48..64], &Label::new(7, 4).encode());
        assert_eq!(&blocks[0][256..264], &0xABu64.to_le_bytes());
        // unit 14 is the first entry block's last, at 14 * 264; past it, zeros
        assert_eq!(&blocks[0][14 * 264..14 * 264 + 16], &Label::new(8, 1).encode());
        assert_eq!(&blocks[0][14 * 264 + 256..15 * 264], &0xCDu64.to_le_bytes());
        assert!(blocks[0][15 * 264..].iter().all(|byte| *byte == 0));
        // unit 63 is the fifth entry block's fourth
        assert_eq!(&blocks[4][3 * 264 + 256..4 * 264], &0xEFu64.to_le_bytes());
        // every entry decodes back, the unit's checksum beside each of its blocks
        let mut decoded = vec![Entry::default(); 1024];
        for (index, block) in blocks.iter().enumerate() {
            decode_entry_block(geometry, block, index, &mut decoded);
        }
        assert_eq!(decoded, entries);
    }

    /// A header round trips at each geometry, and one of another geometry or format, or that fails
    /// its checksum, is refused
    #[test]
    fn a_chunk_header_checks_itself() {
        let header = ChunkHeader {
            volume: 3,
            stripe: 1 << 40,
            allocation: 2,
        };
        for geometry in Geometry::ALL {
            let mut block = vec![0xFFu8; BLOCK as usize];
            header.encode(geometry, &mut block);
            assert_eq!(ChunkHeader::decode(&block, geometry), Ok(header), "{geometry}");
            assert!(block[48..].iter().all(|byte| *byte == 0));
            // every other geometry refuses it
            for other in Geometry::ALL.into_iter().filter(|other| *other != geometry) {
                assert!(ChunkHeader::decode(&block, other).is_err(), "{geometry} read as {other}");
            }
            let mut torn = block.clone();
            torn[30] ^= 1;
            assert!(ChunkHeader::decode(&torn, geometry).is_err());
            let mut other = block.clone();
            other[8] = 3;
            assert!(ChunkHeader::decode(&other, geometry).is_err());
            assert!(ChunkHeader::decode(&block[..47], geometry).is_err());
        }
        // X24's chunks are still format 1 of 256 units of 4096
        let mut block = vec![0u8; BLOCK as usize];
        header.encode(Geometry::OneMib4k, &mut block);
        assert_eq!(&block[8..20], &[1, 0, 0, 0, 0, 16, 0, 0, 0, 1, 0, 0]);
    }
}
