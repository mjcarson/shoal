//! The applier: every record ready, laid into its chunk by block label, synced, then released
//!
//! [W19's apply](../../../docs/src/future-work/volumes/lane-chunks.md#apply), on one task of the
//! holder's executor. A round takes every record handed over since the last, groups them by chunk,
//! and plans each chunk alone: a block is laid only where a record's label is higher than the
//! chunk's entry for it, compared writer number first, and where several of the round's records
//! carry one block the highest wins. So records applied twice, or in either order, leave the same
//! chunk. A chunk is made whole at its stripe's first apply ([`super::chunk::Chunk::make`]).
//!
//! At 4 KiB units a block is a unit, so a laid block's checksum comes from its new bytes and an apply
//! reads nothing. At 64 KiB units ([X25](../../../docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry)'s
//! `4m64k`) a unit's checksum covers its sixteen blocks, so each unit a round lays a block into and
//! does not lay whole is read first, every such read of the round issued together, and its
//! checksum taken from its bytes with the laid blocks over them: the read before a write W16 weighs.
//! A unit whose other blocks were never written is still zeros and is not read, so on a filled
//! volume every partial unit is read, and on a fresh one only those a write has reached before.
//!
//! The round writes each run of neighbouring laid blocks as one write and each entry block a laid
//! block's entry is in, every chunk's writes issued together. Then it makes them durable: under
//! `each` every chunk it wrote syncs by itself, as S6 has an apply; under `batch` one flush of the
//! holder's `flush` file covers them all, X8's supplement. Only then does each record's journal room
//! go back to the ring and its bytes leave memory, so a record is never overwritten before its chunk
//! holds it durably, and a read that ties a record with the chunk's entry is answered from memory
//! until then.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;

use futures::channel::mpsc;
use futures::future::join_all;
use futures::StreamExt;
use glommio::io::DmaBuffer;

use super::chunk::{encode_entry_block, entry_block_at, Chunk, Entry};
use super::journal::Slot;
use super::{bump, Holder};
use crate::wire::{WriteHead, BLOCK};

/// A lane record journalled and not yet applied and synced into its chunk
pub struct Record {
    /// What the write named
    pub head: WriteHead,
    /// Where it sits in the journal
    pub slot: Slot,
    /// The record's block and its blocks, as the journal holds them
    pub buffer: Rc<DmaBuffer>,
}

impl Record {
    /// One block's bytes, which the record must cover
    ///
    /// # Arguments
    ///
    /// * `block` - The block in the stripe
    #[must_use]
    pub fn block(&self, block: u32) -> &[u8] {
        debug_assert!(self.head.covers(block), "the record covers block {block}");
        // past the record's own block, the blocks in order from the write's first
        let at = BLOCK as usize * (1 + (block - self.head.first) as usize);
        &self.buffer.as_bytes()[at..at + BLOCK as usize]
    }
}

/// Runs of neighbouring blocks: each run's first block and how many
///
/// # Arguments
///
/// * `blocks` - Blocks in rising order, none twice
#[must_use]
pub fn runs(blocks: &[u32]) -> Vec<(u32, u32)> {
    let mut out: Vec<(u32, u32)> = Vec::new();
    for &block in blocks {
        // a block that follows the last run's end extends it; any other starts a run
        match out.last_mut() {
            Some((first, count)) if *first + *count == block => *count += 1,
            _ => out.push((block, 1)),
        }
    }
    out
}

/// What one round does to one chunk
struct Plan {
    /// The chunk
    chunk: Rc<Chunk>,
    /// Its entries once the round's writes land
    entries: Vec<Entry>,
    /// Each write: where in the chunk's file, and the bytes
    writes: Vec<(u64, Rc<DmaBuffer>)>,
    /// Blocks laid
    laid: u64,
    /// Blocks the round's records carried and did not lay
    skipped: u64,
    /// Units read before the round wrote, to checksum the units it laid blocks into
    unit_reads: u64,
    /// The bytes of those reads
    unit_read_bytes: u64,
}

/// Apply records for as long as the holder runs, every record ready in each round
///
/// # Arguments
///
/// * `holder` - The holder
/// * `records` - Where its lanes hand journalled records over
pub(super) async fn run(holder: Rc<Holder>, mut records: mpsc::UnboundedReceiver<Rc<Record>>) {
    // wait for one, then take every other that is ready with it
    while let Some(first) = records.next().await {
        let mut batch = vec![first];
        while let Ok(Some(more)) = records.try_next() {
            batch.push(more);
        }
        apply_round(&holder, batch).await;
    }
}

/// Apply one round's records: plan each chunk, write, make durable, then release
///
/// # Arguments
///
/// * `holder` - The holder
/// * `batch` - The round's records, in the order they were handed over
async fn apply_round(holder: &Holder, batch: Vec<Rc<Record>>) {
    // the round's records by chunk
    let mut by_chunk: BTreeMap<(u64, u64), Vec<Rc<Record>>> = BTreeMap::new();
    for record in &batch {
        by_chunk
            .entry((record.head.volume, record.head.stripe))
            .or_default()
            .push(record.clone());
    }
    // each chunk found or made whole, one after another
    let mut chunks = Vec::with_capacity(by_chunk.len());
    for ((volume, stripe), records) in by_chunk {
        let chunk = holder.chunk_or_make(volume, stripe, records[0].head.allocation).await;
        chunks.push((chunk, records));
    }
    // then each planned on its own, every unit a plan reads first read together
    let mut plans = join_all(chunks.iter().map(|(chunk, records)| plan(chunk.clone(), records))).await;
    // every chunk's units and entry blocks written together
    let writes = plans.iter().flat_map(|plan| {
        plan.writes
            .iter()
            .map(move |(at, buffer)| plan.chunk.file.write_rc_at(buffer.clone(), *at))
    });
    for written in join_all(writes).await {
        written.expect("an apply's write lands");
    }
    // the entries in memory as the files now hold them; a read that ties a record still pending is
    // answered from memory, so this may come before the sync
    for plan in &mut plans {
        *plan.chunk.entries.borrow_mut() = std::mem::take(&mut plan.entries);
    }
    // durable: each chunk written syncs by itself, or one shared flush covers them all
    let written: Vec<&Plan> = plans.iter().filter(|plan| !plan.writes.is_empty()).collect();
    if !written.is_empty() {
        match &holder.in_place {
            None => {
                for synced in join_all(written.iter().map(|plan| plan.chunk.file.fdatasync())).await {
                    synced.expect("an applied chunk is synced");
                }
                bump(&holder.counters.chunk_syncs, written.len() as u64);
            }
            Some(committer) => committer.durable().await,
        }
    }
    // only now does each record's room go back and its bytes leave memory
    for record in &batch {
        holder.ring.release(record.slot.start);
        holder.unindex(record);
    }
    // what the round did
    let counters = &holder.counters;
    bump(&counters.records_applied, batch.len() as u64);
    bump(&counters.apply_rounds, 1);
    for plan in &plans {
        bump(&counters.blocks_laid, plan.laid);
        bump(&counters.blocks_skipped, plan.skipped);
        let bytes: u64 = plan.writes.iter().map(|(_, buffer)| buffer.len() as u64).sum();
        bump(&counters.chunk_bytes, bytes);
        bump(&counters.apply_reads, plan.unit_reads);
        bump(&counters.apply_read_bytes, plan.unit_read_bytes);
    }
}

/// Plan one chunk's share of a round: which blocks are laid, the units read to checksum them, the
/// writes, and the entries after
///
/// # Arguments
///
/// * `chunk` - The chunk
/// * `records` - The round's records for it
async fn plan(chunk: Rc<Chunk>, records: &[Rc<Record>]) -> Plan {
    let geometry = chunk.geometry;
    // the chunk's entries now, copied so no borrow is held while the round reads or writes
    let mut entries = chunk.entries.borrow().clone();
    // each block goes to the highest label among the chunk's entry and the round's records
    let mut lay: BTreeMap<u32, Rc<Record>> = BTreeMap::new();
    let mut carried = 0u64;
    for record in records {
        for block in record.head.first..record.head.first + record.head.blocks {
            carried += 1;
            let entry = &mut entries[block as usize];
            if record.head.label > entry.label {
                // at 4 KiB units the unit's checksum is its new bytes', and an apply reads nothing;
                // a wider unit's is taken below, once every block laid into it is known
                entry.label = record.head.label;
                if geometry.unit_blocks() == 1 {
                    entry.crc = shoal::shared::checksum::crc64(record.block(block));
                }
                lay.insert(block, record.clone());
            }
        }
    }
    // a wider unit's checksum, from its bytes read first where the round does not lay it whole
    let (unit_reads, unit_read_bytes) = if geometry.unit_blocks() == 1 {
        (0, 0)
    } else {
        unit_checksums(&chunk, &lay, &mut entries).await
    };
    // each run of neighbouring laid blocks, copied into one buffer and written once
    let blocks: Vec<u32> = lay.keys().copied().collect();
    let mut writes = Vec::new();
    for (first, count) in runs(&blocks) {
        let mut buffer = glommio::allocate_dma_buffer(count as usize * BLOCK as usize);
        let bytes = buffer.as_bytes_mut();
        for (offset, block) in (first..first + count).enumerate() {
            let at = offset * BLOCK as usize;
            bytes[at..at + BLOCK as usize].copy_from_slice(lay[&block].block(block));
        }
        writes.push((geometry.block_at(first), Rc::new(buffer)));
    }
    // each entry block a laid block's entry is in, encoded from the entries after the round
    let touched: BTreeSet<usize> = blocks.iter().map(|block| geometry.entry_block_of(*block)).collect();
    for index in touched {
        let mut buffer = glommio::allocate_dma_buffer(BLOCK as usize);
        encode_entry_block(geometry, &entries, index, buffer.as_bytes_mut());
        writes.push((entry_block_at(index), Rc::new(buffer)));
    }
    Plan {
        chunk,
        entries,
        writes,
        laid: blocks.len() as u64,
        skipped: carried - blocks.len() as u64,
        unit_reads,
        unit_read_bytes,
    }
}

/// Take the checksum of every unit wider than a block that a round lays blocks into: read first
/// unless the round lays every block of it that was ever written, the laid blocks over what was
/// read, and the checksum given to every block of the unit; the units read and their bytes
///
/// # Arguments
///
/// * `chunk` - The chunk, whose units before the round are on its file
/// * `lay` - The record each block the round lays comes from
/// * `entries` - The chunk's entries after the round, whose checksums this sets
async fn unit_checksums(chunk: &Chunk, lay: &BTreeMap<u32, Rc<Record>>, entries: &mut [Entry]) -> (u64, u64) {
    let geometry = chunk.geometry;
    let unit_blocks = geometry.unit_blocks();
    let unit_bytes = geometry.unit_bytes() as usize;
    // the units laid into, and of them those holding a block the round does not lay that was ever
    // written: a block never written is still the zeros its chunk was made with, so a unit whose
    // other blocks are all unwritten needs no read
    let units: BTreeSet<u32> = lay.keys().map(|block| geometry.unit_of(*block)).collect();
    let partial: Vec<u32> = units
        .iter()
        .copied()
        .filter(|unit| {
            (unit * unit_blocks..(unit + 1) * unit_blocks)
                .any(|block| !lay.contains_key(&block) && !entries[block as usize].label.is_none())
        })
        .collect();
    // every partial unit read at once, a whole unit each, from what the last round left durable
    let reads = join_all(
        partial
            .iter()
            .map(|unit| chunk.file.read_at_aligned(geometry.unit_at(*unit), unit_bytes)),
    )
    .await;
    let mut read: HashMap<u32, glommio::io::ReadResult> = HashMap::with_capacity(partial.len());
    for (unit, result) in partial.iter().zip(reads) {
        read.insert(*unit, result.expect("an apply's unit read lands"));
    }
    // each unit's bytes after the round: what was read, or zeros where it is laid whole, with every
    // laid block over it; its checksum is every one of its blocks'
    let mut bytes = vec![0u8; unit_bytes];
    for unit in units {
        match read.get(&unit) {
            Some(was) => bytes.copy_from_slice(&was[..unit_bytes]),
            None => bytes.fill(0),
        }
        for offset in 0..unit_blocks {
            let block = unit * unit_blocks + offset;
            if let Some(record) = lay.get(&block) {
                let at = offset as usize * BLOCK as usize;
                bytes[at..at + BLOCK as usize].copy_from_slice(record.block(block));
            }
        }
        let crc = shoal::shared::checksum::crc64(&bytes);
        for entry in &mut entries[(unit * unit_blocks) as usize..((unit + 1) * unit_blocks) as usize] {
            entry.crc = crc;
        }
    }
    (partial.len() as u64, (partial.len() * unit_bytes) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Neighbouring blocks make one run, and a gap starts the next
    #[test]
    fn neighbouring_blocks_make_one_run() {
        assert_eq!(runs(&[]), Vec::<(u32, u32)>::new());
        assert_eq!(runs(&[5]), vec![(5, 1)]);
        assert_eq!(runs(&[0, 1, 2, 4, 5, 9, 255]), vec![(0, 3), (4, 2), (9, 1), (255, 1)]);
    }
}
