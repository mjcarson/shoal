//! The applier: every record ready, laid into its chunk by block label, synced, then released
//!
//! [W19's apply](../../../docs/src/future-work/volumes/lane-chunks.md#apply), on one task of the
//! holder's executor. A round takes every record handed over since the last, groups them by chunk,
//! and plans each chunk alone: a block is laid only where a record's label is higher than the
//! chunk's entry for it, compared writer number first, and where several of the round's records
//! carry one block the highest wins. So records applied twice, or in either order, leave the same
//! chunk. A chunk is made whole at its stripe's first apply ([`super::chunk::Chunk::make`]).
//!
//! The round writes each run of neighbouring laid blocks as one write and each entry block a laid
//! block's entry is in, every chunk's writes issued together. Then it makes them durable: under
//! `each` every chunk it wrote syncs by itself, as S6 has an apply; under `batch` one flush of the
//! holder's `flush` file covers them all, X8's supplement. Only then does each record's journal room
//! go back to the ring and its bytes leave memory, so a record is never overwritten before its chunk
//! holds it durably, and a read that ties a record with the chunk's entry is answered from memory
//! until then.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use futures::channel::mpsc;
use futures::future::join_all;
use futures::StreamExt;
use glommio::io::DmaBuffer;

use super::chunk::{encode_entry_block, entry_block_at, entry_block_of, unit_at, Chunk, Entry};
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
    // each chunk found or made whole, then planned on its own
    let mut plans = Vec::with_capacity(by_chunk.len());
    for ((volume, stripe), records) in by_chunk {
        let chunk = holder.chunk_or_make(volume, stripe, records[0].head.allocation).await;
        plans.push(plan(chunk, &records));
    }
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
    }
}

/// Plan one chunk's share of a round: which blocks are laid, the writes, and the entries after
///
/// # Arguments
///
/// * `chunk` - The chunk
/// * `records` - The round's records for it
fn plan(chunk: Rc<Chunk>, records: &[Rc<Record>]) -> Plan {
    // the chunk's entries now, copied so no borrow is held while the round writes
    let mut entries = chunk.entries.borrow().clone();
    // each block goes to the highest label among the chunk's entry and the round's records
    let mut lay: BTreeMap<u32, Rc<Record>> = BTreeMap::new();
    let mut carried = 0u64;
    for record in records {
        for block in record.head.first..record.head.first + record.head.blocks {
            carried += 1;
            let entry = &mut entries[block as usize];
            if record.head.label > entry.label {
                // the unit's checksum from its new bytes: at 4 KiB units an apply reads nothing
                *entry = Entry {
                    label: record.head.label,
                    crc: shoal::shared::checksum::crc64(record.block(block)),
                };
                lay.insert(block, record.clone());
            }
        }
    }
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
        writes.push((unit_at(first), Rc::new(buffer)));
    }
    // each entry block a laid block's entry is in, encoded from the entries after the round
    let touched: BTreeSet<usize> = blocks.iter().map(|block| entry_block_of(*block)).collect();
    for index in touched {
        let mut buffer = glommio::allocate_dma_buffer(BLOCK as usize);
        encode_entry_block(&entries, index, buffer.as_bytes_mut());
        writes.push((entry_block_at(index), Rc::new(buffer)));
    }
    Plan {
        chunk,
        entries,
        writes,
        laid: blocks.len() as u64,
        skipped: carried - blocks.len() as u64,
    }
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
