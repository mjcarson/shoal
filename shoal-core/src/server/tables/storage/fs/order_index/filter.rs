//! A run's filter of the encodings it holds: F76's blocked Bloom filter, its words in 16 KiB chunks
//! ([F162](../../../../../../../docs/src/features/order-index-storage.md))
//!
//! A probe of the index is asked at apply, before an entry is kept, and must answer from memory: a
//! filter that rules a run out lets it skip that run's directory and pages. One filter a run, checked
//! before anything else, touches one cache line. Its words are held in chunks so that zeroing it, writing
//! it and reading it back are each done a chunk at a time: X21's spike allocated, serialized and hashed
//! a merged run's filter whole in one poll.

use gxhash::GxHasher;
use std::hash::Hasher;

use super::super::index::bloom::mix;

/// The bits a key, two more than the map's ten: a run of the order index is one of up to eight a
/// probe checks, and an unknown answer costs an apply a page read it cannot make
pub const BITS_PER_KEY: u64 = 12;

/// The bits in one block of the filter, one cache line, as F76's
const BLOCK_BITS: u64 = 512;

/// The words in one block of the filter
pub const BLOCK_WORDS: usize = 8;

/// The most probes a key sets in its block: seven of nine bits use 63 of a mix's 64
pub const MAX_PROBES: u32 = 7;

/// The words in one chunk, 16 KiB of them, a whole number of blocks: a chunk is made in a step of its own,
/// its four pages faulted in, which a chunk of 64 KiB took 20 to 30 µs of the shard's cpu to do on europa
pub const CHUNK_WORDS: usize = 2048;

/// The most chunks an index keeps for the next run's filter once a run is retired: 16 MiB
pub const POOLED_CHUNKS: usize = 1_024;

/// Chunks of retired runs' filters, kept for the next run's filter so a run's writer allocates none
pub type ChunkPool = Vec<Box<[u64]>>;

/// The hash of an encoding a filter is fed
///
/// # Arguments
///
/// * `key` - The encoding
#[must_use]
pub fn key_hash(key: &[u8]) -> u64 {
    // gxhash's fixed default, so a filter written before a restart answers the same after it
    let mut hasher = GxHasher::default();
    hasher.write(key);
    hasher.finish()
}

/// A blocked Bloom filter whose words are held in chunks
#[derive(Debug, Default)]
pub struct Filter {
    /// The words, a chunk of at most [`CHUNK_WORDS`] at a time, the last perhaps shorter
    chunks: Vec<Box<[u64]>>,
    /// How many blocks it has, zero for a filter that rules nothing out
    blocks: u64,
    /// How many bits each key sets in its block
    probes: u32,
}

impl Filter {
    /// A filter sized for some keys, none of its words made yet: [`Filter::make_chunk`] makes them
    ///
    /// # Arguments
    ///
    /// * `keys` - How many keys it will hold at most
    #[must_use]
    pub fn sized(keys: u64) -> Self {
        // no keys is a filter that rules nothing out
        if keys == 0 {
            return Filter::default();
        }
        // whole blocks covering the bits, and the probes that minimise false positives at this many bits a key
        let blocks = keys.saturating_mul(BITS_PER_KEY).div_ceil(BLOCK_BITS).max(1);
        // truncation cannot happen: the probes are clamped to seven
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
        let probes = ((BITS_PER_KEY as f64 * std::f64::consts::LN_2).round() as u32).clamp(1, MAX_PROBES);
        Filter::with_shape(blocks, probes)
    }

    /// A filter of a shape a run's trailer gave, none of its words made yet
    ///
    /// # Arguments
    ///
    /// * `blocks` - How many blocks it has
    /// * `probes` - How many bits each key sets
    #[must_use]
    pub fn with_shape(blocks: u64, probes: u32) -> Self {
        // the chunks' handles reserved, so making them never moves the vector
        let words = blocks.saturating_mul(BLOCK_WORDS as u64);
        // truncation cannot happen: a filter's words are bounded by the run it belongs to
        #[allow(clippy::cast_possible_truncation)]
        let chunks = (words as usize).div_ceil(CHUNK_WORDS);
        Filter {
            chunks: Vec::with_capacity(chunks),
            blocks,
            probes,
        }
    }

    /// How many blocks it has
    #[must_use]
    pub fn blocks(&self) -> u64 {
        self.blocks
    }

    /// How many bits each key sets
    #[must_use]
    pub fn probes(&self) -> u32 {
        self.probes
    }

    /// How many words it has
    #[must_use]
    pub fn words(&self) -> usize {
        // truncation cannot happen: a filter's words are bounded by the run it belongs to
        #[allow(clippy::cast_possible_truncation)]
        let words = self.blocks.saturating_mul(BLOCK_WORDS as u64) as usize;
        words
    }

    /// Whether every chunk of its words has been made
    #[must_use]
    pub fn is_made(&self) -> bool {
        self.chunks.len() == self.words().div_ceil(CHUNK_WORDS)
    }

    /// Make the next chunk of its words, zeroed and its pages touched: one step's work, a chunk of
    /// 16 KiB, the last as whole as the rest
    ///
    /// A chunk a retired run gave back is zeroed where it lies, its pages long mapped; a new one is zeroed
    /// by writes, never left to the allocator: a zeroed allocation of fresh memory leaves its pages unmapped
    /// until first written, and a step that inserts the first hundred keys into a fresh filter then takes a
    /// page fault for nearly every one, which held a commit's step 110 µs of its own cpu on europa.
    ///
    /// # Arguments
    ///
    /// * `spare` - A chunk to reuse, if the index's pool held one
    pub fn make_chunk(&mut self, spare: Option<Box<[u64]>>) {
        // nothing to make once every word has a chunk
        if self.is_made() {
            return;
        }
        let chunk = match spare {
            Some(mut chunk) if chunk.len() == CHUNK_WORDS => {
                chunk.fill(0);
                chunk
            }
            _ => {
                // the zeros written here rather than by a zeroed allocation, which would leave the pages unmapped
                #[allow(clippy::slow_vector_initialization)]
                let mut chunk: Vec<u64> = Vec::with_capacity(CHUNK_WORDS);
                chunk.resize(CHUNK_WORDS, 0);
                // a write to each page, so none is left for an insert to fault in
                for page in chunk.chunks_mut(512) {
                    // SAFETY: none needed: a volatile write of a zero over a zero is the write that maps the page
                    unsafe { std::ptr::write_volatile(page.as_mut_ptr(), 0) };
                }
                chunk.into_boxed_slice()
            }
        };
        self.chunks.push(chunk);
    }

    /// Take the last chunk of its words, for a run being closed to give back to its index's pool
    ///
    /// A filter a chunk short rules nothing out, so a probe of a run half let go is never wrong.
    pub fn take_chunk(&mut self) -> Option<Box<[u64]>> {
        // the last made
        self.chunks.pop()
    }

    /// A word of the filter, for a run's filter pages
    ///
    /// # Arguments
    ///
    /// * `word` - The word, below [`Filter::words`]
    #[must_use]
    pub fn word(&self, word: usize) -> u64 {
        // its chunk, then its place in it
        self.chunks[word / CHUNK_WORDS][word % CHUNK_WORDS]
    }

    /// Set a word of the filter, as a run's filter pages are read back; its chunk is made if it is the next
    ///
    /// # Arguments
    ///
    /// * `word` - The word, below [`Filter::words`], set in order
    /// * `value` - Its bits
    pub fn set_word(&mut self, word: usize, value: u64) {
        // words are set in order, so a new chunk is made only at a chunk's first word
        if word / CHUNK_WORDS == self.chunks.len() {
            self.make_chunk(None);
        }
        self.chunks[word / CHUNK_WORDS][word % CHUNK_WORDS] = value;
    }

    /// The first word of a hash's block
    ///
    /// # Arguments
    ///
    /// * `mixed` - The hash, mixed once
    fn block(&self, mixed: u64) -> usize {
        // the high half of the product spreads the hash over the blocks without a division
        // truncation cannot happen: the result is below the block count
        #[allow(clippy::cast_possible_truncation)]
        let block = ((u128::from(mixed) * u128::from(self.blocks)) >> 64) as usize;
        block * BLOCK_WORDS
    }

    /// Add an encoding's hash, every chunk made
    ///
    /// # Arguments
    ///
    /// * `hash` - The encoding's [`key_hash`]
    pub fn insert(&mut self, hash: u64) {
        // a filter of no blocks holds nothing and rules nothing out
        if self.blocks == 0 {
            return;
        }
        // the block from the hash's first mix and the probes from its second, as F76's filter
        let mixed = mix(hash);
        let block = self.block(mixed);
        let probes = mix(mixed);
        let chunk = &mut self.chunks[block / CHUNK_WORDS];
        let base = block % CHUNK_WORDS;
        for probe in 0..self.probes {
            let bit = (probes >> (9 * probe)) & (BLOCK_BITS - 1);
            // truncation cannot happen: a bit of a block is below 512
            #[allow(clippy::cast_possible_truncation)]
            let word = base + (bit / 64) as usize;
            chunk[word] |= 1 << (bit % 64);
        }
    }

    /// Whether this filter may hold an encoding: false means it certainly does not
    ///
    /// # Arguments
    ///
    /// * `hash` - The encoding's [`key_hash`]
    #[must_use]
    pub fn may_contain(&self, hash: u64) -> bool {
        // a filter of no blocks, or one not yet made, rules nothing out
        if self.blocks == 0 || !self.is_made() {
            return true;
        }
        // the same block and probes the hash was inserted with
        let mixed = mix(hash);
        let block = self.block(mixed);
        let probes = mix(mixed);
        let chunk = &self.chunks[block / CHUNK_WORDS];
        let base = block % CHUNK_WORDS;
        (0..self.probes).all(|probe| {
            let bit = (probes >> (9 * probe)) & (BLOCK_BITS - 1);
            // truncation cannot happen: a bit of a block is below 512
            #[allow(clippy::cast_possible_truncation)]
            let word = base + (bit / 64) as usize;
            chunk[word] & (1 << (bit % 64)) != 0
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{key_hash, Filter, CHUNK_WORDS};

    /// A filter never rules out an encoding it holds, rules out most it does not, and reads back
    /// word for word across its chunks
    #[test]
    fn a_filter_has_no_false_negatives_across_its_chunks() {
        // enough keys for several chunks
        let keys = 150_000u64;
        let mut filter = Filter::sized(keys);
        assert!(filter.words() > 2 * CHUNK_WORDS, "the filter spans chunks");
        assert!(filter.may_contain(1), "a filter not yet made rules nothing out");
        while !filter.is_made() {
            filter.make_chunk(None);
        }
        for key in 0..keys {
            filter.insert(key_hash(&key.to_be_bytes()));
        }
        for key in 0..keys {
            assert!(filter.may_contain(key_hash(&key.to_be_bytes())), "key {key} was ruled out");
        }
        // at twelve bits a key, well under one in a hundred of the keys it never held pass
        let passed = (keys..keys * 2).filter(|key| filter.may_contain(key_hash(&key.to_be_bytes()))).count();
        assert!((passed as u64) * 100 < keys, "{passed} of {keys} absent keys passed");
        // a filter set word by word from another reads the same
        let mut copy = Filter::with_shape(filter.blocks(), filter.probes());
        for word in 0..filter.words() {
            copy.set_word(word, filter.word(word));
        }
        assert!(copy.is_made());
        for key in 0..1000u64 {
            assert!(copy.may_contain(key_hash(&key.to_be_bytes())));
        }
    }
}
