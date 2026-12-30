//! A write's bytes, made where they are sent and checked where they are read, never stored by
//! the writer
//!
//! X13 settled how a benchmark's bytes are made: a stream makes its own, inline, as SplitMix64 in
//! counter mode, faster than any lab device takes them on one core
//! ([X13](../../docs/src/object-storage/benchmark-shape.md)). This is that generator, copied from
//! X8's `shoal-spike-small/src/bytes.rs`, which copied X3's: word `i` of a stream is
//! `mix(seed ^ object·γ + (i + 1)·γ)`, so any part of it can be made without the rest.
//!
//! A lane block's bytes are named by its volume, its stripe and the label of the write that made
//! it, and positioned by the block's index in the stripe ([`fill_blocks`]). So any block can be made
//! alone from its label, whatever run of blocks its write covered, and a reader checks every block it
//! reads back against the label the holder answered with.

use crate::wire::{Label, BLOCK};

/// SplitMix64's increment, the golden ratio's fraction in 64 bits
pub const GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

/// SplitMix64's finalizer
///
/// # Arguments
///
/// * `state` - The generator's state after a step
#[must_use]
pub fn mix(state: u64) -> u64 {
    // Vigna's finalizer, the one `shoal-loadgen`'s `Seeded` and every spike's `Rng` use
    let mut z = state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The word a stream holds at an index
///
/// # Arguments
///
/// * `seed` - The write that made the bytes
/// * `object` - What the bytes belong to
/// * `index` - Which word
#[must_use]
pub fn word(seed: u64, object: u64, index: u64) -> u64 {
    // the stream's starting state, then the step count to the word
    let key = seed ^ object.wrapping_mul(GAMMA);
    mix(key.wrapping_add(index.wrapping_add(1).wrapping_mul(GAMMA)))
}

/// Fill a buffer with a stream's bytes from an offset, little endian
///
/// # Arguments
///
/// * `seed` - The write that made the bytes
/// * `object` - What the bytes belong to
/// * `offset` - Where in the stream the buffer starts
/// * `buf` - The buffer
pub fn fill(seed: u64, object: u64, offset: u64, buf: &mut [u8]) {
    // a head that starts inside a word takes that word's tail
    let mut index = offset / 8;
    let skip = (offset % 8) as usize;
    let mut at = 0;
    if skip != 0 {
        let head = word(seed, object, index).to_le_bytes();
        let take = (8 - skip).min(buf.len());
        buf[..take].copy_from_slice(&head[skip..skip + take]);
        at = take;
        index += 1;
    }
    // whole words, the state stepped by γ for each
    let key = seed ^ object.wrapping_mul(GAMMA);
    let mut state = key.wrapping_add(index.wrapping_add(1).wrapping_mul(GAMMA));
    let (words, tail) = buf[at..].as_chunks_mut::<8>();
    for word in words {
        *word = mix(state).to_le_bytes();
        state = state.wrapping_add(GAMMA);
    }
    // a tail shorter than a word takes that word's head
    if !tail.is_empty() {
        let len = tail.len();
        tail.copy_from_slice(&mix(state).to_le_bytes()[..len]);
    }
}

/// The stream a lane write's blocks come from: a seed from its label, an object from its stripe
///
/// # Arguments
///
/// * `volume` - The volume
/// * `stripe` - The stripe in it
/// * `label` - The label of the write that made the blocks
#[must_use]
pub fn stream(volume: u64, stripe: u64, label: Label) -> (u64, u64) {
    // each half mixed, so neighbouring writes and stripes share no words
    let seed = mix(label.writer.wrapping_mul(GAMMA) ^ mix(label.write));
    let object = mix(volume.wrapping_mul(GAMMA) ^ mix(stripe));
    (seed, object)
}

/// Fill a run of blocks of one stripe with the bytes a write of one label carries
///
/// # Arguments
///
/// * `volume` - The volume
/// * `stripe` - The stripe in it
/// * `label` - The write's label
/// * `first` - The run's first block in the stripe
/// * `buf` - The run's bytes, a whole number of blocks
pub fn fill_blocks(volume: u64, stripe: u64, label: Label, first: u32, buf: &mut [u8]) {
    debug_assert_eq!(buf.len() % BLOCK as usize, 0, "a run is whole blocks");
    // the label's stream, at the run's first block's place in the stripe
    let (seed, object) = stream(volume, stripe, label);
    fill(seed, object, u64::from(first) * BLOCK, buf);
}

/// One block's bytes, as any write of its label made them
///
/// # Arguments
///
/// * `volume` - The volume
/// * `stripe` - The stripe in it
/// * `label` - The label of the write that made it
/// * `block` - The block in the stripe
#[must_use]
pub fn make_block(volume: u64, stripe: u64, label: Label, block: u32) -> Vec<u8> {
    // a zeroed block, then filled from its place in the stream
    let mut bytes = vec![0; BLOCK as usize];
    fill_blocks(volume, stripe, label, block, &mut bytes);
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stream filled in pieces at any offsets is the stream filled whole
    #[test]
    fn pieces_make_the_whole() {
        let mut whole = vec![0u8; 1000];
        fill(7, 42, 0, &mut whole);
        // pieces that start and end inside words
        let mut pieces = vec![0u8; 1000];
        let mut at = 0;
        for len in [3, 13, 8, 1, 200, 775] {
            fill(7, 42, at as u64, &mut pieces[at..at + len]);
            at += len;
        }
        assert_eq!(at, 1000);
        assert_eq!(whole, pieces);
    }

    /// Word zero is the published SplitMix64's first output from the stream's state
    #[test]
    fn the_first_word_is_splitmix64s() {
        // SplitMix64 from state s returns mix(s + γ) first
        let state = 5u64 ^ 9u64.wrapping_mul(GAMMA);
        assert_eq!(word(5, 9, 0), mix(state.wrapping_add(GAMMA)));
        let mut buf = [0u8; 8];
        fill(5, 9, 0, &mut buf);
        assert_eq!(u64::from_le_bytes(buf), word(5, 9, 0));
    }

    /// Any block is made alone as a run of a write made it, and blocks differ by stripe and label
    #[test]
    fn any_block_can_be_made_alone() {
        let label = Label::new(7, 1042);
        // a run of five blocks from block 3, against each block made by itself
        let mut run = vec![0u8; 5 * BLOCK as usize];
        fill_blocks(1, 2, label, 3, &mut run);
        for (offset, block) in run.chunks_exact(BLOCK as usize).enumerate() {
            assert_eq!(block, make_block(1, 2, label, 3 + offset as u32).as_slice());
        }
        // another stripe, volume, label or block makes other bytes
        let base = make_block(1, 2, label, 3);
        assert_ne!(base, make_block(1, 3, label, 3));
        assert_ne!(base, make_block(2, 2, label, 3));
        assert_ne!(base, make_block(1, 2, Label::new(7, 1043), 3));
        assert_ne!(base, make_block(1, 2, Label::new(8, 1042), 3));
        assert_ne!(base, make_block(1, 2, label, 4));
        assert_ne!(base, vec![0u8; BLOCK as usize]);
    }
}
