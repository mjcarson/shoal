//! An estimate of how many distinct values were met, in a fixed number of bytes: a HyperLogLog

use rkyv::{Archive, Deserialize, Serialize};

/// The top bits of a value's hash that name its register
const REGISTER_BITS: u32 = 14;

/// The registers of a sketch, a byte each once it is dense
pub const SKETCH_REGISTERS: usize = 1 << REGISTER_BITS;

/// The standard error of a sketch's estimate: 1.04 over the square root of its registers
pub const SKETCH_ERROR: f64 = 1.04 / 128.0;

/// The bits of a hash left once its register is taken, and so one below the greatest rank
const RANK_BITS: u32 = 64 - REGISTER_BITS;

/// The greatest rank a register holds: every bit left of a hash zero
#[allow(clippy::cast_possible_truncation)]
const MAX_RANK: u8 = RANK_BITS as u8 + 1;

/// The registers a sketch keeps by name before a byte for every one is no larger: four bytes each
const SPARSE_MOST: usize = SKETCH_REGISTERS / 4;

/// A HyperLogLog of 16,384 registers
///
/// Each value's hash names a register by its top bits, and the register keeps the greatest rank met: how many
/// zeros the rest of the hash opens with, and one. Two sketches fold by the greater of each register, so a value
/// both met is counted once, in whatever order they fold.
///
/// While few registers are set they are kept by name, four bytes each, and past a quarter of them as a byte for
/// every one, which is then the smaller. The two forms answer the same estimate.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum Sketch {
    /// The registers set, ascending: a register's number above its rank's byte
    Sparse(Vec<u32>),
    /// Every register's rank, zero for one never set
    Dense(Vec<u8>),
}

impl Default for Sketch {
    /// A sketch of no value
    fn default() -> Self {
        Sketch::Sparse(Vec::new())
    }
}

impl Sketch {
    /// Take in a value by its hash, returning by how many bytes the sketch grew
    ///
    /// # Arguments
    ///
    /// * `hash` - The value's hash
    pub fn add(&mut self, hash: u64) -> u64 {
        // the top bits name the register, and the rest open with so many zeros
        #[allow(clippy::cast_possible_truncation)]
        let register = (hash >> RANK_BITS) as u32;
        #[allow(clippy::cast_possible_truncation)]
        let rank = ((hash << REGISTER_BITS).leading_zeros().min(RANK_BITS) + 1) as u8;
        self.raise(register, rank)
    }

    /// Raise a register to a rank if it is below it, returning by how many bytes the sketch grew
    ///
    /// # Arguments
    ///
    /// * `register` - The register
    /// * `rank` - The rank
    fn raise(&mut self, register: u32, rank: u8) -> u64 {
        match self {
            Sketch::Dense(ranks) => {
                let held = &mut ranks[register as usize];
                *held = (*held).max(rank);
                0
            }
            Sketch::Sparse(set) => {
                let packed = register << 8 | u32::from(rank);
                match set.binary_search_by_key(&register, |held| held >> 8) {
                    // a rank is the low byte, so the greater of two of one register is the greater rank
                    Ok(at) => {
                        set[at] = set[at].max(packed);
                        0
                    }
                    Err(at) => {
                        set.insert(at, packed);
                        self.settle();
                        4
                    }
                }
            }
        }
    }

    /// Keep a byte for every register once naming those set takes as many
    fn settle(&mut self) {
        if let Sketch::Sparse(set) = self {
            if set.len() >= SPARSE_MOST {
                let mut ranks = vec![0u8; SKETCH_REGISTERS];
                for packed in set.iter() {
                    ranks[(packed >> 8) as usize] = packed.to_le_bytes()[0];
                }
                *self = Sketch::Dense(ranks);
            }
        }
    }

    /// Fold another sketch into this one: the greater rank of each register
    ///
    /// # Arguments
    ///
    /// * `other` - The other sketch
    pub fn fold(&mut self, other: Sketch) {
        match (&mut *self, other) {
            (Sketch::Dense(ranks), Sketch::Dense(others)) => {
                for (held, rank) in ranks.iter_mut().zip(others) {
                    *held = (*held).max(rank);
                }
            }
            (Sketch::Sparse(set), Sketch::Sparse(others)) => {
                // the two in one order, each register once at its greater rank
                set.extend(others);
                set.sort_unstable();
                set.dedup_by(|later, kept| {
                    let one = *later >> 8 == *kept >> 8;
                    if one {
                        *kept = (*kept).max(*later);
                    }
                    one
                });
                self.settle();
            }
            // the sparse one into the dense, whichever this is
            (Sketch::Sparse(set), others @ Sketch::Dense(_)) => {
                let set = std::mem::take(set);
                *self = others;
                self.fold(Sketch::Sparse(set));
            }
            (Sketch::Dense(_), Sketch::Sparse(others)) => {
                for packed in others {
                    self.raise(packed >> 8, packed.to_le_bytes()[0]);
                }
            }
        }
    }

    /// How many distinct values the sketch met, within [`SKETCH_ERROR`] of a standard error
    ///
    /// Ertl's improved estimator, which needs no correction by size: few values, counted by the registers left
    /// unset, and many, counted by the ranks, are one formula.
    #[must_use]
    pub fn estimate(&self) -> u64 {
        // how many registers hold each rank
        let mut counts = [0u32; MAX_RANK as usize + 1];
        match self {
            Sketch::Dense(ranks) => {
                for rank in ranks {
                    counts[*rank as usize] += 1;
                }
            }
            Sketch::Sparse(set) => {
                #[allow(clippy::cast_possible_truncation)]
                let unset = (SKETCH_REGISTERS - set.len()) as u32;
                counts[0] = unset;
                for packed in set {
                    counts[packed.to_le_bytes()[0] as usize] += 1;
                }
            }
        }
        #[allow(clippy::cast_precision_loss)]
        let registers = SKETCH_REGISTERS as f64;
        // no register set is no value met
        if counts[0] as usize == SKETCH_REGISTERS {
            return 0;
        }
        // the ranks from the greatest down, each halving what those above it came to
        let mut sum = registers * tau(1.0 - f64::from(counts[MAX_RANK as usize]) / registers);
        for count in counts[1..MAX_RANK as usize].iter().rev() {
            sum = 0.5 * (sum + f64::from(*count));
        }
        sum += registers * sigma(f64::from(counts[0]) / registers);
        let estimate = registers * registers / (2.0 * std::f64::consts::LN_2 * sum);
        // an estimate is a count, never below zero
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let count = estimate.round() as u64;
        count
    }

    /// Whether this sketch is one a node could have written
    ///
    /// # Errors
    ///
    /// What about it no sketch holds.
    pub fn judge(&self) -> Result<(), &'static str> {
        match self {
            Sketch::Sparse(set) => {
                if set.len() >= SPARSE_MOST {
                    return Err("a sketch names more registers than one kept by name does");
                }
                if set.windows(2).any(|pair| pair[0] >> 8 >= pair[1] >> 8) {
                    return Err("a sketch's registers are out of order, or name one twice");
                }
                let bad = |packed: &u32| {
                    (packed >> 8) as usize >= SKETCH_REGISTERS || !(1..=MAX_RANK).contains(&packed.to_le_bytes()[0])
                };
                if set.iter().any(bad) {
                    return Err("a sketch names a register or a rank no value has");
                }
            }
            Sketch::Dense(ranks) => {
                if ranks.len() != SKETCH_REGISTERS {
                    return Err("a sketch holds another number of registers than this build's");
                }
                if ranks.iter().any(|rank| *rank > MAX_RANK) {
                    return Err("a sketch names a register or a rank no value has");
                }
            }
        }
        Ok(())
    }
}

/// What the registers never set add to an estimate's sum (Ertl's sigma)
///
/// # Arguments
///
/// * `unset` - The share of registers never set, below one
fn sigma(mut unset: f64) -> f64 {
    let mut weight = 1.0;
    let mut sum = unset;
    loop {
        unset *= unset;
        let before = sum;
        sum += unset * weight;
        weight += weight;
        // until a term adds nothing a float holds
        if sum == before {
            return sum;
        }
    }
}

/// What the registers at the greatest rank take from an estimate's sum (Ertl's tau)
///
/// # Arguments
///
/// * `below` - The share of registers below the greatest rank
fn tau(mut below: f64) -> f64 {
    if below == 0.0 || below == 1.0 {
        return 0.0;
    }
    let mut weight = 1.0;
    let mut sum = 1.0 - below;
    loop {
        below = below.sqrt();
        let before = sum;
        weight *= 0.5;
        sum -= (1.0 - below).powi(2) * weight;
        if sum == before {
            return sum / 3.0;
        }
    }
}
