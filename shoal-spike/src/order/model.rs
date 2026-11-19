//! X21's model: placement values' weights, their buckets' tablets, and a cluster's groups
//!
//! Everything here is pure and seeded. A value's identity is a draw from its rank and the seed, so which
//! values are hot moves with the seed while how hot they are does not; a bucket's tablet is the top twelve
//! bits of a hash of the value and the bucket, as W8 has it; and a tablet's node, shard and copies are the
//! product's rule's. Loads are shares of every write the table takes, summing to one.

use shoal::shared::placement::{owner_of, TABLET_BITS, TABLET_COUNT};

use crate::placement::score::mix64;

/// The salt a seed is mixed with before it names any value
const SEED_SALT: u64 = 0x5eed_0021_0000_0000;

/// The salt a value's current bucket is drawn with, for writes in time order
const CURRENT_SALT: u64 = 0x0021_c0de_0000_0001;

/// How placement values' writes are weighted, the hottest value first
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Skew {
    /// Every value takes the same share
    Uniform,
    /// The value of rank `k` takes a share proportional to `k^-s`
    Zipf(f64),
}

impl Skew {
    /// The name a table prints for this skew
    #[must_use]
    pub fn name(&self) -> String {
        // a uniform draw, or Zipf by its exponent
        match self {
            Skew::Uniform => "uniform".to_string(),
            Skew::Zipf(exponent) => format!("Zipf {exponent}"),
        }
    }

    /// Every value's share of the table's writes, the hottest first, summing to one
    ///
    /// # Arguments
    ///
    /// * `values` - How many placement values the table holds
    #[must_use]
    pub fn weights(&self, values: usize) -> Vec<f64> {
        // each value's raw weight, by its rank from one
        let raw: Vec<f64> = match self {
            Skew::Uniform => vec![1.0; values],
            Skew::Zipf(exponent) => (1..=values)
                .map(|rank| (-exponent * (rank as f64).ln()).exp())
                .collect(),
        };
        // summed smallest first, so the tail's many small weights are not lost against the head
        let total: f64 = raw.iter().rev().sum();
        // normalised to shares of every write
        raw.into_iter().map(|weight| weight / total).collect()
    }
}

/// Where a value's buckets fall among the tablets
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Buckets {
    /// Each bucket's tablet from a hash of the value and the bucket, as W8 has it
    Hashed,
    /// The value's first tablet from its hash and every `4096 / spread`-th tablet after it, so a value's
    /// buckets never share a tablet
    Spaced,
    /// Writes in time order: a value's current writes share one order encoding and so one bucket, chosen
    /// by a hash of that encoding, however many buckets the value has
    TimeOrdered,
}

impl Buckets {
    /// The name a table prints for this way of placing buckets
    #[must_use]
    pub fn name(&self) -> &'static str {
        // one word each
        match self {
            Buckets::Hashed => "hashed",
            Buckets::Spaced => "spaced",
            Buckets::TimeOrdered => "time-ordered",
        }
    }
}

/// The tablet a hash's top bits name
///
/// # Arguments
///
/// * `hash` - A 64 bit hash
#[inline]
#[must_use]
pub fn tablet_of_hash(hash: u64) -> usize {
    // the top twelve bits, as the product's `tablet_of` takes them
    (hash >> (64 - TABLET_BITS)) as usize
}

/// The tablet a value's bucket is placed in, its tablet chosen from a hash of the value and the bucket
///
/// # Arguments
///
/// * `value` - The value's identity
/// * `bucket` - The bucket, below the table's spread
#[inline]
#[must_use]
pub fn tablet_of_bucket(value: u64, bucket: usize) -> usize {
    // the bucket mixed apart from every other value's before it meets the value
    tablet_of_hash(mix64(value ^ mix64(bucket as u64 + 1)))
}

/// A value's identity, drawn from its rank and a seed
///
/// # Arguments
///
/// * `seed` - The draw's seed
/// * `rank` - The value's rank, the hottest zero
#[inline]
#[must_use]
pub fn value_of(seed: u64, rank: usize) -> u64 {
    // the seed mixed once, then the rank under it
    mix64(mix64(seed ^ SEED_SALT) ^ rank as u64)
}

/// Every tablet's share of the table's writes for one draw
///
/// # Arguments
///
/// * `weights` - Every value's share, the hottest first
/// * `seed` - The draw's seed, which names the values
/// * `spread` - How many buckets each value's partitions are spread over, a power of two up to 4096
/// * `buckets` - Where a value's buckets fall
#[must_use]
pub fn tablet_loads(weights: &[f64], seed: u64, spread: usize, buckets: Buckets) -> Vec<f64> {
    // every tablet starts empty
    let mut loads = vec![0.0f64; TABLET_COUNT];
    // a bucket's share of its value's writes
    let per_bucket = 1.0 / spread as f64;
    for (rank, weight) in weights.iter().enumerate() {
        // the value this rank names in this draw
        let value = value_of(seed, rank);
        match buckets {
            // each bucket where its own hash puts it
            Buckets::Hashed => {
                let share = weight * per_bucket;
                for bucket in 0..spread {
                    loads[tablet_of_bucket(value, bucket)] += share;
                }
            }
            // the first where the value's hash puts it, the rest evenly after it
            Buckets::Spaced => {
                let share = weight * per_bucket;
                let first = tablet_of_hash(mix64(value));
                let stride = TABLET_COUNT / spread;
                for bucket in 0..spread {
                    loads[(first + bucket * stride) % TABLET_COUNT] += share;
                }
            }
            // every current write in the one bucket its current encoding hashes to
            Buckets::TimeOrdered => {
                let current = (mix64(value ^ CURRENT_SALT) % spread as u64) as usize;
                loads[tablet_of_bucket(value, current)] += weight;
            }
        }
    }
    loads
}

/// A cluster's shape: its nodes, each with the same shards
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    /// The name a table prints
    pub name: &'static str,
    /// The placed nodes
    pub nodes: usize,
    /// Each node's shards
    pub shards: u16,
    /// The copies of every tablet
    pub copies: usize,
}

/// How unevenly one draw loads a shape, each as its largest share over the mean share
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Imbalance {
    /// The hottest tablet over the mean tablet
    pub tablet: f64,
    /// The hottest group over the mean group: H, the factor a declared order's hottest group carries past
    /// the mean where the same table placed by its whole key carries the mean everywhere
    pub group: f64,
    /// The node leading the most writes over the mean node, every group led by its placement primary
    pub leader: f64,
    /// The node holding a copy of the most writes over the mean node, at the shape's copies
    pub member: f64,
}

impl Shape {
    /// How many tablet groups a table has on this shape: one a replica set, a node and a shard each
    #[must_use]
    pub fn groups(&self) -> usize {
        // a primary node and its shard name a replica set
        self.nodes * usize::from(self.shards)
    }

    /// How unevenly a draw's tablet loads fall on this shape
    ///
    /// # Arguments
    ///
    /// * `loads` - Every tablet's share of the writes
    #[must_use]
    pub fn measure(&self, loads: &[f64]) -> Imbalance {
        // the product's rule takes each node's shard count, in placement order
        let counts = vec![self.shards; self.nodes];
        let shards = usize::from(self.shards);
        let mut groups = vec![0.0f64; self.groups()];
        let mut leaders = vec![0.0f64; self.nodes];
        let mut members = vec![0.0f64; self.nodes];
        for (tablet, load) in loads.iter().enumerate() {
            // the tablet's primary and shard name its replica set, and so its group
            let (node, shard) = owner_of(tablet, &counts);
            groups[node * shards + usize::from(shard)] += load;
            // the primary leads its groups at equal lead weights
            leaders[node] += load;
            // every copy is the next node round, as `rule_replicas` places them
            for copy in 0..self.copies.min(self.nodes) {
                members[(tablet + copy) % self.nodes] += load;
            }
        }
        // the total the draw placed, which every mean divides
        let total: f64 = loads.iter().sum();
        let copies = self.copies.min(self.nodes) as f64;
        Imbalance {
            tablet: largest(loads) / (total / TABLET_COUNT as f64),
            group: largest(&groups) / (total / self.groups() as f64),
            leader: largest(&leaders) / (total / self.nodes as f64),
            member: largest(&members) / (total * copies / self.nodes as f64),
        }
    }
}

/// The largest of some shares
///
/// # Arguments
///
/// * `shares` - The shares
fn largest(shares: &[f64]) -> f64 {
    // a fold, since an f64 is not `Ord`
    shares.iter().copied().fold(0.0, f64::max)
}

#[cfg(test)]
mod tests {
    use super::{tablet_loads, Buckets, Shape, Skew};
    use shoal::shared::placement::{owner_of, TABLET_COUNT};

    /// The lab's shape, three nodes of six shards at three copies
    const LAB: Shape = Shape {
        name: "lab",
        nodes: 3,
        shards: 6,
        copies: 3,
    };

    /// Every skew's weights are shares of every write, the hottest first
    #[test]
    fn every_skews_weights_sum_to_one_hottest_first() {
        for skew in [Skew::Uniform, Skew::Zipf(0.9), Skew::Zipf(1.1), Skew::Zipf(1.3)] {
            // a thousand values' weights
            let weights = skew.weights(1_000);
            let total: f64 = weights.iter().sum();
            assert!((total - 1.0).abs() < 1e-12, "{skew:?} sums to {total}");
            // never hotter further down
            assert!(weights.windows(2).all(|pair| pair[0] >= pair[1]), "{skew:?} is not hottest first");
        }
        // Zipf 1.1 over 100,000 values gives its hottest value about 13.5%, the closed form's share
        let hottest = Skew::Zipf(1.1).weights(100_000)[0];
        assert!((hottest - 0.1347).abs() < 0.0005, "the hottest value takes {hottest}");
    }

    /// Spreading a value over its buckets moves its writes and never adds or loses any
    #[test]
    fn a_spread_keeps_every_values_total() {
        let weights = Skew::Zipf(1.1).weights(10_000);
        for buckets in [Buckets::Hashed, Buckets::Spaced, Buckets::TimeOrdered] {
            for spread in [1, 2, 64, 4096] {
                // every write lands in some tablet
                let total: f64 = tablet_loads(&weights, 7, spread, buckets).iter().sum();
                assert!((total - 1.0).abs() < 1e-9, "{buckets:?} at {spread} places {total}");
            }
        }
    }

    /// One value spread over every tablet evenly loads every tablet alike
    #[test]
    fn a_value_spaced_over_every_tablet_loads_them_alike() {
        // one value, 4096 buckets, each its own tablet
        let loads = tablet_loads(&[1.0], 3, TABLET_COUNT, Buckets::Spaced);
        assert!(loads.iter().all(|load| (load * TABLET_COUNT as f64 - 1.0).abs() < 1e-9));
    }

    /// Many uniform values load the lab's groups within a few percent of the mean
    #[test]
    fn many_uniform_values_load_the_groups_evenly() {
        let weights = Skew::Uniform.weights(1_000_000);
        let imbalance = LAB.measure(&tablet_loads(&weights, 1, 1, Buckets::Hashed));
        assert!(imbalance.group < 1.05, "a million uniform values gave H {}", imbalance.group);
        // on three nodes every member holds a copy of every group
        assert!((imbalance.member - 1.0).abs() < 1e-9, "member load {}", imbalance.member);
    }

    /// Writes in time order gain nothing from a spread: the hottest value's writes stay in one tablet
    #[test]
    fn writes_in_time_order_gain_nothing_from_a_spread() {
        let weights = Skew::Zipf(1.3).weights(1_000);
        let loads = tablet_loads(&weights, 5, 64, Buckets::TimeOrdered);
        // the hottest tablet holds at least the hottest value whole
        let hottest = loads.iter().copied().fold(0.0, f64::max);
        assert!(hottest >= weights[0], "the hottest tablet holds {hottest} of {}", weights[0]);
    }

    /// The model's groups are the product's owners, so a group is a primary node and its shard
    #[test]
    fn the_models_groups_are_the_products_owners() {
        let counts = vec![LAB.shards; LAB.nodes];
        let mut seen = std::collections::HashSet::new();
        for tablet in 0..TABLET_COUNT {
            seen.insert(owner_of(tablet, &counts));
        }
        assert_eq!(seen.len(), LAB.groups());
    }
}
