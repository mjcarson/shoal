//! What finds a table's largest partitions and those its queries name most, in memory that does not grow with
//! the table ([F177](../../../docs/src/features/hot-partitions.md))
//!
//! # Invariants
//!
//! **A count is never above what was counted, and says how far below it may be.** [`Counts`] holds
//! [`COUNTERS`] partitions at most, a Misra-Gries summary: once it is full, a query of one it does not hold
//! takes one from every count, and the times it did so are the most any partition's count may be short.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};

use crate::shared::protocol::partitions::PartitionWeight;

/// The most partitions one count holds at once, about a hundred kilobytes
pub const COUNTERS: usize = 4096;

/// How many queries named each of a table's partitions, for as many partitions as it holds
#[derive(Debug)]
pub struct Counts {
    /// The reads and the writes of each partition held
    held: HashMap<u64, (u64, u64)>,
    /// The most partitions held at once
    room: usize,
    /// The most any partition's count may be short by
    lost: u64,
}

impl Counts {
    /// Count nothing yet
    ///
    /// # Arguments
    ///
    /// * `room` - The most partitions to hold at once
    #[must_use]
    pub fn new(room: usize) -> Self {
        Counts {
            held: HashMap::with_capacity(room),
            room,
            lost: 0,
        }
    }

    /// Count a query of a partition
    ///
    /// # Arguments
    ///
    /// * `id` - The partition
    /// * `write` - Whether the query writes it
    pub fn count(&mut self, id: u64, write: bool) {
        // one held already, or that there is room for
        if self.held.len() < self.room || self.held.contains_key(&id) {
            let (reads, writes) = self.held.entry(id).or_default();
            *(if write { writes } else { reads }) += 1;
            return;
        }
        // one there is no room for takes one from every count and is not held itself, so each such step
        // takes back as many queries as there are counts, and there are never many of them
        self.lost += 1;
        self.held.retain(|_, named| {
            // from the more of its reads and its writes, so neither goes below none
            let more = if named.0 >= named.1 { &mut named.0 } else { &mut named.1 };
            *more -= 1;
            named.0 + named.1 > 0
        });
    }

    /// The most any partition's count may be short by, zero while every query was counted
    #[must_use]
    pub const fn lost(&self) -> u64 {
        self.lost
    }

    /// Every partition held, and its queries
    pub fn iter(&self) -> impl Iterator<Item = (u64, PartitionWeight)> + '_ {
        self.held
            .iter()
            .map(|(id, (reads, writes))| (*id, PartitionWeight::Queries { reads: *reads, writes: *writes }))
    }
}

/// The partitions with the most of something, of any number offered
#[derive(Debug)]
pub struct Top {
    /// Those kept, the least of them first out; one of as much as another goes by its identity, so two
    /// passes over the same partitions keep the same ones
    kept: BinaryHeap<Reverse<(u64, Reverse<u64>, Weighed)>>,
    /// The most to keep
    limit: usize,
    /// The most that any partition not kept has
    left_out: u64,
}

/// A partition's weight, which orders nothing: its rank does, ahead of it
#[derive(Debug, Clone, Copy)]
struct Weighed(PartitionWeight);

impl PartialEq for Weighed {
    /// No weight is told from another here
    ///
    /// # Arguments
    ///
    /// * `_other` - The other weight
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for Weighed {}

impl PartialOrd for Weighed {
    /// As [`Ord`] has it
    ///
    /// # Arguments
    ///
    /// * `other` - The other weight
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Weighed {
    /// No weight comes before another here
    ///
    /// # Arguments
    ///
    /// * `_other` - The other weight
    fn cmp(&self, _other: &Self) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
}

impl Top {
    /// Keep none yet
    ///
    /// # Arguments
    ///
    /// * `limit` - The most to keep
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Top {
            kept: BinaryHeap::with_capacity(limit.saturating_add(1)),
            limit,
            left_out: 0,
        }
    }

    /// Offer a partition, each once
    ///
    /// # Arguments
    ///
    /// * `id` - The partition
    /// * `weight` - How much it has
    pub fn offer(&mut self, id: u64, weight: PartitionWeight) {
        self.kept.push(Reverse((weight.rank(), Reverse(id), Weighed(weight))));
        // the least of them goes once there is one too many
        if self.kept.len() > self.limit {
            if let Some(Reverse((rank, _, _))) = self.kept.pop() {
                self.left_out = self.left_out.max(rank);
            }
        }
    }

    /// The most that any partition offered and not kept has
    #[must_use]
    pub const fn left_out(&self) -> u64 {
        self.left_out
    }

    /// Those kept, the most first
    #[must_use]
    pub fn into_rows(self) -> Vec<(u64, PartitionWeight)> {
        // ascending by what is reversed, which is the most first
        self.kept
            .into_sorted_vec()
            .into_iter()
            .map(|Reverse((_, Reverse(id), Weighed(weight)))| (id, weight))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Every query of as many partitions as there is room for is counted, reads apart from writes
    #[test]
    fn what_fits_is_counted_exactly() {
        let mut counts = Counts::new(2);
        for (id, write) in [(1, false), (1, true), (2, false), (1, false)] {
            counts.count(id, write);
        }
        let held: BTreeMap<u64, PartitionWeight> = counts.iter().collect();
        assert_eq!(held[&1], PartitionWeight::Queries { reads: 2, writes: 1 });
        assert_eq!(held[&2], PartitionWeight::Queries { reads: 1, writes: 0 });
        assert_eq!(counts.lost(), 0);
    }

    /// Past its room a count is never above the truth nor further below it than it says, and what most
    /// queries name is always held
    #[test]
    fn a_full_count_is_short_by_no_more_than_it_says() {
        let mut counts = Counts::new(16);
        let mut truth: BTreeMap<u64, u64> = BTreeMap::new();
        // a few partitions named often among a thousand named by a sequence with no pattern to it
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for at in 0..40_000_u64 {
            state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(0x1405_7b7e_f767_814f);
            let id = if at % 3 == 0 { at % 9 } else { 100 + (state >> 40) % 1000 };
            counts.count(id, state >> 63 == 1);
            *truth.entry(id).or_default() += 1;
        }
        let held: BTreeMap<u64, u64> = counts.iter().map(|(id, weight)| (id, weight.rank())).collect();
        assert!(held.len() <= 16 && counts.lost() > 0);
        // the summary's own bound: no more steps than the queries over one more than its room
        assert!(counts.lost() <= 40_000 / 17, "{}", counts.lost());
        for (id, named) in truth {
            let counted = held.get(&id).copied().unwrap_or(0);
            assert!(counted <= named && named - counted <= counts.lost(), "{id}: {counted} of {named}");
        }
        for hot in [0, 3, 6] {
            assert!(held.contains_key(&hot), "{hot} was let go of");
        }
    }

    /// The most are kept in order whatever order they are offered in, ties by identity, and the most of
    /// what was not is said
    #[test]
    fn the_most_are_kept_whatever_their_order() {
        let all = [(5, 10), (1, 30), (9, 30), (4, 20), (7, 10)];
        for turn in 0..all.len() {
            let mut top = Top::new(3);
            for at in 0..all.len() {
                let (id, bytes) = all[(at + turn) % all.len()];
                top.offer(id, PartitionWeight::Bytes(bytes));
            }
            assert_eq!(top.left_out(), 10);
            let kept: Vec<(u64, u64)> = top.into_rows().into_iter().map(|(id, weight)| (id, weight.rank())).collect();
            assert_eq!(kept, [(1, 30), (9, 30), (4, 20)]);
        }
        assert_eq!(Top::new(3).left_out(), 0);
    }
}
