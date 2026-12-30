//! A table's largest partitions, and those taking the most queries, as one node knows them
//! ([F193](../../../../docs/src/features/hot-partitions.md))
//!
//! An `AdminKind::Partitions` holds a [`PartitionsAsk`] and is answered with a [`PartitionsAnswer`], as the
//! JSON of an admin read. It is one node's alone: a client asks every member, and folds what they say by
//! each partition's identity.
//!
//! # Invariants
//!
//! **A partition's bytes are a copy's and its queries are a node's.** Every member that holds a partition
//! says the bytes of its own copy, so a client keeps the most of them; each query is counted by the one shard
//! that served it, so a client adds them up.
//!
//! **An answer says what it is short of.** The tablets a pass did not reach, the queries a full count let go
//! of and the shards that said nothing are each in it, never left out in silence.

use serde::{Deserialize, Serialize};

use crate::shared::identity::TableId;

/// The partitions a statement that names no `LIMIT` asks for
pub const PARTITIONS_DEFAULT_LIMIT: u32 = 20;

/// The most partitions an ask may name
pub const PARTITIONS_MAX_LIMIT: u32 = 1000;

/// How long queries are counted for where nothing says, in milliseconds
pub const PARTITIONS_DEFAULT_WINDOW_MS: u32 = 10_000;

/// The shortest time queries are counted for, in milliseconds
pub const PARTITIONS_MIN_WINDOW_MS: u32 = 1_000;

/// The longest time queries are counted for, in milliseconds
pub const PARTITIONS_MAX_WINDOW_MS: u32 = 60_000;

/// How long a pass over a table's partitions may take where nothing says, in milliseconds
pub const PARTITIONS_DEFAULT_WITHIN_MS: u32 = 60_000;

/// What a table's partitions are ranked by
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionsBy {
    /// The bytes each holds, by a pass over what the node holds of the table
    Bytes {
        /// How long the pass may take before it answers with what it has, in milliseconds
        within_ms: u32,
    },
    /// The queries each is named by, counted from when the ask arrives
    Queries {
        /// How long to count for, in milliseconds
        window_ms: u32,
    },
}

/// What a node is asked of a table's partitions
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PartitionsAsk {
    /// The table
    pub table: TableId,
    /// What they are ranked by
    pub by: PartitionsBy,
    /// The most to answer with
    pub limit: u32,
}

impl PartitionsAsk {
    /// Why no node would answer this, if none would
    #[must_use]
    pub fn refusal(&self) -> Option<String> {
        // an answer is held whole on every hop, so its rows are bounded
        if !(1..=PARTITIONS_MAX_LIMIT).contains(&self.limit) {
            return Some(format!("a table's partitions are asked for from 1 to {PARTITIONS_MAX_LIMIT} at once, not {}", self.limit));
        }
        match self.by {
            PartitionsBy::Queries { window_ms } if !(PARTITIONS_MIN_WINDOW_MS..=PARTITIONS_MAX_WINDOW_MS).contains(&window_ms) => {
                Some(format!(
                    "queries are counted for {}s to {}s, not {window_ms}ms",
                    PARTITIONS_MIN_WINDOW_MS / 1000,
                    PARTITIONS_MAX_WINDOW_MS / 1000
                ))
            }
            PartitionsBy::Bytes { within_ms: 0 } => Some("a pass over a table's partitions needs some time to run in".to_owned()),
            _ => None,
        }
    }
}

/// How much of what was asked one partition has
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionWeight {
    /// The bytes the node's copy holds
    Bytes(u64),
    /// The queries the node served that named it
    Queries {
        /// Those that read it
        reads: u64,
        /// Those that write it
        writes: u64,
    },
}

impl PartitionWeight {
    /// What partitions are ranked by: the bytes, or every query
    #[must_use]
    pub const fn rank(self) -> u64 {
        match self {
            PartitionWeight::Bytes(bytes) => bytes,
            PartitionWeight::Queries { reads, writes } => reads.saturating_add(writes),
        }
    }

    /// Take in what another member says of the same partition: the most of the copies' bytes, or the sum of
    /// the queries each served
    ///
    /// Two of different kinds are never of one ask, and leave this as it was.
    ///
    /// # Arguments
    ///
    /// * `other` - What the other member says
    pub fn absorb(&mut self, other: PartitionWeight) {
        match (self, other) {
            (PartitionWeight::Bytes(bytes), PartitionWeight::Bytes(more)) => *bytes = (*bytes).max(more),
            (PartitionWeight::Queries { reads, writes }, PartitionWeight::Queries { reads: more, writes: others }) => {
                *reads = reads.saturating_add(more);
                *writes = writes.saturating_add(others);
            }
            _ => {}
        }
    }
}

/// One partition of a table
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRow {
    /// The partition's identity
    pub id: u64,
    /// Its key's values as a row prints them, in the order the table declares its partition fields, or none
    /// where the node holds no row of it to read them from
    pub key: Option<Vec<String>>,
    /// How much of what was asked it has
    pub weight: PartitionWeight,
}

/// What a node answers `AdminKind::Partitions` with
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionsAnswer {
    /// The partitions with the most of it, the most first
    pub rows: Vec<PartitionRow>,
    /// The tablets the node holds that a pass ran out of time for
    pub tablets_left: u32,
    /// The most queries any partition may have beyond what is said of it, zero where every one was counted
    pub undercount: u64,
    /// The most that any partition the node knows of and left out of `rows` has, zero where it left out none
    pub left_out: u64,
    /// How long the queries were counted for, in milliseconds, zero for a pass
    pub window_ms: u32,
    /// The shards that did not answer in time, whose partitions are missing
    pub silent_shards: Vec<usize>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An ask and an answer of each kind go through JSON and come back as they were
    #[test]
    fn a_tables_partitions_round_trip() {
        let table = TableId::of("Film");
        for by in [PartitionsBy::Bytes { within_ms: 5 }, PartitionsBy::Queries { window_ms: 2_000 }] {
            let ask = PartitionsAsk { table, by, limit: 3 };
            let json = serde_json::to_vec(&ask).expect("an ask encodes");
            assert_eq!(serde_json::from_slice::<PartitionsAsk>(&json).expect("an ask decodes"), ask);
            assert_eq!(ask.refusal(), None);
        }
        let answer = PartitionsAnswer {
            rows: vec![
                PartitionRow {
                    // past what a double holds exactly, which JSON's numbers often are
                    id: u64::MAX - 1,
                    key: Some(vec!["\"it's\"".to_owned(), "7".to_owned()]),
                    weight: PartitionWeight::Bytes(u64::MAX),
                },
                PartitionRow { id: 1, key: None, weight: PartitionWeight::Queries { reads: 4, writes: 2 } },
            ],
            tablets_left: 9,
            undercount: 3,
            left_out: 2,
            window_ms: 2_000,
            silent_shards: vec![1],
        };
        let json = serde_json::to_vec(&answer).expect("an answer encodes");
        assert_eq!(serde_json::from_slice::<PartitionsAnswer>(&json).expect("an answer decodes"), answer);
    }

    /// An ask no node would answer says why
    #[test]
    fn an_ask_out_of_bounds_is_refused() {
        let table = TableId::of("Film");
        let refused = |by, limit| PartitionsAsk { table, by, limit }.refusal().is_some();
        let pass = PartitionsBy::Bytes { within_ms: 1 };
        assert!(refused(pass, 0));
        assert!(refused(pass, PARTITIONS_MAX_LIMIT + 1));
        assert!(!refused(pass, PARTITIONS_MAX_LIMIT));
        assert!(refused(PartitionsBy::Bytes { within_ms: 0 }, 1));
        // a window is held to both of its ends
        for (window_ms, out) in [
            (PARTITIONS_MIN_WINDOW_MS - 1, true),
            (PARTITIONS_MIN_WINDOW_MS, false),
            (PARTITIONS_MAX_WINDOW_MS, false),
            (PARTITIONS_MAX_WINDOW_MS + 1, true),
        ] {
            assert_eq!(refused(PartitionsBy::Queries { window_ms }, 1), out, "{window_ms}");
        }
    }

    /// Two copies of a partition are as large as the larger, and its queries are every member's
    #[test]
    fn copies_are_not_added_and_queries_are() {
        let mut bytes = PartitionWeight::Bytes(10);
        bytes.absorb(PartitionWeight::Bytes(12));
        bytes.absorb(PartitionWeight::Bytes(11));
        assert_eq!(bytes.rank(), 12);
        let mut queries = PartitionWeight::Queries { reads: 1, writes: 2 };
        queries.absorb(PartitionWeight::Queries { reads: 10, writes: 20 });
        assert_eq!(queries, PartitionWeight::Queries { reads: 11, writes: 22 });
        assert_eq!(queries.rank(), 33);
    }
}
