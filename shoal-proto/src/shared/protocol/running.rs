//! What a node has in flight for its clients, and stopping one of them
//! ([F176](../../../../docs/src/features/running-operations.md))
//!
//! An `AdminKind::Running` is answered with a [`RunningAnswer`], and an `AdminKind::Stop` with a
//! [`StopAnswer`], each as the JSON of an admin read. Both are one node's alone: a client asks every
//! member, and folds what they say by [`RunningId`].
//!
//! # Invariants
//!
//! **A scan is named by its own id and never by a page's.** Every page of a scan carries the same id, on
//! whichever connection and to whichever member it goes, so one id names the scan on all of them.
//!
//! **A read is named by its connection and its bundle.** A bundle's id is its client's to choose, so alone
//! it could name two clients' work.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The most operations a node answers with, the longest running first
pub const RUNNING_MAX_ANSWERED: usize = 1000;

/// What names one operation a node is running
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum RunningId {
    /// A scan, a listing, an ordered scan or an aggregate, by the id every page of it carries
    Scan(Uuid),
    /// The reads of a bundle, by the connection it arrived on and its own id
    Read {
        /// The connection, as the node that coordinates it names it
        client: Uuid,
        /// The bundle
        bundle: Uuid,
    },
}

/// What kind of operation is running
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunningKind {
    /// A scan of a table's rows or partitions
    Scan,
    /// A listing of a bucket
    Listing,
    /// A scan in a table's declared order
    Ordered,
    /// An aggregate over a table
    Aggregate,
    /// A read split over several shards that is still owed an answer
    Read,
}

impl RunningKind {
    /// What the kind is called, as a person reads it
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            RunningKind::Scan => "scan",
            RunningKind::Listing => "listing",
            RunningKind::Ordered => "ordered scan",
            RunningKind::Aggregate => "aggregate",
            RunningKind::Read => "read",
        }
    }
}

/// How far an operation has got on the node that answered
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunningProgress {
    /// A scan's, in what its pages came to on this node
    Pages {
        /// The pages answered
        answered: u64,
        /// The pages being read now, none while the scan waits for its client
        reading: u32,
        /// The rows, partitions or entries handed out
        rows: u64,
        /// The bytes handed out
        bytes: u64,
        /// The tablets of those it asked for here that no page has finished
        tablets_left: u32,
        /// The tablets its pages have asked for here
        tablets_asked: u32,
    },
    /// A split read's, in the shares its shards owe
    Shares {
        /// The shares that have arrived
        arrived: u32,
        /// The shares it was split into
        owed: u32,
    },
}

/// One operation a node is running
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunningOp {
    /// What names it
    pub id: RunningId,
    /// What kind it is
    pub kind: RunningKind,
    /// The table or bucket it reads, by name
    pub on: String,
    /// Who it runs for, or none on a node that authenticates nobody
    pub principal: Option<String>,
    /// The connection it runs on, a scan's latest
    pub client: Uuid,
    /// How long ago this node first heard of it, in milliseconds
    pub age_ms: u64,
    /// How long since a page of it was last read, in milliseconds, or zero while one is
    pub idle_ms: u64,
    /// How far it has got
    pub progress: RunningProgress,
}

/// What a node answers `AdminKind::Running` with
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunningAnswer {
    /// The operations whoever asked may see, the longest running first
    pub operations: Vec<RunningOp>,
    /// How many more there are than are answered or were tracked
    pub left_out: u64,
    /// The shards whose split reads are missing, since they did not answer in time
    pub silent_shards: Vec<usize>,
}

/// What a node answers `AdminKind::Stop` with
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopAnswer {
    /// Whether this node was running it, for whoever asked to see
    pub found: bool,
    /// The pages or reads ended part way, none where it was between two pages
    pub ended: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every type goes through JSON and comes back as it was
    #[test]
    fn what_is_running_round_trips() {
        let scan = RunningOp {
            id: RunningId::Scan(Uuid::now_v7()),
            kind: RunningKind::Ordered,
            on: "Film".to_owned(),
            principal: Some("alice".to_owned()),
            client: Uuid::new_v4(),
            age_ms: 1500,
            idle_ms: 0,
            progress: RunningProgress::Pages {
                answered: 3,
                reading: 1,
                rows: 90,
                bytes: 4096,
                tablets_left: 12,
                tablets_asked: 64,
            },
        };
        let read = RunningOp {
            id: RunningId::Read {
                client: Uuid::new_v4(),
                bundle: Uuid::now_v7(),
            },
            kind: RunningKind::Read,
            principal: None,
            progress: RunningProgress::Shares { arrived: 1, owed: 3 },
            ..scan.clone()
        };
        let answer = RunningAnswer {
            operations: vec![scan, read],
            left_out: 2,
            silent_shards: vec![4],
        };
        let json = serde_json::to_vec(&answer).expect("an answer encodes");
        let back: RunningAnswer = serde_json::from_slice(&json).expect("an answer decodes");
        assert_eq!(back, answer);
    }
}
